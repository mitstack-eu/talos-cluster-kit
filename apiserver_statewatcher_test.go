//go:build apiserver

// The state watcher tells the platform once that an app lost its last ready pod, under an account that reads no Secret and changes nothing.
package talosclusterkit

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	stateWatcherAccount = "mitstack-state-watcher"
	watcherReportToken  = "report-token-of-this-check"
	// shopWeb is an app's Deployment as Argo CD leaves it, with a Secret beside it that the watcher must not reach.
	shopWeb = `{apiVersion: v1, kind: Namespace, metadata: {name: app-shop}}
---
{apiVersion: v1, kind: Secret, metadata: {name: login, namespace: app-shop}, stringData: {password: s3cr3t-marker}}
---
{apiVersion: apps/v1, kind: Deployment, metadata: {name: web, namespace: app-shop, labels: {mitstack.dev/subscription: sub_app, mitstack.dev/resource: web}},
 spec: {selector: {matchLabels: {app: web}}, template: {metadata: {labels: {app: web}}, spec: {containers: [{name: app, image: registry.k8s.io/pause:3.10}]}}}}`
)

// stateMessage is one state of a request to the platform.
type stateMessage struct {
	Subscription string `json:"subscription"`
	Resource     string `json:"resource"`
	State        string `json:"state"`
	Reason       string `json:"reason"`
}

// stateRequest is one request the platform's stand-in took, with who sent it as its proof names them.
type stateRequest struct {
	Complete bool           `json:"complete"`
	Messages []stateMessage `json:"messages"`
	token    string
	subject  string
	audience []string
	digest   string
}

func readStateRequest(t *testing.T, r *http.Request) stateRequest {
	body, err := io.ReadAll(r.Body)
	assert.NoError(t, err)
	var got stateRequest
	assert.NoError(t, json.Unmarshal(body, &got))
	var claims struct {
		Sub string   `json:"sub"`
		Aud []string `json:"aud"`
	}
	if parts := strings.Split(r.Header.Get("Mitstack-Report-Proof"), "."); assert.Len(t, parts, 3, "the proof is a token the cluster signed") {
		payload, err := base64.RawURLEncoding.DecodeString(parts[1])
		assert.NoError(t, err)
		assert.NoError(t, json.Unmarshal(payload, &claims))
	}
	got.token, got.subject, got.audience = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), claims.Sub, claims.Aud
	got.digest = fmt.Sprintf("report-sha256:%x", sha256.Sum256(body))
	return got
}

// stateWatcherServer is an API server that holds the rendered watcher and an app's Deployment, the watcher's manifest,
// the platform's stand-in it is rendered for and the state requests that stand-in takes.
type stateWatcherServer struct {
	*apiServer
	rendered []byte
	url      string
	caDir    string
	taken    chan stateRequest
}

func startStateWatcherServer(t *testing.T) stateWatcherServer {
	t.Helper()
	s := stateWatcherServer{apiServer: startAPIServer(t, auditedWatches...), taken: make(chan stateRequest, 64)}
	s.installArgoCDTypes(t)
	s.url, s.caDir = serveHTTPS(t, networkAddress(t, s.etcd, "Gateway"), func(w http.ResponseWriter, r *http.Request) {
		s.taken <- readStateRequest(t, r)
		_, _ = io.WriteString(w, `{"refused":[]}`)
	})
	plane := tokenAndLeasePlane(t, time.Now())
	plane.PlatformURL = s.url
	release, err := plane.Release(controlplane.State{})
	require.NoError(t, err)
	s.rendered = testutil.Manifest(t, stateWatcherAccount, release.Components).Bytes
	s.admin(t, builtInObjects(t, s.rendered), "apply", "-f", "-")
	s.admin(t, []byte(shopWeb), "apply", "-f", "-")
	return s
}

// setReady writes the Deployment web's status as its controller does once ready of its one pod are ready.
func (s stateWatcherServer) setReady(t *testing.T, ready int, message string) {
	t.Helper()
	s.admin(t, nil, "patch", "deployment", "web", "-n", "app-shop", "--subresource=status", "--type", "merge", "-p", fmt.Sprintf(
		`{"status":{"observedGeneration":1,"replicas":1,"updatedReplicas":1,"readyReplicas":%d,"availableReplicas":%d,`+
			`"conditions":[{"type":"Progressing","status":"True","reason":"NewReplicaSetAvailable","message":%q}]}}`, ready, ready, message))
}

// startWatcher runs the watcher's container as its Deployment runs it, with the cluster's report token in its volume.
func (s stateWatcherServer) startWatcher(t *testing.T) *followedContainer {
	t.Helper()
	deployment := testutil.Named(t, testutil.Documents(t, s.rendered), "Deployment", stateWatcherAccount)
	pod := testutil.Field(t, deployment, "spec", "template", "spec")
	container, name := testutil.Field(t, pod, "containers", "0"), s.etcd+"-state-watcher"
	tokens := sharedDir(t)
	writeFiles(t, tokens, map[string][]byte{"token": []byte(watcherReportToken)})
	standIns := map[string][]string{}
	mount := testutil.Item(t, container, "report-token", "volumeMounts")
	standIns[testutil.Field(t, mount, "mountPath").(string)] = []string{"-v", tokens + ":" + testutil.Field(t, mount, "mountPath").(string) + ":ro"}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	return followOutput(t, s.asInCommand(t, "mitstack-node", testutil.Field(t, pod, "serviceAccountName").(string),
		append(containerArgs(t, deployment, pod, container, standIns), "--name", name, "-v", s.caDir+":/platform-ca:ro", "-e", "SSL_CERT_FILE=/platform-ca/ca.crt"),
		command(t, container)...))
}

func (s stateWatcherServer) next(t *testing.T, watcher *followedContainer) stateRequest {
	t.Helper()
	select {
	case got := <-s.taken:
		return got
	case <-watcher.stopped:
		require.FailNow(t, "the watcher stopped", "it printed:\n%s", watcher.log())
	case <-time.After(time.Minute):
		require.FailNow(t, "the watcher sent nothing in a minute", "it printed:\n%s", watcher.log())
	}
	return stateRequest{}
}

func TestAPIServer_ADeploymentThatLosesItsLastReadyPodSendsOneDownMessageThatNamesItsResource(t *testing.T) {
	server := startStateWatcherServer(t)
	server.setReady(t, 1, "rolled out")

	watcher := server.startWatcher(t)
	opening := server.next(t, watcher)
	server.setReady(t, 1, "the same state, written again")
	server.setReady(t, 0, "its pod is gone")
	lost := server.next(t, watcher)
	server.setReady(t, 0, "the same loss, written again")
	server.setReady(t, 1, "its pod is back")
	back := server.next(t, watcher)

	assert.True(t, opening.Complete, "the first request lists every resource")
	assert.ElementsMatch(t, []stateMessage{{"sub_app", "web", "ok", ""}, {"sub_0123456789ab", "example.cluster", "ok", ""}}, opening.Messages)
	assert.Equal(t, []stateMessage{{"sub_app", "web", "down", "No pod of web is ready"}}, lost.Messages)
	assert.Equal(t, []stateMessage{{"sub_app", "web", "ok", ""}}, back.Messages, "nothing between the loss and the return")
	for _, sent := range []stateRequest{opening, lost, back} {
		assert.Equal(t, watcherReportToken, sent.token, "the bearer")
		assert.Equal(t, "system:serviceaccount:mitstack-node:"+stateWatcherAccount, sent.subject)
		assert.Equal(t, []string{server.url, sent.digest}, sent.audience, "the proof is for this platform and this body alone")
	}
	assert.NotContains(t, watcher.log(), watcherReportToken)
}

func TestAPIServer_TheStateWatchersAccountReadsNoSecretChangesNothingAndMintsOnlyItsOwnProof(t *testing.T) {
	server := startStateWatcherServer(t)
	mint := func(args ...string) []string {
		return append([]string{"create", "token", stateWatcherAccount, "-n", "mitstack-node"}, args...)
	}
	body := "report-sha256:" + strings.Repeat("0a", 32)
	run := func(request []string) (string, error) {
		return server.asIn(t, "mitstack-node", stateWatcherAccount, nil, append([]string{"kubectl"}, request...)...)
	}

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		out, err := run(mint("--audience", "https://kubernetes.default.svc", "--duration", "10m"))
		assert.Error(c, err, "a token for the API server printed:\n%s", out)
		assert.Contains(c, out, "ValidatingAdmissionPolicy '"+stateWatcherAccount+"'", "the admission policy's refusal")
	}, 30*time.Second, time.Second)
	out, err := run(mint("--audience", server.url, "--audience", body, "--duration", "10m"))
	require.NoError(t, err, "the proof of a request printed:\n%s", out)
	out, err = run([]string{"get", "deployments,pods,jobs,cronjobs", "-A"})
	require.NoError(t, err, "reading what it judges printed:\n%s", out)

	for name, request := range map[string][]string{
		"read an app's Secret":              {"get", "secrets", "-n", "app-shop"},
		"read a Secret of its namespace":    {"get", "secrets", "-n", "mitstack-node"},
		"watch every Secret":                {"get", "--raw", "/api/v1/secrets?watch=1"},
		"read a ConfigMap":                  {"get", "configmaps", "-n", "kube-system"},
		"read a log":                        {"get", "--raw", "/api/v1/namespaces/app-shop/pods/web/log"},
		"restart an app":                    {"rollout", "restart", "deployment/web", "-n", "app-shop"},
		"delete an app":                     {"delete", "deployment", "web", "-n", "app-shop"},
		"write a ConfigMap":                 {"create", "configmap", "any", "-n", "mitstack-node"},
		"take a Lease":                      {"auth", "can-i", "create", "leases.coordination.k8s.io", "-n", "mitstack-node"},
		"run a command in a pod":            {"auth", "can-i", "create", "pods/exec", "-n", "app-shop"},
		"mint another account's token":      {"create", "token", "default", "-n", "mitstack-node"},
		"mint a token with no audience":     mint("--duration", "10m"),
		"mint a token for the origin alone": mint("--audience", server.url, "--duration", "10m"),
		"mint a token for a third audience": mint("--audience", server.url, "--audience", body, "--audience", "other", "--duration", "10m"),
		"mint a token that lasts an hour":   mint("--audience", server.url, "--audience", body, "--duration", "1h"),
	} {
		t.Run(name, func(t *testing.T) {
			out, err := run(request)

			require.Error(t, err, "%s printed:\n%s", name, out)
			assert.Regexp(t, `is forbidden|^no\n`, out, "a refusal of the API server's")
			assert.NotContains(t, out, "s3cr3t-marker")
		})
	}
}
