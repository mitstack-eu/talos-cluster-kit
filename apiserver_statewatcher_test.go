//go:build apiserver

// The state watcher tells the platform each change of state a real API server shows it, under an account that reads no Secret and changes nothing.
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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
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
{apiVersion: v1, kind: ServiceAccount, metadata: {name: default, namespace: app-shop}}
---
{apiVersion: apps/v1, kind: Deployment, metadata: {name: web, namespace: app-shop, labels: {mitstack.dev/subscription: sub_app, mitstack.dev/resource: web}},
 spec: {selector: {matchLabels: {app: web}}, template: {metadata: {labels: {app: web}}, spec: {containers: [{name: app, image: registry.k8s.io/pause:3.10}]}}}}`
)

// stateMessage is one state of a request to the platform.
type stateMessage struct {
	Subscription  string `json:"subscription"`
	Resource      string `json:"resource"`
	State         string `json:"state"`
	Reason        string `json:"reason"`
	JudgedAgainst string `json:"judgedAgainst"`
}

func webIs(state, reason, judgedAgainst string) stateMessage {
	return stateMessage{"sub_app", "web", state, reason, judgedAgainst}
}

func clusterIs(state, reason string) stateMessage {
	return stateMessage{"sub_0123456789ab", "example.cluster", state, reason, ""}
}

// stateRequest is one request the platform's stand-in took, with who sent it as its proof names them.
type stateRequest struct {
	Complete bool            `json:"complete"`
	Messages []stateMessage  `json:"messages"`
	Facts    []statedFact    `json:"facts"`
	KeySet   json.RawMessage `json:"keySet"`
	token    string
	subject  string
	audience []string
	digest   string
}

// statedFact is one fact of a request to the platform.
type statedFact struct {
	Name  string    `json:"name"`
	Value any       `json:"value"`
	At    time.Time `json:"at"`
}

// statedFacts are the newest facts the platform's stand-in took, by name.
type statedFacts struct {
	mu     sync.Mutex
	newest map[string]statedFact
}

func (f *statedFacts) take(facts []statedFact) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, fact := range facts {
		f.newest[fact.Name] = fact
	}
}

func (f *statedFacts) fact(name string) statedFact {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.newest[name]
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
// the platform's stand-in it is rendered for, the requests with states that stand-in takes and the facts it is told.
type stateWatcherServer struct {
	*apiServer
	components []components.Manifest
	rendered   []byte
	url        string
	caDir      string
	taken      chan stateRequest
	facts      *statedFacts
}

func startStateWatcherServer(t *testing.T) stateWatcherServer {
	t.Helper()
	s := stateWatcherServer{apiServer: startAPIServer(t, auditedWatches...), taken: make(chan stateRequest, 64), facts: &statedFacts{newest: map[string]statedFact{}}}
	s.installArgoCDTypes(t)
	s.url, s.caDir = serveHTTPS(t, networkAddress(t, s.etcd, "Gateway"), func(w http.ResponseWriter, r *http.Request) {
		got := readStateRequest(t, r)
		s.facts.take(got.Facts)
		if got.Complete || len(got.Messages) > 0 || len(got.Facts) == 0 {
			s.taken <- got
		}
		_, _ = io.WriteString(w, `{"refused":[]}`)
	})
	plane := tokenAndLeasePlane(t, time.Now())
	plane.PlatformURL = s.url
	release, err := plane.Release(controlplane.State{})
	require.NoError(t, err)
	s.components, s.rendered = release.Components, testutil.Manifest(t, stateWatcherAccount, release.Components).Bytes
	s.admin(t, builtInObjects(t, s.rendered), "apply", "-f", "-")
	s.admin(t, []byte(shopWeb), "apply", "-f", "-")
	return s
}

// setStatus writes status as the status of object, the way its controller or its kubelet does.
func (s stateWatcherServer) setStatus(t *testing.T, namespace, object string, status map[string]any) {
	t.Helper()
	s.admin(t, nil, "patch", object, "-n", namespace, "--subresource=status", "--type", "merge", "-p", string(jsonOf(t, map[string]any{"status": status})))
}

// setRollout writes the Deployment web's status as its controller does while ready of its one pod are ready and the
// rollout of its version generation stands at reason.
func (s stateWatcherServer) setRollout(t *testing.T, generation, ready int, reason, message string) {
	t.Helper()
	s.setStatus(t, "app-shop", "deployment/web", map[string]any{"observedGeneration": generation, "replicas": 1, "updatedReplicas": 1,
		"readyReplicas": ready, "availableReplicas": ready, "conditions": []any{condition("Progressing", "True", reason, message, time.Now())}})
}

func (s stateWatcherServer) setReady(t *testing.T, ready int, message string) {
	t.Helper()
	s.setRollout(t, 1, ready, "NewReplicaSetAvailable", message)
}

func condition(kind, status, reason, message string, since time.Time) map[string]any {
	return map[string]any{"type": kind, "status": status, "reason": reason, "message": message, "lastTransitionTime": since.UTC().Format(time.RFC3339)}
}

// createPod creates a pod of the Deployment web on node as its ReplicaSet does, which runs image and is not ready.
func (s stateWatcherServer) createPod(t *testing.T, name, node, image string) {
	t.Helper()
	const hash = "5d4f8c7b9"
	s.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name, "namespace": "app-shop",
		"labels":          map[string]any{"app": "web", "pod-template-hash": hash, "mitstack.dev/subscription": "sub_app", "mitstack.dev/resource": "web"},
		"ownerReferences": []any{map[string]any{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "web-" + hash, "uid": name, "controller": true}}},
		"spec": map[string]any{"nodeName": node, "containers": []any{map[string]any{"name": "app", "image": image}}}}), "create", "-f", "-")
	s.setPod(t, name, "False")
}

func (s stateWatcherServer) setPod(t *testing.T, name, ready string) {
	t.Helper()
	s.setStatus(t, "app-shop", "pod/"+name, map[string]any{"phase": "Running", "conditions": []any{condition("Ready", ready, "", "", time.Now())}})
}

// beat renews node's lease and heartbeat as its kubelet does, with a Ready condition that has stood since.
func (s stateWatcherServer) beat(t *testing.T, node string, since time.Time) {
	t.Helper()
	s.admin(t, jsonOf(t, map[string]any{"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": map[string]any{"name": node, "namespace": "kube-node-lease"},
		"spec": map[string]any{"holderIdentity": node, "leaseDurationSeconds": 40, "renewTime": time.Now().UTC().Format("2006-01-02T15:04:05.000000Z07:00")}}), "apply", "-f", "-")
	ready := condition("Ready", "True", "KubeletReady", "kubelet is posting ready status", since)
	ready["lastHeartbeatTime"] = time.Now().UTC().Format(time.RFC3339)
	s.setStatus(t, "", "node/"+node, map[string]any{"conditions": []any{ready}})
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

// installTypes installs the types that the named components of a cluster and of its hosting set bring.
func (s stateWatcherServer) installTypes(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		for _, doc := range testutil.Documents(t, testutil.Manifest(t, name, s.components, components.HostingServed().Served).Bytes) {
			if doc["kind"] == "CustomResourceDefinition" {
				s.admin(t, jsonOf(t, doc), "create", "-f", "-")
				s.admin(t, nil, "wait", "--for=condition=Established", "crd/"+testutil.Field(t, doc, "metadata", "name").(string), "--timeout=30s")
			}
		}
	}
}

// joinNode creates a node with cpu and memory to allocate, as its kubelet does.
func (s stateWatcherServer) joinNode(t *testing.T, name, cpu, memory string) {
	t.Helper()
	s.admin(t, []byte(`{apiVersion: v1, kind: Node, metadata: {name: `+name+`}}`), "create", "-f", "-")
	s.beat(t, name, time.Now())
	s.setStatus(t, "", "node/"+name, map[string]any{"allocatable": map[string]any{"cpu": cpu, "memory": memory, "pods": "110"}})
}

func allocatable(nodes any) map[string]any {
	room := map[string]any{}
	listed, _ := nodes.([]any)
	for _, node := range listed {
		room[node.(map[string]any)["name"].(string)] = node.(map[string]any)["allocatable"]
	}
	return room
}

func TestAPIServer_EachFactABlockReadsReachesThePlatformAndANodeThatJoinsAddsItsAllocatable(t *testing.T) {
	server := startStateWatcherServer(t)
	server.installTypes(t, "cloudnative-pg", "plugin-barman-cloud", "external-secrets")
	server.setReady(t, 1, "rolled out")
	server.joinNode(t, "node-a", "4", "8Gi")
	server.createPod(t, "web-1", "node-a", "registry.k8s.io/pause:3.10")
	server.createApplication(t, map[string]any{"name": "shop", "namespace": "argocd"})
	server.admin(t, []byte(`{apiVersion: v1, kind: PersistentVolumeClaim, metadata: {name: data, namespace: app-shop},
 spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}}
---
{apiVersion: postgresql.cnpg.io/v1, kind: Database, metadata: {name: shop, namespace: app-shop}, spec: {name: shop, owner: shop, cluster: {name: shared}}}
---
{apiVersion: barmancloud.cnpg.io/v1, kind: ObjectStore, metadata: {name: backups, namespace: app-shop}, spec: {configuration: {destinationPath: "s3://backups/"}}}`), "create", "-f", "-")
	server.admin(t, nil, "create", "serviceaccount", reportAccount, "-n", "mitstack-node")
	room := map[string]any{"cpu": "4", "memory": "8Gi", "pods": "110"}

	watcher := server.startWatcher(t)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, map[string]any{"node-a": room}, allocatable(server.facts.fact("nodes").Value))
		for index, thing := range map[string]string{"applied-objects": "shop", "pods": "app-shop", "storage-claims": "app-shop", "databases": "app-shop"} {
			assert.Equal(c, map[string]any{"names": []any{thing}, "complete": true}, server.facts.fact(index).Value, index)
			assert.NotEmpty(c, server.facts.fact(index+"/"+thing).Value, "%s of %s", index, thing)
		}
		subscriptions, _ := server.facts.fact("subscription-objects").Value.(map[string]any)
		assert.Equal(c, []any{"sub_app"}, subscriptions["names"])
		assert.Equal(c, false, subscriptions["complete"])
		assert.Contains(c, subscriptions["kinds"], "externalsecret.external-secrets.io")
		assert.NotEmpty(c, server.facts.fact("subscription-objects/sub_app").Value)
		assert.NotEmpty(c, server.facts.fact("backup-windows/app-shop").Value)
		assert.Equal(c, []any{}, server.facts.fact("ingresses").Value)
	}, time.Minute, time.Second, "the watcher printed:\n%s", watcher.log())

	joined := time.Now().Truncate(time.Second)
	server.joinNode(t, "node-b", "16", "32Gi")
	readings := jsonOf(t, map[string]any{"madeAt": joined.UTC().Format(time.RFC3339), "nodes": []any{}, "cloudNativePG": []any{},
		"etcd": map[string]any{"leader": "1"}, "ingressAnswers": []any{}, "gateways": []any{}})
	out, err := server.asIn(t, "mitstack-node", reportAccount, nil, "kubectl", "patch", "configmap", "mitstack-node-readings", "-n", "mitstack-node",
		"--type", "merge", "-p", string(jsonOf(t, map[string]any{"data": map[string]any{"readings": string(readings)}})))
	require.NoError(t, err, "the report's account leaving its readings printed:\n%s", out)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		nodes := server.facts.fact("nodes")
		assert.Equal(c, map[string]any{"node-a": room, "node-b": map[string]any{"cpu": "16", "memory": "32Gi", "pods": "110"}}, allocatable(nodes.Value))
		assert.False(c, nodes.At.Before(joined), "read at %s, before the node joined", nodes.At)
		for name, value := range map[string]any{"etcd-members": map[string]any{"leader": "1"}, "ingress-answers": []any{}, "gateways": []any{}} {
			assert.Equal(c, value, server.facts.fact(name).Value, name)
			assert.WithinDuration(c, joined, server.facts.fact(name).At, time.Millisecond, "%s carries the time of the report's reading, which the sender rounds down", name)
		}
	}, time.Minute, time.Second)
}

func TestAPIServer_ADeploymentThatLosesItsLastReadyPodSendsOneDownMessageThatNamesItsResource(t *testing.T) {
	server := startStateWatcherServer(t)
	server.setReady(t, 1, "rolled out")
	keySet := server.admin(t, nil, "get", "--raw", "/openid/v1/jwks")

	watcher := server.startWatcher(t)
	opening := server.next(t, watcher)
	server.setReady(t, 1, "the same state, written again")
	server.setReady(t, 0, "its pod is gone")
	lost := server.next(t, watcher)
	server.setReady(t, 0, "the same loss, written again")
	server.setReady(t, 1, "its pod is back")
	back := server.next(t, watcher)

	assert.True(t, opening.Complete, "the first request lists every resource")
	assert.JSONEq(t, string(keySet), string(opening.KeySet), "the first request brings the cluster's key set")
	assert.ElementsMatch(t, []stateMessage{webIs("ok", "", ""), clusterIs("ok", "")}, opening.Messages)
	assert.Equal(t, []stateMessage{webIs("down", "No pod of web is ready", "")}, lost.Messages)
	assert.Equal(t, []stateMessage{webIs("ok", "", "")}, back.Messages, "nothing between the loss and the return")
	for _, sent := range []stateRequest{opening, lost, back} {
		assert.Equal(t, watcherReportToken, sent.token, "the bearer")
		assert.Equal(t, "system:serviceaccount:mitstack-node:"+stateWatcherAccount, sent.subject)
		assert.Equal(t, []string{server.url, sent.digest}, sent.audience, "the proof is for this platform and this body alone")
	}
	assert.NotContains(t, watcher.log(), watcherReportToken)
}

func TestAPIServer_ARolloutOfANewImageReadsChangingAndThenOKAgainstThatImage(t *testing.T) {
	server := startStateWatcherServer(t)
	server.createPod(t, "web-old", "node-a", "registry.k8s.io/pause:3.10")
	server.setPod(t, "web-old", "True")
	server.setReady(t, 1, "rolled out")
	const image = "registry.k8s.io/pause" + anyDigest

	watcher := server.startWatcher(t)
	opening := server.next(t, watcher)
	server.admin(t, nil, "set", "image", "deployment/web", "app="+image, "-n", "app-shop")
	server.setRollout(t, 2, 1, "ReplicaSetUpdated", "the new pod starts")
	rolling := server.next(t, watcher)
	server.createPod(t, "web-new", "node-a", image)
	server.setPod(t, "web-new", "True")
	server.admin(t, nil, "delete", "pod", "web-old", "-n", "app-shop", "--force", "--grace-period=0")
	server.setRollout(t, 2, 1, "NewReplicaSetAvailable", "the new pod serves")
	served := server.next(t, watcher)

	digest := strings.TrimPrefix(anyDigest, "@")
	assert.ElementsMatch(t, []stateMessage{webIs("ok", "", ""), clusterIs("ok", "")}, opening.Messages)
	assert.Equal(t, []stateMessage{webIs("changing", "A new version of web is rolling out", digest)}, rolling.Messages)
	assert.Equal(t, []stateMessage{webIs("ok", "", digest)}, served.Messages, "nothing while the pods are replaced")
}

func TestAPIServer_ALostNodeOfThreeDegradesTheClusterAndSendsNothingOfAnAppThatServes(t *testing.T) {
	server := startStateWatcherServer(t)
	nodes := []string{"node-a", "node-b", "node-c"}
	joined := time.Now()
	for _, node := range nodes {
		server.admin(t, []byte(`{apiVersion: v1, kind: Node, metadata: {name: `+node+`}}`), "create", "-f", "-")
		server.beat(t, node, joined)
	}
	server.createPod(t, "web-1", "node-a", "registry.k8s.io/pause:3.10")
	server.setPod(t, "web-1", "True")
	server.setReady(t, 1, "rolled out")
	// The node was created a moment ago, and it counts as lost only if its readiness changed over a minute after that.
	ran := joined.Add(5 * time.Minute)

	watcher := server.startWatcher(t)
	opening := server.next(t, watcher)
	server.beat(t, "node-a", joined)
	server.beat(t, "node-b", joined)
	server.setStatus(t, "", "node/node-c", map[string]any{"conditions": []any{condition("Ready", "Unknown", "NodeStatusUnknown", "Kubelet stopped posting node status.", ran)}})
	lost := server.next(t, watcher)
	server.beat(t, "node-a", joined)
	server.beat(t, "node-c", ran.Add(time.Minute))
	back := server.next(t, watcher)

	assert.ElementsMatch(t, []stateMessage{webIs("ok", "", ""), clusterIs("ok", "")}, opening.Messages)
	assert.Equal(t, []stateMessage{clusterIs("degraded", "1 of 3 nodes is not ready: node-c")}, lost.Messages, "neither a heartbeat nor the app")
	assert.Equal(t, []stateMessage{clusterIs("ok", "")}, back.Messages)
}

func TestAPIServer_AFailedLabellerRunDegradesTheClusterUntilOneSucceeds(t *testing.T) {
	server := startStateWatcherServer(t)
	server.setReady(t, 1, "rolled out")
	rendered := testutil.Manifest(t, "mitstack-node-topology", server.components).Bytes
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	labeller := testutil.Field(t, testutil.Kind(testutil.Documents(t, rendered), "CronJob")[0], "metadata", "name").(string)
	begun := time.Now().Add(-time.Minute).Truncate(time.Second)
	run := func(name string, status map[string]any) {
		server.admin(t, nil, "create", "job", name, "--from=cronjob/"+labeller, "-n", "kube-system")
		server.setStatus(t, "kube-system", "job/"+name, map[string]any{"startTime": begun.UTC().Format(time.RFC3339), "active": 1})
		status["active"] = 0
		server.setStatus(t, "kube-system", "job/"+name, status)
	}

	watcher := server.startWatcher(t)
	opening := server.next(t, watcher)
	failedAt := begun.Add(10 * time.Second)
	run("first", map[string]any{"failed": 1, "conditions": []any{condition("FailureTarget", "True", "BackoffLimitExceeded", "", failedAt),
		condition("Failed", "True", "BackoffLimitExceeded", "Job has reached the specified backoff limit", failedAt)}})
	failed := server.next(t, watcher)
	doneAt := begun.Add(20 * time.Second)
	run("second", map[string]any{"succeeded": 1, "completionTime": doneAt.UTC().Format(time.RFC3339), "conditions": []any{
		condition("SuccessCriteriaMet", "True", "CompletionsReached", "", doneAt), condition("Complete", "True", "CompletionsReached", "", doneAt)}})
	succeeded := server.next(t, watcher)

	assert.ElementsMatch(t, []stateMessage{webIs("ok", "", ""), clusterIs("ok", "")}, opening.Messages)
	assert.Equal(t, []stateMessage{clusterIs("degraded", "The last run of "+labeller+" failed (BackoffLimitExceeded)")}, failed.Messages)
	assert.Equal(t, []stateMessage{clusterIs("ok", "")}, succeeded.Messages)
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
	out, err = run(mint("--audience", server.url, "--audience", "jwks-sha256:"+strings.Repeat("0a", 32), "--duration", "10m"))
	require.NoError(t, err, "the proof of a key set printed:\n%s", out)
	out, err = run([]string{"get", "deployments,pods,jobs,cronjobs,nodes,ingresses,persistentvolumeclaims", "-A"})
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
