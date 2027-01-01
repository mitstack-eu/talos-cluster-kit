//go:build apiserver

// The kit's jobs reach only what their rendered RBAC grants, run from the tools image against an API server at the
// Kubernetes release the kit pins.
package talosclusterkit

import (
	"bufio"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	apiServerPort = "6443"
	// serviceAccountDir is where a pod finds its service account's token, CA and namespace, as kubectl reads them.
	serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	// otherConfigMap stands for each ConfigMap in kube-system that neither script writes.
	otherConfigMap = "mitstack-apiserver-check-other"
)

func TestAPIServer_TheOutsideProbeAndTheSecurityScanWriteTheirOwnConfigMapAndNoOtherUnderTheRenderedRBAC(t *testing.T) {
	rendered, err := report.Manifests(report.Inputs{URL: "https://api.mitstack.dev/v1/cluster-reports", ListsURL: "https://api.mitstack.dev/v1/cluster-report-lists", SubscriptionID: "sub_0123456789ab", Resource: "example.cluster",
		ToolsImage: testutil.ToolsImage, ProofScript: "echo report-proof\n"})
	require.NoError(t, err)
	server := startAPIServer(t)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	server.admin(t, nil, "create", "configmap", otherConfigMap, "-n", "kube-system")

	t.Run("the outside probe writes its result into mitstack-mesh-probe", func(t *testing.T) {
		out, err := server.runCronJob(t, rendered, "mitstack-mesh-probe", nil)

		require.NoError(t, err, "the outside probe printed:\n%s", out)
		var result map[string]any
		require.NoError(t, json.Unmarshal([]byte(server.configMapData(t, "mitstack-mesh-probe")["result"]), &result))
		assert.ElementsMatch(t, []string{"probedAt", "plainCall", "unadmittedCall", "handshake", "gateways"}, slices.Collect(maps.Keys(result)))
	})

	t.Run("the security scan writes both summaries and its outcome into mitstack-security-scans when kube-bench left none", func(t *testing.T) {
		out, err := server.runCronJob(t, rendered, "mitstack-security-scan", nil)

		data := server.configMapData(t, "mitstack-security-scans")
		require.Contains(t, data, "last-run", "the security scan printed:\n%s", out)
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, "the security scan printed:\n%s", out)
		assert.Equal(t, 1, exit.ExitCode(), "the scan's exit status, which makes the Job run it again")
		assert.Equal(t, "the kube-bench step left no summary", summary(t, data, "kube-bench")["error"])
		assert.Equal(t, "kubescape", summary(t, data, "kubescape")["tool"])
		assert.Equal(t, float64(1), summary(t, data, "last-run")["exitStatus"])
		assert.Regexp(t, `^kube-bench: failed; kubescape: (ran|failed)$`, summary(t, data, "last-run")["output"])
	})

	t.Run("the security scan writes what kube-bench read of each control-plane process, of etcd's directory and of each kubeconfig as Talos keeps them", func(t *testing.T) {
		results := sharedDir(t)
		require.NoError(t, os.Chmod(results, 0o777))
		standIns := map[string][]string{"/results": {"-v", results + ":/results"}, "/processes": {"-v", controlPlaneProcesses(t) + ":/processes:ro"},
			"/var/lib/etcd": {"--tmpfs", "/var/lib/etcd:ro," + talosEtcdDirectory}}
		for _, path := range []string{constants.KubernetesSchedulerSecretsDir, constants.KubernetesControllerManagerSecretsDir} {
			secrets := sharedDir(t)
			require.NoError(t, os.WriteFile(filepath.Join(secrets, "kubeconfig"), []byte("apiVersion: v1\nkind: Config\n"), talosKubeconfigMode))
			standIns[path] = []string{"-v", secrets + ":" + path + ":ro"}
		}
		job, pod := cronJobPod(t, rendered, "mitstack-security-scan")
		bench := testutil.Item(t, pod, "kube-bench", "initContainers")
		benchArgs := append([]string{"run", "--rm"}, containerArgs(t, job, pod, bench, standIns)...)

		benchOut, benchErr := exec.Command("docker", append(append(benchArgs, server.toolsImage), command(t, bench)...)...).CombinedOutput()
		require.NoError(t, benchErr, "the kube-bench step printed:\n%s", benchOut)
		out, _ := server.runCronJob(t, rendered, "mitstack-security-scan", standIns)

		kubeBench := summary(t, server.configMapData(t, "mitstack-security-scans"), "kube-bench")
		require.NotContains(t, kubeBench, "error", "the scan printed:\n%s%s", benchOut, out)
		assert.Equal(t, "cis-1.10", kubeBench["profile"])
		assert.Positive(t, testutil.Field(t, kubeBench, "totals", "pass"), "kube-bench passed some check")
		var failed []any
		for _, check := range kubeBench["failed"].([]any) {
			failed = append(failed, testutil.Field(t, check, "id"))
		}
		for id, read := range map[string]string{"1.2.15": "the API server's --profiling=false", "1.3.2": "the controller manager's --profiling=false",
			"1.4.1": "the scheduler's --profiling=false", "1.1.11": "mode 700 on etcd's directory, which another user owns",
			"1.1.12": "etcd:etcd as the owner of etcd's directory, which Talos gives etcd's user and group", "1.1.15": "mode 400 on the scheduler's kubeconfig",
			"1.1.17": "mode 400 on the controller manager's kubeconfig"} {
			assert.NotContains(t, failed, id, "kube-bench read %s", read)
		}
		assert.Regexp(t, `^kube-bench: ran; kubescape: (ran|failed)$`, summary(t, server.configMapData(t, "mitstack-security-scans"), "last-run")["output"])
	})

	get := func(name string) []string { return []string{"get", "configmap", name, "-n", "kube-system"} }
	patch := func(name string) []string {
		return []string{"patch", "configmap", name, "-n", "kube-system", "--type", "merge", "-p", `{"data":{"written":"yes"}}`}
	}
	list := []string{"get", "configmaps", "-n", "kube-system"}
	for _, tc := range []struct {
		name, account string
		request       []string
	}{
		{"the outside probe lists kube-system's ConfigMaps", "mitstack-mesh-probe", list},
		{"the outside probe reads another ConfigMap", "mitstack-mesh-probe", get(otherConfigMap)},
		{"the outside probe patches another ConfigMap", "mitstack-mesh-probe", patch(otherConfigMap)},
		{"the outside probe patches the security scan's ConfigMap", "mitstack-mesh-probe", patch("mitstack-security-scans")},
		{"the security scan, which may read every ConfigMap for kubescape, patches another", "mitstack-security-scan", patch(otherConfigMap)},
		{"the security scan patches the outside probe's ConfigMap", "mitstack-security-scan", patch("mitstack-mesh-probe")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := server.as(t, tc.account, nil, append([]string{"kubectl"}, tc.request...)...)

			require.Error(t, err, "kubectl %v as %s printed:\n%s", tc.request, tc.account, out)
			assert.Contains(t, out, "(Forbidden)", "kubectl %v as %s", tc.request, tc.account)
		})
	}
}

func TestAPIServer_OnlyTheLeaseJobMayReadOrPatchThePushTokenSecretUnderTheRenderedRBAC(t *testing.T) {
	release, err := tokenAndLeasePlane(t, time.Now()).Release(controlplane.State{})
	require.NoError(t, err)
	var rendered []byte
	for _, name := range []string{"mitstack-cluster-tokens", "mitstack-telemetry"} {
		rendered = append(append(rendered, "\n---\n"...), testutil.Manifest(t, name, release.Components).Bytes...)
	}
	server := startAPIServer(t)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	const pushToken, other = "mitstack-telemetry-token", "mitstack-apiserver-check-other"
	server.admin(t, nil, "create", "secret", "generic", other, "-n", "kube-system")
	server.admin(t, nil, "create", "serviceaccount", "default", "-n", "kube-system")
	get := func(name string) []string { return []string{"kubectl", "get", "secret", name, "-n", "kube-system"} }
	patch := func(name string) []string {
		return []string{"kubectl", "patch", "secret", name, "-n", "kube-system", "--type", "merge", "-p", `{"stringData":{"token":"written"}}`}
	}

	for _, request := range [][]string{get(pushToken), patch(pushToken)} {
		out, err := server.asIn(t, "mitstack-node", "mitstack-telemetry-lease", nil, request...)

		require.NoError(t, err, "%v as the lease job printed:\n%s", request, out)
	}
	inCopy := func(verb, name string) []string {
		return []string{"kubectl", "auth", "can-i", verb, "secret/" + name, "-n", "mitstack-telemetry"}
	}
	out, err := server.asIn(t, "mitstack-node", "mitstack-telemetry-lease", nil, inCopy("patch", pushToken)...)
	require.NoError(t, err, "the lease job fills the Secret the Collector's cluster copy mounts: %s", out)
	for _, request := range [][]string{inCopy("get", pushToken), inCopy("patch", other), inCopy("create", pushToken)} {
		out, err := server.asIn(t, "mitstack-node", "mitstack-telemetry-lease", nil, request...)

		require.Error(t, err, "%v as the lease job printed:\n%s", request, out)
		assert.Equal(t, "no", strings.TrimSpace(out), "%v as the lease job", request)
	}
	for _, tc := range []struct {
		name, namespace, account string
		request                  []string
	}{
		{"the Collector's cluster copy reads its push token through the API", "mitstack-telemetry", "mitstack-telemetry-cluster",
			[]string{"kubectl", "get", "secret", pushToken, "-n", "mitstack-telemetry"}},
		{"the Collector's cluster copy reads the node copy's push token", "mitstack-telemetry", "mitstack-telemetry-cluster", get(pushToken)},
		{"the lease job reads another Secret", "mitstack-node", "mitstack-telemetry-lease", get(other)},
		{"the lease job patches another Secret", "mitstack-node", "mitstack-telemetry-lease", patch(other)},
		{"the lease job lists kube-system's Secrets", "mitstack-node", "mitstack-telemetry-lease", []string{"kubectl", "get", "secrets", "-n", "kube-system"}},
		{"the lease job creates a Secret", "mitstack-node", "mitstack-telemetry-lease", []string{"kubectl", "create", "secret", "generic", "new", "-n", "kube-system"}},
		{"the Collector, which parses untrusted logs, reads its push token through the API", "kube-system", "mitstack-telemetry", get(pushToken)},
		{"the repository token job reads the push token", "mitstack-node", "mitstack-repo-token", get(pushToken)},
		{"kube-system's default account patches the push token", "kube-system", "default", patch(pushToken)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := server.asIn(t, tc.namespace, tc.account, nil, tc.request...)

			require.Error(t, err, "%v as %s printed:\n%s", tc.request, tc.account, out)
			assert.Contains(t, out, "is forbidden", "the API server's refusal of %v as %s", tc.request, tc.account)
		})
	}
}

// Each part's instances run as its own service account, with a program that prints in place of the part's, since two of
// them share the API server's network here.
func TestAPIServer_OneInstanceOfEachPartUnderALeaseRunsItsProgramAndTheNextTakesOverOnceItDiesUnderTheRenderedRBAC(t *testing.T) {
	server := startAPIServer(t)
	three := []string{"fsn1", "hel1", "nbg1"}
	set, beside := renderAutoscaler(t)
	inputs := report.Inputs{URL: "https://api.mitstack.dev/v1/cluster-reports", ListsURL: "https://api.mitstack.dev/v1/cluster-report-lists", SubscriptionID: "sub_0123456789ab", Resource: "example.cluster",
		ToolsImage: testutil.ToolsImage, ProofScript: "echo report-proof\n",
		EgressGuard: &report.EgressGuardInputs{Origin: "https://api.mitstack.dev", Fixed: []netip.Prefix{netip.MustParsePrefix("10.244.0.0/16")}}}
	nodeReport, err := report.Manifests(inputs)
	require.NoError(t, err)
	listener, err := report.PushListenerManifests(inputs)
	require.NoError(t, err)
	beside = append(beside, components.Manifest{Name: "mitstack-node-report", Bytes: nodeReport}, components.Manifest{Name: report.PushListener, Bytes: listener})
	set, beside, err = set.OneActiveAcrossZones(three, three, beside, testutil.ToolsImage)
	require.NoError(t, err)
	manifests := slices.Concat(set.Served, set.Inline, beside)
	var leases []string
	for _, name := range []string{"local-path-provisioner", "sealed-secrets", "argocd", components.AutoscalerName, "mitstack-node-report", report.PushListener} {
		rendered := testutil.Manifest(t, name, manifests).Bytes
		server.admin(t, builtInObjects(t, rendered), "apply", "--server-side", "-f", "-")
		for _, deployment := range testutil.Kind(testutil.Documents(t, rendered), "Deployment") {
			pod := testutil.Field(t, deployment, "spec", "template", "spec")
			for _, container := range testutil.Field(t, pod, "containers").([]any) {
				words, _ := container.(map[string]any)["command"].([]any)
				if len(words) == 0 || !strings.HasSuffix(words[0].(string), "/run-with-lease") {
					continue
				}
				line := command(t, container)
				lease := line[slices.Index(line, "--lease")+1]
				leases = append(leases, lease)
				replaced := ""
				if i := slices.Index(line, "--replaces"); i >= 0 {
					replaced = line[i+1]
				}
				t.Run(lease, func(t *testing.T) {
					t.Parallel()
					server.takeTurns(t, testutil.Field(t, pod, "serviceAccountName").(string), lease, replaced)
				})
			}
		}
	}
	assert.Len(t, leases, 8, "the Leases the parts hold: %v", leases)
}

// takeTurns runs two instances under lease as account, the first beside a pod named replaced where it names one, and
// checks that one at a time runs its program.
func (s *apiServer) takeTurns(t *testing.T, account, lease, replaced string) {
	t.Helper()
	const runs = "the program runs"
	namespace, name, _ := strings.Cut(lease, "/")
	start := func(instance string) *followedContainer {
		container := s.etcd + "-" + name + "-" + instance
		t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", container).Run() })
		line := []string{"run-with-lease", "--lease", lease}
		if replaced != "" {
			line = append(line, "--replaces", replaced)
		}
		followed := followOutput(t, s.asInCommand(t, namespace, account, []string{"--name", container, "-e", "POD_NAME=" + instance, "-e", "POD_IP=127.0.0.1"},
			append(line, "--", "bash", "-c", "echo '"+runs+"'; exec sleep infinity")...))
		followed.name = container
		return followed
	}
	idle := func(instance *followedContainer, why string) {
		require.Never(t, func() bool { return instance.printedLines([]string{runs}) > 0 }, 10*time.Second, time.Second, why)
	}
	if replaced != "" {
		s.admin(t, []byte(fmt.Sprintf(`{apiVersion: v1, kind: Pod, metadata: {name: %s, namespace: %s},
 spec: {serviceAccountName: %s, automountServiceAccountToken: false, containers: [{name: app, image: registry.k8s.io/pause:3.10}]}}`,
			replaced, namespace, account)), "create", "-f", "-")
	}
	first := start("first")
	if replaced != "" {
		first.await(t, time.Minute, "waiting for the pod "+namespace+"/"+replaced+" to be gone")
		idle(first, "the program waits for the pod that runs it without the Lease")
		s.admin(t, nil, "delete", "pod", replaced, "-n", namespace, "--grace-period=0", "--force")
	}
	first.await(t, time.Minute, runs)

	second := start("second")
	idle(second, "a second instance's program waits while the first holds the Lease")
	testutil.Docker(t, "kill", first.name)

	second.await(t, 90*time.Second, runs)
}

// talosNodeRequests lets each node create certificate signing requests, as Talos binds the role on every cluster.
const talosNodeRequests = `{apiVersion: rbac.authorization.k8s.io/v1, kind: ClusterRoleBinding, metadata: {name: system-bootstrap-node-bootstrapper},
  roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: "system:node-bootstrapper"},
  subjects: [{apiGroup: rbac.authorization.k8s.io, kind: Group, name: "system:bootstrappers:nodes"}, {apiGroup: rbac.authorization.k8s.io, kind: Group, name: "system:nodes"}]}`

// appRequests lets an app's service account create certificate signing requests, so only the approver can refuse them.
const appRequests = `{apiVersion: rbac.authorization.k8s.io/v1, kind: ClusterRoleBinding, metadata: {name: mitstack-apiserver-check-app-requests},
  roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: "system:node-bootstrapper"},
  subjects: [{kind: ServiceAccount, name: web, namespace: app-shop}]}`

// servingRequester is who creates a certificate signing request, as kubectl's impersonation arguments.
type servingRequester []string

var (
	nodeFsn1 = servingRequester{"--as", "system:node:shop-node-fsn1", "--as-group", "system:nodes", "--as-group", "system:authenticated"}
	appPod   = servingRequester{"--as", "system:serviceaccount:app-shop:web", "--as-group", "system:serviceaccounts", "--as-group", "system:authenticated"}
)

func TestAPIServer_TheApproverApprovesANodesOwnServingRequestAndLeavesOneNamingAnotherNodeOrFromNoNodeUnapproved(t *testing.T) {
	approver := testutil.Manifest(t, "kubelet-serving-cert-approver", components.Default().Served)
	server := startAPIServer(t)
	server.admin(t, builtInObjects(t, approver.Bytes), "apply", "-f", "-")
	server.admin(t, []byte(talosNodeRequests+"\n---\n"+appRequests), "apply", "-f", "-")
	logs := server.startApprover(t, approver.Bytes)

	for _, tc := range []struct {
		name       string
		requester  servingRequester
		commonName string
		dnsName    string
		address    string
		approved   bool
	}{
		{"a node asking for its own name and address is approved", nodeFsn1, "system:node:shop-node-fsn1", "shop-node-fsn1", "10.0.0.4", true},
		{"a node asking under the name of another node is left unapproved", nodeFsn1, "system:node:shop-node-nbg1", "shop-node-nbg1", "10.0.0.5", false},
		{"an app's service account asking under a node's name is left unapproved", appPod, "system:node:shop-node-fsn1", "shop-node-fsn1", "10.0.0.4", false},
		{"a node asking under its own name for another node's address is approved, the gap the approver leaves", nodeFsn1, "system:node:shop-node-fsn1", "shop-node-fsn1", "10.0.0.5", true},
		{"a node asking under its own name for another node's host name is approved, the same gap", nodeFsn1, "system:node:shop-node-fsn1", "shop-node-nbg1", "10.0.0.4", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := "shop-node-serving-" + strings.ToLower(rand.Text()[:8])
			request := servingRequest(t, name, tc.commonName, tc.dnsName, netip.MustParseAddr(tc.address))

			server.admin(t, request, append(slices.Clone(tc.requester), "create", "-f", "-")...)

			if tc.approved {
				logs.await(t, time.Minute, name, "The Certificate Signing Request has been approved")
			} else {
				logs.await(t, time.Minute, name, "Unable to recognize the Certificate Signing Request")
			}
			conditions := string(server.admin(t, nil, "get", "csr", name, "-o", "jsonpath={.status.conditions[*].type}"))
			assert.Equal(t, map[bool]string{true: "Approved", false: ""}[tc.approved], conditions, "the conditions of %s", name)
		})
	}
}

// servingRequest is a kubelet's request for a serving certificate of commonName for dnsName and address, as the object
// the API server takes.
func servingRequest(t *testing.T, name, commonName, dnsName string, address netip.Addr) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject:  pkix.Name{CommonName: commonName, Organization: []string{"system:nodes"}},
		DNSNames: []string{dnsName}, IPAddresses: []net.IP{address.AsSlice()},
	}, key)
	require.NoError(t, err)
	request := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
	return fmt.Appendf(nil, `{apiVersion: certificates.k8s.io/v1, kind: CertificateSigningRequest, metadata: {name: %s},
  spec: {signerName: kubernetes.io/kubelet-serving, usages: [digital signature, server auth], request: %s}}`, name, base64.StdEncoding.EncodeToString(request))
}

// startApprover runs the approver's container as its Deployment runs it, with its service account's token, and follows
// what it prints once it watches certificate signing requests.
func (s *apiServer) startApprover(t *testing.T, rendered []byte) *followedContainer {
	t.Helper()
	deployment := testutil.Named(t, testutil.Documents(t, rendered), "Deployment", "kubelet-serving-cert-approver")
	namespace := testutil.Field(t, deployment, "metadata", "namespace").(string)
	pod := testutil.Field(t, deployment, "spec", "template", "spec")
	container := testutil.Field(t, pod, "containers", "0")
	name := s.etcd + "-approver"
	args := []string{"run", "-d", "--name", name, "--network", "container:" + s.etcd, "--read-only", "--cap-drop", "ALL",
		"--security-opt", "no-new-privileges",
		"--user", fmt.Sprint(testutil.Field(t, pod, "securityContext", "runAsUser"), ":", testutil.Field(t, pod, "securityContext", "runAsGroup")),
		"--group-add", fmt.Sprint(testutil.Field(t, pod, "securityContext", "fsGroup")),
		"-v", s.serviceAccount(t, namespace, testutil.Field(t, pod, "serviceAccountName").(string)) + ":" + serviceAccountDir + ":ro",
		"-e", "KUBERNETES_SERVICE_HOST=127.0.0.1", "-e", "KUBERNETES_SERVICE_PORT=" + apiServerPort}
	for _, env := range testutil.Field(t, container, "env").([]any) {
		args = append(args, "-e", envVariable(t, env, namespace))
	}
	args = append(args, testutil.Pull(t, testutil.Field(t, container, "image").(string)))
	for _, arg := range testutil.Field(t, container, "args").([]any) {
		args = append(args, arg.(string))
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	testutil.Docker(t, args...)
	logs := followLogs(t, name)
	logs.await(t, 2*time.Minute, "Starting workers", "certificatesigningrequest")
	return logs
}

// followedContainer holds each line a running container prints.
type followedContainer struct {
	name    string
	mu      sync.Mutex
	output  []string
	printed chan struct{}
	stopped chan struct{}
}

// followLogs follows what the running container name prints until the test ends.
func followLogs(t *testing.T, name string) *followedContainer {
	t.Helper()
	c := followOutput(t, exec.Command("docker", "logs", "--follow", name))
	c.name = name
	return c
}

// followOutput starts follow and holds each line it prints until the test ends.
func followOutput(t *testing.T, follow *exec.Cmd) *followedContainer {
	t.Helper()
	c := &followedContainer{printed: make(chan struct{}, 1), stopped: make(chan struct{})}
	reader, writer := io.Pipe()
	follow.Stdout, follow.Stderr = writer, writer
	require.NoError(t, follow.Start())
	t.Cleanup(func() { _ = follow.Process.Kill() })
	go func() { _ = writer.CloseWithError(follow.Wait()) }()
	go func() {
		defer close(c.stopped)
		scanner := bufio.NewScanner(reader)
		for scanner.Scan() {
			c.mu.Lock()
			c.output = append(c.output, scanner.Text())
			c.mu.Unlock()
			select {
			case c.printed <- struct{}{}:
			default:
			}
		}
	}()
	return c
}

// await returns once the container prints a line holding every one of texts, and fails if it stops or within passes first.
func (c *followedContainer) await(t *testing.T, within time.Duration, texts ...string) {
	t.Helper()
	c.awaitLines(t, within, 1, texts...)
}

// awaitLines returns once the container prints lines lines that each hold every one of texts, and fails if it stops or
// within passes first.
func (c *followedContainer) awaitLines(t *testing.T, within time.Duration, lines int, texts ...string) {
	t.Helper()
	deadline := time.NewTimer(within)
	defer deadline.Stop()
	for {
		if c.printedLines(texts) >= lines {
			return
		}
		select {
		case <-c.printed:
		case <-c.stopped:
			if c.printedLines(texts) < lines {
				require.FailNow(t, "the container stopped", "waiting for %d lines holding %q it printed:\n%s", lines, texts, c.log())
			}
			return
		case <-deadline.C:
			require.FailNow(t, "the container never printed what was awaited", "waiting %s for %d lines holding %q it printed:\n%s", within, lines, texts, c.log())
		}
	}
}

// printedLines counts the lines the container printed that hold every one of texts.
func (c *followedContainer) printedLines(texts []string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for _, line := range c.output {
		if !slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(line, text) }) {
			count++
		}
	}
	return count
}

func (c *followedContainer) log() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Join(c.output, "\n")
}

func summary(t *testing.T, data map[string]string, key string) map[string]any {
	t.Helper()
	var s map[string]any
	require.NoError(t, json.Unmarshal([]byte(data[key]), &s), "the %s summary: %s", key, data[key])
	return s
}

// apiServer is an etcd and a kube-apiserver from the images the kit pins for Talos, the API server in etcd's network
// namespace, which every container the test runs joins, so each reaches the API server at 127.0.0.1.
type apiServer struct {
	toolsImage string
	etcd       string
	keys       string
	// ca is the cluster's authority, which signs the API server's certificate and is the ca.crt each pod trusts.
	ca gateway.CA
}

// startAPIServer runs etcd and the API server, with flags added to those every check runs it with.
func startAPIServer(t *testing.T, flags ...string) *apiServer {
	t.Helper()
	toolsImage := os.Getenv("TOOLS_IMAGE")
	require.NotEmpty(t, toolsImage, "TOOLS_IMAGE names the tools image to run, as the Go template's image gate passes it to scripts/image-check.sh")
	s := &apiServer{toolsImage: toolsImage, etcd: "mitstack-apiserver-check-" + strings.ToLower(rand.Text()[:8]), keys: sharedDir(t)}
	s.writeKeys(t)
	apiServer := s.etcd + "-apiserver"
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", apiServer, s.etcd).Run() })

	testutil.Docker(t, "run", "-d", "--rm", "--name", s.etcd, "--tmpfs", "/var/lib/etcd", testutil.Pull(t, talosImage(t, "registry.k8s.io/etcd")),
		"/usr/local/bin/etcd", "--data-dir", "/var/lib/etcd",
		"--listen-client-urls", "http://127.0.0.1:2379", "--advertise-client-urls", "http://127.0.0.1:2379")
	testutil.Docker(t, append([]string{"run", "-d", "--rm", "--name", apiServer, "--network", "container:" + s.etcd, "-v", s.keys + ":/keys:ro",
		"-v", s.keys + ":" + constants.KubernetesAPIServerSecretsDir + ":ro", // where Talos gives the API server the cluster's authority
		"--entrypoint", "/usr/local/bin/kube-apiserver", testutil.Pull(t, talosImage(t, "registry.k8s.io/kube-apiserver")),
		"--etcd-servers", "http://127.0.0.1:2379", "--secure-port", apiServerPort, "--authorization-mode", "RBAC",
		"--allow-privileged=true", // as Talos runs it, so the API server admits a component that ships a privileged container
		"--token-auth-file", "/keys/tokens.csv", "--tls-cert-file", "/keys/serving.crt", "--tls-private-key-file", "/keys/serving.key",
		"--service-account-issuer", "https://kubernetes.default.svc", "--service-account-key-file", "/keys/serving.key",
		"--service-account-signing-key-file", "/keys/serving.key", "--service-cluster-ip-range", "10.96.0.0/16"}, flags...)...)
	ready := func() bool { return s.adminCommand(nil, "get", "--raw", "/readyz").Run() == nil }
	if !assert.Eventually(t, ready, 2*time.Minute, 2*time.Second) {
		logs, _ := exec.Command("docker", "logs", apiServer).CombinedOutput()
		require.FailNow(t, "the API server never answered /readyz", "%s", logs)
	}
	return s
}

// auditedWatches are the flags with which the API server prints a line holding ResponseStarted once a watch is open.
var auditedWatches = []string{"--audit-policy-file", "/keys/audit.yaml", "--audit-log-path", "-"}

const auditPolicy = `apiVersion: audit.k8s.io/v1
kind: Policy
omitStages: [RequestReceived, ResponseComplete]
rules: [{level: Metadata, verbs: [watch]}, {level: None}]
`

// run starts image beside the API server, with argsAround's docker arguments before its "--" and the container's after
// it, and returns the container's name, which ends in name.
func (s *apiServer) run(t *testing.T, name, image string, argsAround ...string) string {
	t.Helper()
	split := slices.Index(argsAround, "--")
	container := s.etcd + "-" + name
	if image != s.toolsImage {
		image = testutil.Pull(t, image)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", container).Run() })
	testutil.Docker(t, slices.Concat([]string{"run", "-d", "--name", container, "--network", "container:" + s.etcd, "-v", s.keys + ":/keys:ro"},
		argsAround[:split], []string{image}, argsAround[split+1:])...)
	return container
}

// writeKeys writes a CA, the API server's certificate for 127.0.0.1, whose key also signs service account tokens, and
// the kubeconfig of an admin the API server knows by a static token.
func (s *apiServer) writeKeys(t *testing.T) {
	t.Helper()
	loopback := netip.MustParseAddr("127.0.0.1")
	ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{loopback})
	require.NoError(t, err)
	s.ca = ca
	serving, err := ca.Issue(loopback, time.Now(), time.Hour)
	require.NoError(t, err)
	token := rand.Text()
	kubeconfig := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters: [{name: check, cluster: {server: "https://127.0.0.1:%s", certificate-authority: /keys/ca.crt}}]
users: [{name: admin, user: {token: %s}}]
contexts: [{name: check, context: {cluster: check, user: admin}}]
current-context: check
`, apiServerPort, token)
	writeFiles(t, s.keys, map[string][]byte{"ca.crt": ca.Cert, "serving.crt": serving.Cert, "serving.key": serving.Key,
		"tokens.csv": []byte(token + ",admin,admin,system:masters\n"), "admin.kubeconfig": []byte(kubeconfig), "audit.yaml": []byte(auditPolicy)})
}

func (s *apiServer) adminCommand(stdin []byte, args ...string) *exec.Cmd {
	cmd := exec.Command("docker", append([]string{"run", "-i", "--rm", "--network", "container:" + s.etcd,
		"-v", s.keys + ":/keys:ro", s.toolsImage, "kubectl", "--kubeconfig", "/keys/admin.kubeconfig"}, args...)...)
	cmd.Stdin = bytes.NewReader(stdin)
	return cmd
}

// admin runs kubectl in the tools image as the cluster's admin and returns what it printed on stdout.
func (s *apiServer) admin(t *testing.T, stdin []byte, args ...string) []byte {
	t.Helper()
	var stderr bytes.Buffer
	cmd := s.adminCommand(stdin, args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "kubectl %v as the admin: %s", args, stderr.String())
	return out
}

func (s *apiServer) configMapData(t *testing.T, name string) map[string]string {
	t.Helper()
	var configMap struct{ Data map[string]string }
	require.NoError(t, json.Unmarshal(s.admin(t, nil, "get", "configmap", name, "-n", "kube-system", "-o", "json"), &configMap))
	return configMap.Data
}

// as runs command in the tools image as account in kube-system, whose token sits where a pod finds it.
func (s *apiServer) as(t *testing.T, account string, dockerArgs []string, command ...string) (string, error) {
	t.Helper()
	return s.asIn(t, "kube-system", account, dockerArgs, command...)
}

// asIn runs command in the tools image as account in namespace, whose token sits where a pod finds it.
func (s *apiServer) asIn(t *testing.T, namespace, account string, dockerArgs []string, command ...string) (string, error) {
	t.Helper()
	out, err := s.asInCommand(t, namespace, account, dockerArgs, command...).CombinedOutput()
	return string(out), err
}

// asInCommand is the command asIn runs, not yet started.
func (s *apiServer) asInCommand(t *testing.T, namespace, account string, dockerArgs []string, command ...string) *exec.Cmd {
	t.Helper()
	args := []string{"run", "--rm", "--network", "container:" + s.etcd, "-v", s.serviceAccount(t, namespace, account) + ":" + serviceAccountDir + ":ro",
		"-e", "KUBERNETES_SERVICE_HOST=127.0.0.1", "-e", "KUBERNETES_SERVICE_PORT=" + apiServerPort}
	return exec.Command("docker", append(append(append(args, dockerArgs...), s.toolsImage), command...)...)
}

// serviceAccount is a directory holding a token the API server issues to account in namespace, its CA and namespace.
func (s *apiServer) serviceAccount(t *testing.T, namespace, account string) string {
	t.Helper()
	ca, err := os.ReadFile(filepath.Join(s.keys, "ca.crt"))
	require.NoError(t, err)
	dir := sharedDir(t)
	writeFiles(t, dir, map[string][]byte{"token": s.admin(t, nil, "create", "token", account, "-n", namespace),
		"ca.crt": ca, "namespace": []byte(namespace)})
	return dir
}

// networkAddress is field of container's network: IPAddress, its own address, which a pod sharing its network listens on,
// or Gateway, the address at which a container on that network reaches this host.
func networkAddress(t *testing.T, container, field string) netip.Addr {
	t.Helper()
	out, err := exec.Command("docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{."+field+"}}{{end}}", container).CombinedOutput()
	require.NoError(t, err, "%s", out)
	address, err := netip.ParseAddr(strings.TrimSpace(string(out)))
	require.NoError(t, err, "the %s of %s's network", field, container)
	return address
}

// serveHTTPS serves handler over HTTPS at address until the test ends, and returns its URL and a directory whose ca.crt
// a client trusts it by.
func serveHTTPS(t *testing.T, address netip.Addr, handler http.HandlerFunc) (url, caDir string) {
	t.Helper()
	ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{address})
	require.NoError(t, err)
	serving, err := ca.Issue(address, time.Now(), time.Hour)
	require.NoError(t, err)
	certificate, err := tls.X509KeyPair(serving.Cert, serving.Key)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", netip.AddrPortFrom(address, 0).String())
	require.NoError(t, err)
	srv := httptest.NewUnstartedServer(handler)
	srv.Listener = listener
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{certificate}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	caDir = sharedDir(t)
	writeFiles(t, caDir, map[string][]byte{"ca.crt": ca.Cert})
	return srv.URL, caDir
}

// talosEtcdDirectory is the mode and owner Talos gives /var/lib/etcd, as tmpfs options.
const talosEtcdDirectory = "mode=0700,uid=60,gid=60"

// talosKubeconfigMode is the mode Talos writes the scheduler's and the controller manager's kubeconfigs with.
const talosKubeconfigMode = 0o400

// controlPlaneProcesses writes the command line the scan's reader writes for each component kube-bench reads, each with
// the flag the scan test reads back, into a directory the kube-bench step mounts where its pod mounts the reader's.
func controlPlaneProcesses(t *testing.T) string {
	t.Helper()
	dir := sharedDir(t)
	for name, line := range map[string]string{"apiserver": "kube-apiserver --profiling=false", "controllermanager": "kube-controller-manager --profiling=false",
		"scheduler": "kube-scheduler --profiling=false", "etcd": "etcd --data-dir=/var/lib/etcd", "kubelet": "kubelet"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("/usr/local/bin/"+line+"\n"), 0o644))
	}
	return dir
}

func cronJobPod(t *testing.T, rendered []byte, name string) (job map[string]any, pod any) {
	t.Helper()
	job = testutil.Named(t, testutil.Documents(t, rendered), "CronJob", name)
	return job, testutil.Field(t, job, "spec", "jobTemplate", "spec", "template", "spec")
}

// runCronJob runs the CronJob name's first container as its pod runs it, with its service account's token.
func (s *apiServer) runCronJob(t *testing.T, rendered []byte, name string, standIns map[string][]string) (string, error) {
	t.Helper()
	job, pod := cronJobPod(t, rendered, name)
	container := testutil.Field(t, pod, "containers", "0")
	return s.as(t, testutil.Field(t, pod, "serviceAccountName").(string), containerArgs(t, job, pod, container, standIns), command(t, container)...)
}

// containerArgs are the docker run arguments that give container its pod's security context and environment, a tmpfs at
// each emptyDir it mounts and a stand-in where one is given, and leave out a host path that has no stand-in.
func containerArgs(t *testing.T, job, pod, container any, standIns map[string][]string) []string {
	t.Helper()
	security := testutil.Field(t, container, "securityContext")
	user := testutil.Field(t, security, "runAsUser")
	if user == nil {
		user = testutil.Field(t, pod, "securityContext", "runAsUser")
	}
	args := []string{"--user", fmt.Sprint(user)}
	if testutil.Field(t, security, "readOnlyRootFilesystem") == true {
		args = append(args, "--read-only")
	}
	if testutil.Field(t, security, "allowPrivilegeEscalation") == false {
		args = append(args, "--security-opt", "no-new-privileges")
	}
	for _, capability := range testutil.Field(t, security, "capabilities", "drop").([]any) {
		args = append(args, "--cap-drop", capability.(string))
	}
	emptyDirs := tmpfsOptions(t, pod)
	mounts, _ := testutil.Field(t, container, "volumeMounts").([]any)
	for _, mount := range mounts {
		path := testutil.Field(t, mount, "mountPath").(string)
		if standIn, ok := standIns[path]; ok {
			args = append(args, standIn...)
		} else if options, ok := emptyDirs[testutil.Field(t, mount, "name")]; ok {
			args = append(args, "--tmpfs", path+options)
		}
	}
	for _, env := range testutil.Field(t, container, "env").([]any) {
		args = append(args, "-e", envVariable(t, env, testutil.Field(t, job, "metadata", "namespace").(string)))
	}
	return args
}

func command(t *testing.T, container any) []string {
	t.Helper()
	var words []string
	for _, word := range testutil.Field(t, container, "command").([]any) {
		words = append(words, word.(string))
	}
	return words
}

// tmpfsOptions maps each emptyDir volume of pod to the options of its docker tmpfs, sized as the kubelet sizes one in memory.
func tmpfsOptions(t *testing.T, pod any) map[any]string {
	t.Helper()
	options := map[any]string{}
	for _, volume := range testutil.Field(t, pod, "volumes").([]any) {
		emptyDir, isEmptyDir := volume.(map[string]any)["emptyDir"].(map[string]any)
		if !isEmptyDir {
			continue
		}
		name := testutil.Field(t, volume, "name")
		options[name] = ""
		if limit, sized := emptyDir["sizeLimit"].(string); sized && emptyDir["medium"] == "Memory" {
			size := resource.MustParse(limit)
			options[name] = fmt.Sprintf(":size=%d", size.Value())
		}
	}
	return options
}

// podNode is the node a container under test reads itself on.
const podNode = "shop-node-hel1"

// envVariable is one variable of a container's environment as the kubelet sets it, reading a field reference from the
// pod's name, namespace, node or node's address, the fields the kit's pods read, and a stand-in for a Secret's value.
func envVariable(t *testing.T, env any, namespace string) string {
	t.Helper()
	name := testutil.Field(t, env, "name").(string)
	if _, isReference := env.(map[string]any)["valueFrom"]; isReference {
		if testutil.Field(t, env, "valueFrom", "secretKeyRef") != nil {
			return name + "=stand-in-secret"
		}
		field := testutil.Field(t, env, "valueFrom", "fieldRef", "fieldPath").(string)
		value, known := map[string]string{"metadata.name": "stand-in-pod", "metadata.namespace": namespace, "spec.nodeName": podNode, "status.hostIP": "127.0.0.1"}[field]
		require.True(t, known, "%s reads the field %s", name, field)
		return name + "=" + value
	}
	return name + "=" + fmt.Sprint(testutil.Field(t, env, "value"))
}

// wrongPatch is a merge patch that an admission policy refuses a service account of mitstack-node.
type wrongPatch struct {
	account, namespace string
	object             string // as kubectl's type/name
	body               string
	refusal            string // a part of the refusal that names the policy
}

// syncWaves applies the named manifest of release in the order of its sync waves, without the CiliumNetworkPolicy, whose
// type the bare API server lacks, calls applied after each object, and starts the wave after one that binds an admission
// policy once the API server enforces that policy on wrong.
func (s *apiServer) syncWaves(t *testing.T, release []components.Manifest, name string, wrong wrongPatch, applied func(doc map[string]any)) {
	t.Helper()
	params := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "argocd", release).Bytes), "ConfigMap", "argocd-cmd-params-cm")
	require.NotContains(t, params["data"], "controller.sync.wave.delay.seconds", "the README counts on Argo CD's default wait between waves")
	docs := slices.DeleteFunc(testutil.Documents(t, testutil.Manifest(t, name, release).Bytes),
		func(doc map[string]any) bool { return doc["kind"] == "CiliumNetworkPolicy" })
	slices.SortStableFunc(docs, func(a, b map[string]any) int { return testutil.SyncWave(t, a) - testutil.SyncWave(t, b) })

	bound, enforced := false, false
	for i, doc := range docs {
		if bound && testutil.SyncWave(t, docs[i-1]) != testutil.SyncWave(t, doc) {
			s.awaitRefusal(t, wrong)
			bound, enforced = false, true
		}
		s.admin(t, jsonOf(t, doc), "apply", "-f", "-")
		bound = bound || doc["kind"] == "ValidatingAdmissionPolicyBinding"
		applied(doc)
	}
	require.True(t, enforced, "a wave after the one that binds the admission policy of %s", name)
}

// awaitRefusal returns once the policy refuses wrong, tried as a dry run, which changes nothing when it is let through,
// under the account's name in the group system:masters, so that RBAC allows it and only the policy can refuse it.
func (s *apiServer) awaitRefusal(t *testing.T, wrong wrongPatch) {
	t.Helper()
	started := time.Now()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		out, err := s.adminCommand(nil, "patch", wrong.object, "-n", wrong.namespace, "--type", "merge", "-p", wrong.body, "--dry-run=server",
			"--as", "system:serviceaccount:mitstack-node:"+wrong.account, "--as-group", "system:masters").CombinedOutput()
		waited := time.Since(started).Round(time.Millisecond)
		assert.Error(c, err, "%s after its policy was bound, the patch %s of %s by %s printed:\n%s", waited, wrong.body, wrong.object, wrong.account, out)
		assert.Contains(c, string(out), wrong.refusal, "the admission policy's refusal, %s after it was bound", waited)
	}, 30*time.Second, time.Second)
}

// builtInObjects are the objects of rendered in a built-in API group, in Talos's order, which leaves out each kind whose
// CRD the bare API server lacks, after a Namespace for each namespace they name that another manifest creates.
func builtInObjects(t *testing.T, rendered []byte) []byte {
	t.Helper()
	objects := testutil.TalosOrder(t, map[string][]byte{"mitstack-node-report": rendered})
	created := map[string]bool{}
	for _, o := range objects {
		if o.Doc["kind"] == "Namespace" {
			created[testutil.Field(t, o.Doc, "metadata", "name").(string)] = true
		}
	}
	var out bytes.Buffer
	write := func(doc map[string]any) {
		data, err := yaml.Marshal(doc)
		require.NoError(t, err)
		out.WriteString("---\n")
		out.Write(data)
	}
	for _, o := range objects {
		if namespace, _ := o.Doc["metadata"].(map[string]any)["namespace"].(string); namespace != "" && !created[namespace] {
			created[namespace] = true
			write(map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": namespace}})
		}
	}
	for _, o := range objects {
		if group, _, _ := strings.Cut(o.Doc["apiVersion"].(string), "/"); !strings.Contains(group, ".") || strings.HasSuffix(group, ".k8s.io") {
			write(o.Doc)
		}
	}
	return out.Bytes()
}

// talosImage is the image of name that the kit pins for Talos to run.
func talosImage(t *testing.T, name string) string {
	t.Helper()
	images := components.Default().TalosImages
	i := slices.IndexFunc(images, func(image components.Image) bool { return image.Name == name })
	require.GreaterOrEqual(t, i, 0, "the kit pins no %s", name)
	return images[i].Ref()
}

// kubeletCertificate is the certificate, the authority sent beside it if any, and the key a kubelet serves, in PEM.
type kubeletCertificate struct {
	leaf, authority, key []byte
}

// startKubelet serves files over TLS with certificate on port of the API server's network namespace, where a caller
// told the node's address is 127.0.0.1 reaches its kubelet, and returns the directory it serves them from.
func (s *apiServer) startKubelet(t *testing.T, certificate kubeletCertificate, port string, files map[string][]byte) string {
	t.Helper()
	dir := sharedDir(t)
	for name := range files {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(name)), 0o755))
	}
	writeFiles(t, dir, files)
	writeFiles(t, dir, map[string][]byte{"kubelet.crt": certificate.leaf, "kubelet.key": certificate.key})
	serve := []string{"openssl", "s_server", "-quiet", "-accept", port, "-cert", "kubelet.crt", "-key", "kubelet.key", "-WWW"}
	if certificate.authority != nil {
		writeFiles(t, dir, map[string][]byte{"authority.crt": certificate.authority})
		serve = append(serve, "-cert_chain", "authority.crt")
	}
	name := s.etcd + "-kubelet-" + port
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	testutil.Docker(t, slices.Concat([]string{"run", "-d", "--name", name, "--network", "container:" + s.etcd, "-v", dir + ":/kubelet:ro", "-w", "/kubelet",
		s.toolsImage}, serve)...)
	return dir
}

func TestAPIServer_WithTheRenderedArgumentsReadsLogsThroughAKubeletTheClustersAuthoritySignedAndRefusesOneAnotherAuthoritySigned(t *testing.T) {
	server := startAPIServer(t, renderedAPIServerFlags(t)...)
	loopback := netip.MustParseAddr("127.0.0.1")
	signed, err := server.ca.Issue(loopback, time.Now(), time.Hour)
	require.NoError(t, err)
	other, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{loopback})
	require.NoError(t, err)
	foreign, err := other.Issue(loopback, time.Now(), time.Hour)
	require.NoError(t, err)
	server.standInNode(t, "signed-node", "10250", "on-signed-node", kubeletCertificate{leaf: signed.Cert, key: signed.Key})
	server.standInNode(t, "foreign-node", "10251", "on-foreign-node", kubeletCertificate{leaf: foreign.Cert, key: foreign.Key})

	signedLogs, signedErr := server.adminCommand(nil, "logs", "on-signed-node").CombinedOutput()
	foreignLogs, foreignErr := server.adminCommand(nil, "logs", "on-foreign-node").CombinedOutput()

	require.NoError(t, signedErr, "%s", signedLogs)
	assert.Equal(t, standInLogLine, string(signedLogs), "the log the kubelet the cluster's authority signed serves")
	require.Error(t, foreignErr, "kubectl logs through a kubelet another authority signed printed %s", foreignLogs)
	assert.Contains(t, string(foreignLogs), "x509: certificate signed by unknown authority")
	assert.NotContains(t, string(foreignLogs), standInLogLine, "the log of a kubelet another authority signed")
}

// renderedAPIServerFlags is each argument the kit renders for the API server of a cluster whose kubelets all verify.
func renderedAPIServerFlags(t *testing.T) []string {
	t.Helper()
	cluster := testutil.NewCluster(t)
	cluster.VerifiesKubelets = true
	rendered, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	configs := testutil.Kind(testutil.Documents(t, rendered), "KubeAPIServerConfig")
	require.Len(t, configs, 1, "the API server's configuration")
	var flags []string
	for name, value := range testutil.Field(t, configs[0], "extraArgs").(map[string]any) {
		flags = append(flags, fmt.Sprintf("--%s=%v", name, value))
	}
	return flags
}

// standInNode registers a node at 127.0.0.1 whose kubelet on port serves the log of pod, a pod bound to it.
func (s *apiServer) standInNode(t *testing.T, node, port, pod string, certificate kubeletCertificate) {
	t.Helper()
	s.startKubelet(t, certificate, port, map[string][]byte{"containerLogs/default/" + pod + "/app": []byte(standInLogLine)})
	s.admin(t, []byte(fmt.Sprintf(`{apiVersion: v1, kind: ServiceAccount, metadata: {name: default, namespace: default}}
---
{apiVersion: v1, kind: Node, metadata: {name: %s}}
---
{apiVersion: v1, kind: Pod, metadata: {name: %s, namespace: default},
 spec: {nodeName: %s, automountServiceAccountToken: false, containers: [{name: app, image: registry.k8s.io/pause:3.10}]}}
`, node, pod, node)), "apply", "-f", "-")
	s.admin(t, nil, "patch", "node", node, "--subresource=status", "--type=merge", "-p",
		fmt.Sprintf(`{"status":{"addresses":[{"type":"InternalIP","address":"127.0.0.1"}],"daemonEndpoints":{"kubeletEndpoint":{"Port":%s}}}}`, port))
}

const standInLogLine = "a line the stand-in container wrote\n"

// sharedDir is a directory that every container can read, whatever user it runs as.
func sharedDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o755))
	return dir
}

func writeFiles(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	for name, data := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0o644))
	}
}
