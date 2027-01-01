package topology_test

// Once every node it names has joined, the labeller labels each with its zone, the region and whether it is a burst
// node under one field manager, lifts the startup taint from each zoned node through the API, and moves each pod whose
// placement refuses a burst node off it.

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/mitstack-eu/talos-cluster-kit/topology"
)

// fakeKubectl lists the nodes in the file FAKE_NODES names, or else each node FAKE_JOINED names with the startup taint
// alone, failing the list with FAKE_GET_EXIT and a label with FAKE_LABEL_EXIT; it lists the pods in the file FAKE_PODS
// names, and refuses the eviction of FAKE_REFUSED with FAKE_EVICT_ERR once it checks the eviction names its pod.
const fakeKubectl = `
case "$1 $2" in
  "get nodes")
    [ "${FAKE_GET_EXIT:-0}" -eq 0 ] || exit "$FAKE_GET_EXIT"
    if [ -n "${FAKE_NODES:-}" ]; then cat "$FAKE_NODES"; exit; fi
    jq -n --arg joined "${FAKE_JOINED:-}" --arg key "${STARTUP_TAINT:-}" \
      '{items: [$joined | splits(" ") | select(. != "") | {metadata: {name: .}, spec: {taints: [{key: $key, effect: "NoSchedule"}]}}]}' ;;
  "label node") exit "${FAKE_LABEL_EXIT:-0}" ;;
  "get pods") cat "${FAKE_PODS:?}" ;;
  "create --raw")
    jq -e --arg path "$3" '.apiVersion == "policy/v1" and .kind == "Eviction"
      and "/api/v1/namespaces/\(.metadata.namespace)/pods/\(.metadata.name)/eviction" == $path' >/dev/null || exit 3
    case "$3" in *"/pods/${FAKE_REFUSED:-}/eviction") echo "$FAKE_EVICT_ERR" >&2; exit 1 ;; esac ;;
  *) exit 1 ;;
esac
`

// fakeCurl answers a patch of a node with the Node, or for FAKE_LIFT_REFUSED with FAKE_LIFT_ANSWER when set and as the
// API refuses one otherwise, and a dry-run eviction with FAKE_ANSWER, or for FAKE_REFUSED as the API does one a
// disruption budget refuses.
const fakeCurl = `
url=${*: -1}
case $url in
  "https://10.96.0.1:443/api/v1/nodes/"*)
    if [ "${url##*/}" = "${FAKE_LIFT_REFUSED:-}" ] && [ -n "${FAKE_LIFT_ANSWER+set}" ]; then
      printf '%s' "$FAKE_LIFT_ANSWER"
    elif [ "${url##*/}" = "${FAKE_LIFT_REFUSED:-}" ]; then
      echo '{"kind":"Status","status":"Failure","message":"nodes \"'"${url##*/}"'\" is forbidden","code":403}'
    else
      echo '{"kind":"Node"}'
    fi ;;
  *)
    [ -z "${FAKE_ANSWER:-}" ] || { printf '%s' "$FAKE_ANSWER"; exit; }
    case $url in "https://10.96.0.1:443/api/v1/namespaces/argocd/pods/${FAKE_REFUSED:-}/eviction?dryRun=All") cat testdata/eviction-429.json ;; esac ;;
esac
`

const budgetRefusal = "Error from server (TooManyRequests): Cannot evict pod as it would violate the pod's disruption budget."

var shop = topology.Inputs{
	Region:     "eu-central",
	Nodes:      []topology.Node{{Name: "shop-sub-0123-node-fsn1", Zone: "fsn1"}, {Name: "shop-sub-0123-node-nbg1", Zone: "nbg1"}},
	ToolsImage: testutil.ToolsImage, Subscription: "sub-0123", Resource: "example.cluster",
}

// onBurst lists the pods on a burst node: two the kit keeps off burst nodes, one leaving, one finished, a runner's
// and one pinned to the node by name.
var onBurst = filepath.Join("testdata", "burst-node-pods.json")

var withBurst = topology.Inputs{
	Region:     "eu-central",
	Nodes:      []topology.Node{{Name: "shop-sub-0123-node-fsn1", Zone: "fsn1"}, {Name: "shop-sub-0123-node-nbg1", Zone: "nbg1", Burst: true}},
	ToolsImage: testutil.ToolsImage, Subscription: "sub-0123", Resource: "example.cluster",
}

func render(t *testing.T, in topology.Inputs) []map[string]any {
	t.Helper()
	rendered, err := topology.Manifests(in)
	require.NoError(t, err)
	return testutil.Documents(t, rendered)
}

func container(t *testing.T, docs []map[string]any) any {
	t.Helper()
	cronJobs := testutil.Kind(docs, "CronJob")
	require.Len(t, cronJobs, 1)
	return testutil.Field(t, cronJobs[0], "spec", "jobTemplate", "spec", "template", "spec", "containers", "0")
}

func runLabeller(t *testing.T, in topology.Inputs, env ...string) (*testutil.Tools, string, error) {
	t.Helper()
	c := container(t, render(t, in))
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/label-nodes.sh"}, testutil.Field(t, c, "command"),
		"the CronJob runs the labeller the tools image carries")
	script, err := os.ReadFile(filepath.Join("scripts", "label-nodes.sh"))
	require.NoError(t, err)
	fakes := testutil.NewTools(t, map[string]string{"kubectl": fakeKubectl, "curl": fakeCurl})
	fakes.AddImageJq(t)
	vars := []string{}
	for name, value := range testutil.ContainerEnv(t, c) {
		vars = append(vars, name+"="+value)
	}
	account := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(account, "token"), []byte("token-of-the-labeller"), 0o600))
	vars = append(vars, "SERVICE_ACCOUNT_DIR="+account, "KUBERNETES_SERVICE_HOST=10.96.0.1", "KUBERNETES_SERVICE_PORT=443")
	out, err := testutil.RunBash(t, string(script), fakes.Env(append(vars, env...)...))
	return fakes, out, err
}

// labelCall labels a steady node, taking off the burst label it may carry.
func labelCall(node, zone string) string { return labelling(node, zone, "mitstack.dev/burst-") }

func burstCall(node, zone string) string { return labelling(node, zone, "mitstack.dev/burst=true") }

func labelling(node, zone, burst string) string {
	return "kubectl label node " + node + " --overwrite --field-manager=" + topology.FieldManager + " " +
		topology.ZoneLabel + "=" + zone + " " + topology.RegionLabel + "=eu-central " + burst
}

func eviction(namespace, name string) string {
	return "kubectl create --raw /api/v1/namespaces/" + namespace + "/pods/" + name + "/eviction -f -"
}

const listCall = "kubectl get nodes --show-managed-fields -o json"

// bothJoined has every node the inputs name join with the startup taint, so a run holds no node for one still missing.
const bothJoined = "FAKE_JOINED=shop-sub-0123-node-fsn1 shop-sub-0123-node-nbg1"

// liftCall removes the startup taint at index of node's taints, only while that taint is still there.
func liftCall(node, index string) string {
	return "PATCH /api/v1/nodes/" + node + ` [{"op":"test","path":"/spec/taints/` + index + `/key","value":"` +
		components.AutoscalerStartupTaint + `"},{"op":"remove","path":"/spec/taints/` + index + `"}]`
}

// apiCalls is the tools' calls, with each call that patches a node read as liftCall writes it, once it checks the call
// sends a JSON patch with the labeller's own token.
func apiCalls(t *testing.T, tools *testutil.Tools) []string {
	t.Helper()
	calls := tools.Calls(t)
	for i, call := range calls {
		_, patch, found := strings.Cut(call, " -X PATCH --data ")
		if !strings.HasPrefix(call, "curl ") || !found {
			continue
		}
		assert.Contains(t, call, "-H Authorization: Bearer token-of-the-labeller -H Content-Type: application/json-patch+json", "the lift's credential and patch type")
		body, url, _ := strings.Cut(patch, " https://10.96.0.1:443")
		calls[i] = "PATCH " + url + " " + body
	}
	return calls
}

// lastLine is the line whose last 256 bytes the node report keeps of a failed run.
func lastLine(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return lines[len(lines)-1]
}

func TestManifests_LabelsEachJoinedNodeWithItsZoneAndTheRegionUnderTheLabellersFieldManager(t *testing.T) {
	tools, out, err := runLabeller(t, shop, "FAKE_JOINED=shop-sub-0123-node-fsn1 shop-sub-0123-node-nbg1")

	require.NoError(t, err, out)
	assert.Equal(t, "mitstack-node-topology", topology.FieldManager, "the manager each Node's managedFields names")
	assert.Equal(t, []string{
		listCall,
		labelCall("shop-sub-0123-node-fsn1", "fsn1"),
		labelCall("shop-sub-0123-node-nbg1", "nbg1"),
		liftCall("shop-sub-0123-node-fsn1", "0"),
		liftCall("shop-sub-0123-node-nbg1", "0"),
	}, apiCalls(t, tools))
}

func TestManifests_LiftsTheStartupTaintFromEachZonedNodeOnceEveryNodeItNamesHasJoined(t *testing.T) {
	tools, out, err := runLabeller(t, shop, "FAKE_NODES="+filepath.Join("testdata", "joined-nodes.json"))

	require.NoError(t, err, "a node still waiting for its zone holds no other node: %s", out)
	assert.Equal(t, []string{
		listCall,
		labelCall("shop-sub-0123-node-fsn1", "fsn1"),
		labelCall("shop-sub-0123-node-nbg1", "nbg1"),
		liftCall("shop-sub-0123-node-fsn1", "1"),
		liftCall("shop-sub-0123-node-nbg1", "0"),
		liftCall("wk-hel1", "0"),
	}, apiCalls(t, tools), "each node it names takes the zone it gives it, a node it does not name keeps its own, and a node "+
		"the autoscaler's labeller gave its zone is left to that labeller to lift")
	assert.Contains(t, out, "shop-sub-0123-pool-cpx32-nbg1-77c1 carries the taint "+components.AutoscalerStartupTaint+" and no zone",
		"a node whose zone is unknown keeps the taint, and the run says so")
	assert.NotContains(t, out, "shop-sub-0123-pool-cpx32-fsn1-9a0b", "a node the autoscaler's labeller is lifting is not reported")
}

func TestManifests_LabelsAndLiftsNothingWhileANodeItNamesHasNotJoinedAndEndsOnALineTheReportKeepsNamingIt(t *testing.T) {
	tools, out, err := runLabeller(t, shop, "FAKE_NODES="+filepath.Join("testdata", "unjoined-nodes.json"))

	require.Error(t, err, "a run that holds every node fails, so the node report carries why: %s", out)
	assert.Equal(t, []string{listCall}, tools.Calls(t),
		"no zone is given before every zone can be, and no node, not even one carrying its own zone, takes a pod before then")
	assert.Contains(t, lastLine(out), "shop-sub-0123-node-nbg1", "the run's last line names the node it waits for")
	assert.Contains(t, lastLine(out), components.AutoscalerStartupTaint, "the run's last line names the taint every node keeps")
	assert.True(t, topology.AwaitsJoin(lastLine(out)), "the line a pool's health reads as a wait for a join")
	assert.Less(t, len(lastLine(out)), 256, "the line whose last 256 bytes the node report keeps of a failed run")
}

func TestManifests_FailsWhenALiftIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name, answer, says string
	}{
		{"a refusal the API explains", "", `403 nodes "shop-sub-0123-node-fsn1" is forbidden`},
		{"an empty answer", "FAKE_LIFT_ANSWER=", "an empty answer"},
		{"an answer that is no JSON", "FAKE_LIFT_ANSWER=<html>bad gateway</html>", "an answer that is no JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := []string{bothJoined, "FAKE_LIFT_REFUSED=shop-sub-0123-node-fsn1"}
			if tc.answer != "" {
				env = append(env, tc.answer)
			}
			tools, out, err := runLabeller(t, shop, env...)

			require.Error(t, err, out)
			assert.Contains(t, lastLine(out), "shop-sub-0123-node-fsn1", "the run's last line names the node")
			assert.True(t, strings.HasSuffix(lastLine(out), ": "+tc.says), "and ends on what the API answered: %q", lastLine(out))
			assert.Less(t, len(lastLine(out)), 256, "the line whose last 256 bytes the node report keeps of a failed run")
			assert.NotContains(t, apiCalls(t, tools), liftCall("shop-sub-0123-node-nbg1", "0"), "the run stops at the refused lift")
		})
	}
}

func TestManifests_LabelsABurstNodeBurstThenEvictsEachPodOnItWhosePlacementRefusesABurstNode(t *testing.T) {
	tools, out, err := runLabeller(t, withBurst, "FAKE_JOINED=shop-sub-0123-node-fsn1 shop-sub-0123-node-nbg1", "FAKE_PODS="+onBurst)

	require.NoError(t, err, out)
	assert.Equal(t, []string{
		listCall,
		labelCall("shop-sub-0123-node-fsn1", "fsn1"),
		burstCall("shop-sub-0123-node-nbg1", "nbg1"),
		liftCall("shop-sub-0123-node-fsn1", "0"),
		liftCall("shop-sub-0123-node-nbg1", "0"),
		"kubectl get pods -A --field-selector spec.nodeName=shop-sub-0123-node-nbg1 -o json",
		eviction("argocd", "argocd-server-0"),
		eviction("logs", "loki-0"),
	}, apiCalls(t, tools), "no pod already leaving, finished, or free to run on a burst node is evicted")
}

func TestManifests_ARunOverABurstNodeHoldingNoPodThatRefusesItLabelsItEvictsNothingAndSucceeds(t *testing.T) {
	tools, out, err := runLabeller(t, withBurst, bothJoined, "FAKE_PODS="+filepath.Join("testdata", "burst-node-free-pods.json"))

	require.NoError(t, err, out)
	assert.Contains(t, tools.Calls(t), burstCall("shop-sub-0123-node-nbg1", "nbg1"))
	assert.NotContains(t, strings.Join(tools.Calls(t), "\n"), "create --raw", "a pod free to run on a burst node is left on it")
}

func TestManifests_ARefusedEvictionFailsTheRun(t *testing.T) {
	cases := []struct {
		name, refusal, answer, says string
		rest                        bool
	}{
		{"a pod its disruption budget holds is named with the budget's refusal, the rest are evicted and the run fails", budgetRefusal, "", "", true},
		{"a dry-run eviction the API refuses fails the run on the API's answer before the next eviction", budgetRefusal,
			`{"kind":"Status","status":"Failure","message":"pods/eviction is forbidden","code":403}`, "answered 403: pods/eviction is forbidden", false},
		{"any other refusal fails the run before the next eviction", "Error from server (Forbidden): pods is forbidden", "", "", false},
		{"a NotFound that names no pod fails the run before the next eviction",
			"Error from server (NotFound): the server could not find the requested resource", "", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tools, out, err := runLabeller(t, withBurst, bothJoined, "FAKE_PODS="+onBurst,
				"FAKE_REFUSED=argocd-server-0", "FAKE_EVICT_ERR="+tc.refusal, "FAKE_ANSWER="+tc.answer)

			require.Error(t, err, out)
			assert.Contains(t, out, "argocd/argocd-server-0")
			assert.Contains(t, out, tc.refusal)
			assert.Contains(t, out, tc.says)
			assert.Equal(t, tc.rest, slices.Contains(tools.Calls(t), eviction("logs", "loki-0")), "whether the next pod is evicted")
		})
	}
}

func TestManifests_ARunABudgetHoldsAPodInEndsOnALineTheReportKeepsNamingThePodItsBurstNodeAndTheBudget(t *testing.T) {
	tools, out, err := runLabeller(t, withBurst, bothJoined, "FAKE_PODS="+onBurst,
		"FAKE_REFUSED=argocd-server-0", "FAKE_EVICT_ERR="+budgetRefusal)

	require.Error(t, err, out)
	lines := strings.Split(strings.TrimSpace(out), "\n")
	last := lines[len(lines)-1]
	assert.Regexp(t, `argocd/argocd-server-0 .*shop-sub-0123-node-nbg1 .*The disruption budget argocd-server needs`, last, "the run's last line")
	assert.Less(t, len(last), 256, "the line whose last 256 bytes the node report keeps of a failed run")
	assert.Contains(t, strings.Join(tools.Calls(t), "\n"), "Authorization: Bearer token-of-the-labeller", "the dry-run eviction's credential")
}

func TestManifests_ARefusedEvictionLeavesNoLaterNodeUnlabelled(t *testing.T) {
	burstFirst := withBurst
	burstFirst.Nodes = []topology.Node{
		{Name: "shop-sub-0123-node-fsn1", Zone: "fsn1", Burst: true}, {Name: "shop-sub-0123-node-nbg1", Zone: "nbg1"},
	}

	tools, out, err := runLabeller(t, burstFirst, "FAKE_JOINED=shop-sub-0123-node-fsn1 shop-sub-0123-node-nbg1",
		"FAKE_PODS="+onBurst, "FAKE_REFUSED=argocd-server-0", "FAKE_EVICT_ERR=Error from server (Forbidden): pods is forbidden")

	require.Error(t, err, out)
	assert.Contains(t, tools.Calls(t), labelCall("shop-sub-0123-node-nbg1", "nbg1"))
}

func TestManifests_APodGoneBeforeItsEvictionCountsAsMoved(t *testing.T) {
	tools, out, err := runLabeller(t, withBurst, bothJoined, "FAKE_PODS="+onBurst,
		"FAKE_REFUSED=argocd-server-0", `FAKE_EVICT_ERR=Error from server (NotFound): pods "argocd-server-0" not found`)

	require.NoError(t, err, out)
	assert.Contains(t, tools.Calls(t), eviction("logs", "loki-0"))
}

func TestManifests_FailsWhenTheBurstNodesPodsCannotBeRead(t *testing.T) {
	tools, out, err := runLabeller(t, withBurst, bothJoined)

	require.Error(t, err, out)
	assert.NotContains(t, strings.Join(tools.Calls(t), "\n"), "create --raw")
}

func TestManifests_FailsWithoutLabellingWhenTheNodesCannotBeListed(t *testing.T) {
	tools, out, err := runLabeller(t, shop, "FAKE_JOINED=shop-sub-0123-node-fsn1", "FAKE_GET_EXIT=1")

	require.Error(t, err, "a refused list is never taken for nodes that have not joined")
	assert.Contains(t, lastLine(out), "cannot list the nodes")
	assert.NotContains(t, strings.Join(tools.Calls(t), "\n"), "kubectl label")
}

func TestManifests_FailsWhenALabelIsRefused(t *testing.T) {
	tools, out, err := runLabeller(t, shop, bothJoined, "FAKE_LABEL_EXIT=1")

	require.Error(t, err, out)
	assert.NotContains(t, strings.Join(tools.Calls(t), "\n"), "/api/v1/nodes/", "a node whose zone was refused keeps every node tainted")
}

func TestManifests_MayReadTheNodesItNamesListAndPatchEveryNodeAndListAndEvictPodsAndNoOtherObject(t *testing.T) {
	docs := render(t, shop)

	roles, bindings := testutil.Kind(docs, "ClusterRole"), testutil.Kind(docs, "ClusterRoleBinding")
	require.Len(t, roles, 1)
	assert.Equal(t, []any{map[string]any{
		"apiGroups": []any{""}, "resources": []any{"nodes"},
		"resourceNames": []any{"shop-sub-0123-node-fsn1", "shop-sub-0123-node-nbg1"}, "verbs": []any{"get"},
	}, map[string]any{"apiGroups": []any{""}, "resources": []any{"nodes"}, "verbs": []any{"list", "patch"}},
		map[string]any{"apiGroups": []any{""}, "resources": []any{"pods"}, "verbs": []any{"list"}},
		map[string]any{"apiGroups": []any{""}, "resources": []any{"pods/eviction"}, "verbs": []any{"create"}},
	}, roles[0]["rules"], "no node watch, no status, a get of only the nodes it names, and no pod write but an eviction")
	assert.Empty(t, testutil.Kind(docs, "Role"))
	require.Len(t, bindings, 1)
	assert.Equal(t, testutil.Field(t, roles[0], "metadata", "name"), testutil.Field(t, bindings[0], "roleRef", "name"))
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-node-topology", "namespace": "kube-system"}},
		testutil.Field(t, bindings[0], "subjects"))
	for _, account := range testutil.Kind(docs, "ServiceAccount") {
		assert.Equal(t, "v1", account["apiVersion"], "the labeller holds no Talos identity")
	}
}

func TestManifests_RunsTheToolsImageOnAControlPlaneNodeAsANonRootUserWithAReadOnlyRoot(t *testing.T) {
	docs := render(t, shop)
	cronJob := testutil.Kind(docs, "CronJob")[0]
	pod := testutil.Field(t, cronJob, "spec", "jobTemplate", "spec", "template", "spec")
	c := container(t, docs)

	assert.Equal(t, "kube-system", testutil.Field(t, cronJob, "metadata", "namespace"), "istio-cni leaves the labeller out of the mesh")
	assert.Equal(t, "Replace", testutil.Field(t, cronJob, "spec", "concurrencyPolicy"), "a run stuck on a lost node holds back no later run")
	assert.Equal(t, "talos-cluster-kit", testutil.Field(t, cronJob, "spec", "jobTemplate", "metadata", "labels", "mitstack.dev/rendered-by"))
	assert.Equal(t, testutil.ToolsImage, testutil.Field(t, c, "image"))
	assert.Equal(t, "mitstack-node-topology", testutil.Field(t, pod, "serviceAccountName"))
	assert.Equal(t, map[string]any{"node-role.kubernetes.io/control-plane": ""}, testutil.Field(t, pod, "nodeSelector"))
	assert.Equal(t, true, testutil.Field(t, pod, "securityContext", "runAsNonRoot"))
	assert.Equal(t, true, testutil.Field(t, c, "securityContext", "readOnlyRootFilesystem"))
	assert.Equal(t, false, testutil.Field(t, c, "securityContext", "allowPrivilegeEscalation"))
	assert.Equal(t, map[string]string{
		"TOPOLOGY_NODES":         "shop-sub-0123-node-fsn1=fsn1 shop-sub-0123-node-nbg1=nbg1",
		"TOPOLOGY_REGION":        "eu-central",
		"TOPOLOGY_FIELD_MANAGER": topology.FieldManager,
		"STARTUP_TAINT":          components.AutoscalerStartupTaint,
		"SERVICE_ACCOUNT_DIR":    "/var/run/secrets/kubernetes.io/serviceaccount",
		"HOME":                   "/tmp",
	}, testutil.ContainerEnv(t, c), "no burst node to name")
	assert.Contains(t, testutil.Field(t, pod, "tolerations"),
		map[string]any{"key": components.AutoscalerStartupTaint, "operator": "Exists", "effect": "NoSchedule"},
		"the labeller runs on a control-plane node that still carries the startup taint, since only it lifts the taint")
	assert.Equal(t, "shop-sub-0123-node-nbg1", testutil.ContainerEnv(t, container(t, render(t, withBurst)))["TOPOLOGY_BURST_NODES"])
}

func TestManifests_RefusesInputsItCannotLabelANodeWith(t *testing.T) {
	for name, tc := range map[string]struct {
		in   func(topology.Inputs) topology.Inputs
		want string
	}{
		"no node": {func(in topology.Inputs) topology.Inputs { in.Nodes = nil; return in }, "no node"},
		"a node name that is no DNS label": {func(in topology.Inputs) topology.Inputs {
			in.Nodes = []topology.Node{{Name: "Shop Node", Zone: "fsn1"}}
			return in
		}, "Shop Node"},
		"a zone that is no label value": {func(in topology.Inputs) topology.Inputs {
			in.Nodes = []topology.Node{{Name: "shop-node-fsn1", Zone: "fsn1 dc14"}}
			return in
		}, "fsn1 dc14"},
		"an empty zone": {func(in topology.Inputs) topology.Inputs {
			in.Nodes = []topology.Node{{Name: "shop-node-fsn1"}}
			return in
		}, "shop-node-fsn1"},
		"a region that is no label value": {func(in topology.Inputs) topology.Inputs { in.Region = "eu central"; return in }, "eu central"},
		"a node named twice": {func(in topology.Inputs) topology.Inputs {
			in.Nodes = append(in.Nodes, topology.Node{Name: "shop-sub-0123-node-fsn1", Zone: "hel1"})
			return in
		}, "shop-sub-0123-node-fsn1"},
		"an image not named by digest": {func(in topology.Inputs) topology.Inputs {
			in.ToolsImage = "ghcr.io/mitstack-eu/talos-cluster-kit-tools:v0.33.0"
			return in
		}, "talos-cluster-kit-tools:v0.33.0"},
		"no subscription": {func(in topology.Inputs) topology.Inputs { in.Subscription = ""; return in }, "subscription"},
		"no resource":     {func(in topology.Inputs) topology.Inputs { in.Resource = ""; return in }, "resource"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := topology.Manifests(tc.in(shop))

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestLabels_NameTheZoneAndTheRegion(t *testing.T) {
	assert.Equal(t, map[string]string{"topology.kubernetes.io/zone": "hel1", "topology.kubernetes.io/region": "eu-central"},
		topology.Labels("hel1", "eu-central"))
}
