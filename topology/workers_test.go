package topology_test

// The autoscaler's labeller readies each worker it orders before the worker takes a pod, and its retirer empties and deletes each worker on an old image or of no group, one at a time once its jobs finish, and removes a group's worker not Ready past the bound while another worker of its group is Ready.

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// workerKubectl answers the first node watch with FAKE_WATCHED, one "<node>|<provider ID>|<taint keys>" line per event,
// and ends later watches, each node or pod watch only after FAKE_WATCH_SECONDS; answers the first node read with FAKE_NODES and each later one with FAKE_NODES_LATER, when
// set, less each node deleted, the first FAKE_BUSY_READS pod reads on a node, one unless set, with FAKE_BUSY, and a node's taint read with STARTUP_TAINT
// until a lift, refusing a second lift as kubectl does; and fails a taint read, a patch, a label, an anchor's release,
// the deletion of released anchors or a drain with FAKE_READ_EXIT, FAKE_PATCH_EXIT, FAKE_LABEL_EXIT, FAKE_RELEASE_EXIT,
// FAKE_SETTLE_EXIT or FAKE_DRAIN_EXIT.
const workerKubectl = `
touch "$HOME/gone-nodes"
case "$*" in
  "get nodes --watch --output jsonpath="*)
    if [ ! -e "$HOME/watched" ]; then : > "$HOME/watched"; printf '%s' "$FAKE_WATCHED"; exit 0; fi
    exit 1 ;;
  "get nodes --watch-only --output name") sleep "${FAKE_WATCH_SECONDS:-0}"; exit 1 ;;
  "get nodes --output json")
    listed=$FAKE_NODES
    if [ -e "$HOME/nodes-read" ] && [ -n "${FAKE_NODES_LATER-}" ]; then listed=$FAKE_NODES_LATER; fi
    : > "$HOME/nodes-read"
    printf '%s' "$listed" | jq -c --rawfile gone "$HOME/gone-nodes" \
      '.items |= map(select(.metadata.name as $n | ($gone | split("\n") | index($n)) == null))' ;;
  "label pods --namespace "*) exit "${FAKE_RELEASE_EXIT:-0}" ;;
  "delete pods --namespace "*) exit "${FAKE_SETTLE_EXIT:-0}" ;;
  "uncordon "*) ;;
  "get pods --all-namespaces --field-selector spec.nodeName="*" --output json")
    reads=$(cat "$HOME/busy-reads" 2>/dev/null || echo 0); echo $((reads + 1)) > "$HOME/busy-reads"
    if [ "$reads" -ge "${FAKE_BUSY_READS:-1}" ] || [ -z "${FAKE_BUSY-}" ]; then echo '{"items":[]}'; else printf '%s' "$FAKE_BUSY"; fi ;;
  "get pods --all-namespaces --field-selector spec.nodeName="*" --watch-only --output name") sleep "${FAKE_WATCH_SECONDS:-0}"; echo pod/runners/runner-small-1 ;;
  "patch node "*) exit "${FAKE_PATCH_EXIT:-0}" ;;
  "label node "*) exit "${FAKE_LABEL_EXIT:-0}" ;;
  "get node "*" --ignore-not-found --output jsonpath="*) [ "${FAKE_READ_EXIT:-0}" = 0 ] || exit "$FAKE_READ_EXIT"; [ -e "$HOME/lifted-$3" ] || printf '%s' "$STARTUP_TAINT" ;;
  "taint node "*) [ ! -e "$HOME/lifted-$3" ] || { echo "error: taint \"${4%-}\" not found" >&2; exit 1; }; : > "$HOME/lifted-$3" ;;
  "cordon "*) ;;
  "drain "*) exit "${FAKE_DRAIN_EXIT:-0}" ;;
  "delete node "*" --ignore-not-found") printf '%s\n' "$3" >> "$HOME/gone-nodes" ;;
  *) exit 1 ;;
esac
`

// workerCurl records the headers curl's config named, fails every call with FAKE_CURL_EXIT, answers a deletion with the
// status FAKE_DELETE_STATUS and any other call with FAKE_SERVERS, or after the first with FAKE_SERVERS_LATER when set,
// less each server deleted.
const workerCurl = `
for arg in "$@"; do
  case "$arg" in /dev/fd/*|/proc/*) cat "$arg" >> "$HOME/curl-config" ;; esac
done
[ "${FAKE_CURL_EXIT:-0}" = 0 ] || exit "$FAKE_CURL_EXIT"
touch "$HOME/gone-servers"
case " $* " in
  *" --request DELETE "*)
    url=${*: -1}
    printf '%s\n' "${url##*/}" >> "$HOME/gone-servers"
    printf '%s' "${FAKE_DELETE_STATUS:-200}" ;;
  *)
    listed=$FAKE_SERVERS
    if [ -e "$HOME/servers-read" ] && [ -n "${FAKE_SERVERS_LATER-}" ]; then listed=$FAKE_SERVERS_LATER; fi
    : > "$HOME/servers-read"
    printf '%s' "$listed" | jq -c --rawfile gone "$HOME/gone-servers" \
      '.servers |= map(select((.id | tostring) as $i | ($gone | split("\n") | index($i)) == null))' ;;
esac
`

// workerDate prints FAKE_NOW, or FAKE_NOW_LATER after the first call when set, and runs the system's date without FAKE_NOW.
const workerDate = `
[ -n "${FAKE_NOW-}" ] || exec /usr/bin/date "$@"
now=$FAKE_NOW
if [ -e "$HOME/now-read" ] && [ -n "${FAKE_NOW_LATER-}" ]; then now=$FAKE_NOW_LATER; fi
: > "$HOME/now-read"
printf '%s\n' "$now"
`

const (
	hetznerToken = "hetzner-connection-token-0123456789abcdef"
	currentImage = 4242
	steadyGroup  = "shop-sub-0123-steady-cpx32-fsn1"
	steadyNode   = steadyGroup + "-5f2a"
	groupmate    = steadyGroup + "-6e3b"
	coverNode    = "shop-sub-0123-steady-cpx32-nbg1-1a2b"
	burstNode    = "shop-sub-0123-burst-cpx32-fsn1-77c1"
	droppedNode  = "shop-sub-0123-burst-cpx22-fsn1-9b0e"
	watchCall    = `kubectl get nodes --watch --output jsonpath={.metadata.name}{"|"}{.spec.providerID}{"|"}{.spec.taints[*].key}{"\n"}`
	lookup       = "GET https://api.hetzner.cloud/v1/servers?name=" + steadyNode
	serverList   = "GET https://api.hetzner.cloud/v1/servers?label_selector=mitstack.dev%2Frole%3Dcloud-worker&per_page=50"
	nodesRead    = "kubectl get nodes --output json"
	created      = "2026-12-05T16:34:53+00:00"
	readTaints   = "kubectl get node %s --ignore-not-found --output jsonpath={.spec.taints[*].key}"
	runnerPod    = `{"items":[{"metadata":{"namespace":"runners","name":"runner-small-1","ownerReferences":[{"kind":"EphemeralRunner","controller":true}]},"status":{"phase":"Running"}}]}`
	setID        = `kubectl patch node ` + steadyNode + ` --type=merge --field-manager=` + components.TopologyFieldManager +
		` --patch {"metadata":{"annotations":{"mitstack.dev/server-created":"` + created + `"}},"spec":{"providerID":"hcloud://7001"}}`
)

// runWorkerScript runs script as the named container of the autoscaler's Deployment runs it, with the container's
// environment and the token its Secret holds, against the fakes.
func runWorkerScript(t *testing.T, name, script string, workerImage int64, env ...string) (*testutil.Tools, string, error) {
	t.Helper()
	in := components.AutoscalerInputs{
		Pool:       components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cpx32"}, Locations: []string{"fsn1", "nbg1"}, IdleMinutes: 15},
		NamePrefix: "shop-sub-0123", SnapshotLabels: "mitstack.dev/role=worker-image", Network: "4711", Firewall: "4712",
		ServerLabels: map[string]string{"mitstack.dev/role": "cloud-worker"}, Region: "eu-central", WorkerImage: workerImage,
	}
	return runPoolScript(t, in, name, script, map[string]string{"kubectl": workerKubectl, "curl": workerCurl, "date": workerDate}, env...)
}

// runPoolScript is runWorkerScript for the pool in, against fakes.
func runPoolScript(t *testing.T, in components.AutoscalerInputs, name, script string, fakes map[string]string, env ...string) (*testutil.Tools, string, error) {
	t.Helper()
	_, manifests, err := components.Default().Autoscaler(&in, testutil.ToolsImage)
	require.NoError(t, err)
	var c any
	for _, m := range manifests {
		for _, doc := range testutil.Kind(testutil.Documents(t, m.Bytes), "Deployment") {
			for _, each := range testutil.Field(t, doc, "spec", "template", "spec", "containers").([]any) {
				if testutil.Field(t, each, "name") == name {
					c = each
				}
			}
		}
	}
	require.NotNil(t, c, "no %s in the autoscaler's Deployment", name)
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/" + script}, testutil.Field(t, c, "command"), "the Deployment runs the script the tools image carries")
	body, err := os.ReadFile(filepath.Join("scripts", script))
	require.NoError(t, err)
	vars := []string{}
	for k, v := range testutil.ContainerEnv(t, c) {
		vars = append(vars, k+"="+v)
	}
	run := testutil.NewTools(t, fakes)
	run.AddImageJq(t)
	out, err := testutil.RunBash(t, string(body), run.Env(append(append(vars, "HCLOUD_TOKEN="+hetznerToken), env...)...))
	assert.NotContains(t, out, hetznerToken)
	if config, readErr := os.ReadFile(filepath.Join(run.Dir, "curl-config")); readErr == nil {
		assert.Contains(t, string(config), "Authorization: Bearer "+hetznerToken, "curl reads the token from a config")
	}
	return run, out, err
}

// steps are a run's calls but the retirer's watches, which run beside its other calls, and its reads of the clock: each
// kubectl call as it ran and each curl call as its method and URL.
func steps(t *testing.T, fakes *testutil.Tools) (ran []string) {
	t.Helper()
	for _, call := range fakes.Calls(t) {
		fields := strings.Fields(call)
		switch {
		case strings.Contains(call, "--watch-only"), fields[0] == "date":
		case fields[0] == "curl":
			assert.NotContains(t, call, hetznerToken, "the token never sits on curl's command line")
			ran = append(ran, map[bool]string{true: "DELETE ", false: "GET "}[strings.Contains(call, "--request DELETE")]+fields[len(fields)-1])
		default:
			ran = append(ran, call)
		}
	}
	return ran
}

func untaint(node string) string {
	return "kubectl taint node " + node + " " + components.AutoscalerStartupTaint + ":NoSchedule-"
}

// server is one Cloud worker as Hetzner lists it, named node, of group, booted from image and created at created.
func server(id int, node, group string, image int) string {
	return fmt.Sprintf(`{"id":%d,"name":%q,"created":%q,"image":{"id":%d},"labels":{"hcloud/node-group":%q,"mitstack.dev/role":"cloud-worker"}}`, id, node, created, image, group)
}

// burstServer is a server of a burst group as the autoscaler orders it, with the burst label on the server.
func burstServer(id int, node, group string, image int) string {
	return fmt.Sprintf(`{"id":%d,"name":%q,"created":%q,"image":{"id":%d},"labels":{"hcloud/node-group":%q,"mitstack.dev/role":"cloud-worker",%q:%q}}`,
		id, node, created, image, group, components.BurstLabel, components.BurstValue)
}

func servers(next string, list ...string) string {
	return `{"servers":[` + strings.Join(list, ",") + `],"meta":{"pagination":{"next_page":` + next + `}}}`
}

// node is one Node object as the cluster lists it, Ready or not.
func node(name string, ready bool) string {
	return fmt.Sprintf(`{"metadata":{"name":%q},"status":{"conditions":[{"type":"Ready","status":%q}]}}`, name, map[bool]string{true: "True", false: "False"}[ready])
}

// worker is one Ready Node object with the labels and the spec given as JSON.
func worker(name, labels, spec string) string {
	return fmt.Sprintf(`{"metadata":{"name":%q,"labels":%s},"spec":%s,"status":{"conditions":[{"type":"Ready","status":"True"}]}}`, name, labels, spec)
}

func steadyWorker(name string) string {
	return worker(name, `{"`+components.SteadyLabel+`":"cpx32"}`, `{}`)
}

func burstWorker(name string) string {
	return worker(name, `{"`+components.BurstLabel+`":"`+components.BurstValue+`"}`, `{}`)
}

func nodes(list ...string) string { return `{"items":[` + strings.Join(list, ",") + `]}` }

// notReady is a Node object registered at registered whose Ready condition turned status at since, none when status is "".
func notReady(name, status string, registered, since time.Time) string {
	ready := ""
	if status != "" {
		ready = fmt.Sprintf(`{"type":"Ready","status":%q,"lastTransitionTime":%q}`, status, since.UTC().Format(time.RFC3339))
	}
	return fmt.Sprintf(`{"metadata":{"name":%q,"creationTimestamp":%q},"status":{"conditions":[%s]}}`, name, registered.UTC().Format(time.RFC3339), ready)
}

// clockAt is the retirer's clock reading at.
func clockAt(at time.Time) string { return "FAKE_NOW=" + strconv.FormatInt(at.Unix(), 10) }

// joinedSteady labels a joined worker of a steady group of cpx32, and joinedBurst one of a burst group.
func joinedSteady(node, zone string) string {
	return labelling(node, zone, components.BurstLabel+"- "+components.SteadyLabel+"=cpx32")
}

func joinedBurst(node, zone string) string {
	return labelling(node, zone, components.BurstLabel+"="+components.BurstValue+" "+components.SteadyLabel+"-")
}

// release marks the anchor on node released, so its Deployment starts a replacement that only another worker takes.
func release(node string) string {
	key := components.SteadyAnchorLabel
	return "kubectl label pods --namespace " + components.SteadyAnchorNamespace + " --selector " + key + "," + key + "!=released" +
		" --field-selector spec.nodeName=" + node + " --overwrite " + key + "=released"
}

// settle deletes each released anchor on a node but the pick, which no retirement holds any more, or on every node when
// pick is empty.
func settle(pick string) string {
	call := "kubectl delete pods --namespace " + components.SteadyAnchorNamespace + " --selector " + components.SteadyAnchorLabel + "=released --wait=false"
	if pick != "" {
		call += " --field-selector spec.nodeName!=" + pick
	}
	return call
}

func drain(node string) string {
	return "kubectl drain " + node + " --ignore-daemonsets --delete-emptydir-data --force --timeout=" + components.AutoscalerDrainTimeout
}

func busyRead(node string) string {
	return "kubectl get pods --all-namespaces --field-selector spec.nodeName=" + node + " --output json"
}

func TestLabelJoined_GivesEachTaintedWorkerItsServersProviderIDAndCreatedTimeInOnePatchThenLabelsItByItsGroupThenLiftsTheTaint(t *testing.T) {
	watched := steadyNode + "||" + components.AutoscalerStartupTaint + "\n" + steadyNode + "|hcloud://7001|" + components.AutoscalerStartupTaint + "\n" +
		"shop-sub-0123-burst-cpx32-nbg1-77c1|hcloud://4242|node.kubernetes.io/not-ready " + components.AutoscalerStartupTaint + "\n" +
		"shop-sub-0123-node-fsn1||node-role.kubernetes.io/control-plane\n" +
		steadyGroup + "-9b0e||\n"

	fakes, out, err := runWorkerScript(t, "labeller", "label-joined.sh", 0, "FAKE_WATCHED="+watched,
		"FAKE_SERVERS="+servers("null", server(7001, steadyNode, steadyGroup, currentImage)))

	require.Error(t, err, "the labeller ends when its watch ends, so the Deployment starts it again")
	assert.Contains(t, out, "the node watch ended", "an event read before the lift is no reason to start again")
	assert.Equal(t, []string{
		watchCall, fmt.Sprintf(readTaints, steadyNode), lookup, setID, joinedSteady(steadyNode, "fsn1"), untaint(steadyNode), fmt.Sprintf(readTaints, steadyNode),
		fmt.Sprintf(readTaints, "shop-sub-0123-burst-cpx32-nbg1-77c1"), joinedBurst("shop-sub-0123-burst-cpx32-nbg1-77c1", "nbg1"), untaint("shop-sub-0123-burst-cpx32-nbg1-77c1"), watchCall,
	}, steps(t, fakes), "only a node without a provider ID is looked up, by its name, and a node without the startup taint, as the event shows it or as the node now holds it, is left as it is; "+
		"a steady worker carries its type as the steady label and no burst label, a burst worker the burst label and no steady label")
	require.FileExists(t, filepath.Join(fakes.Dir, "curl-config"), "curl reads its header from a config, not its command line")
}

func TestLabelJoined_KeepsTheTaintOnAWorkerItCannotMatchToAServerOfItsGroupGiveItsProviderIDOrLabel(t *testing.T) {
	tainted := steadyNode + "||" + components.AutoscalerStartupTaint + "\n"
	noServer := "no server of the group " + steadyGroup + " is named " + steadyNode
	for name, tc := range map[string]struct {
		watched string
		env     []string
		says    string
		ran     []string
	}{
		"no server is named for it":                               {tainted, []string{`FAKE_SERVERS={"servers":[]}`}, noServer, []string{watchCall, fmt.Sprintf(readTaints, steadyNode), lookup, watchCall}},
		"the server named is another group's":                     {tainted, []string{"FAKE_SERVERS=" + servers("null", server(7001, steadyNode, "shop-sub-0123-steady-cpx32-nbg1", currentImage))}, noServer, []string{watchCall, fmt.Sprintf(readTaints, steadyNode), lookup, watchCall}},
		"two servers of its group carry its name":                 {tainted, []string{"FAKE_SERVERS=" + servers("null", server(7001, steadyNode, steadyGroup, currentImage), server(7002, steadyNode, steadyGroup, currentImage))}, noServer, []string{watchCall, fmt.Sprintf(readTaints, steadyNode), lookup, watchCall}},
		"the server named carries no label":                       {tainted, []string{`FAKE_SERVERS={"servers":[{"id":7001,"name":"` + steadyNode + `","labels":{}}]}`}, noServer, []string{watchCall, fmt.Sprintf(readTaints, steadyNode), lookup, watchCall}},
		"Hetzner cannot be read, so the labeller starts again":    {tainted, []string{"FAKE_CURL_EXIT=22"}, "cannot read the server named " + steadyNode + " from Hetzner", []string{watchCall, fmt.Sprintf(readTaints, steadyNode), lookup}},
		"its taints cannot be read, so the labeller starts again": {tainted, []string{"FAKE_READ_EXIT=1"}, "cannot read the taints of " + steadyNode, []string{watchCall, fmt.Sprintf(readTaints, steadyNode)}},
		"its provider ID is refused":                              {tainted, []string{"FAKE_SERVERS=" + servers("null", server(7001, steadyNode, steadyGroup, currentImage)), "FAKE_PATCH_EXIT=1"}, "cannot set the provider ID of " + steadyNode, []string{watchCall, fmt.Sprintf(readTaints, steadyNode), lookup, setID}},
		"its label is refused, so the next start labels it":       {steadyNode + "|hcloud://7001|" + components.AutoscalerStartupTaint + "\n", []string{"FAKE_LABEL_EXIT=1"}, "cannot label " + steadyNode, []string{watchCall, fmt.Sprintf(readTaints, steadyNode), joinedSteady(steadyNode, "fsn1")}},
		"it is of no group":                                       {"shop-sub-0123-steadyish-fsn1-1||" + components.AutoscalerStartupTaint + "\n", nil, "shop-sub-0123-steadyish-fsn1-1 belongs to none of the autoscaler's groups", []string{watchCall, watchCall}},
	} {
		t.Run(name, func(t *testing.T) {
			fakes, out, err := runWorkerScript(t, "labeller", "label-joined.sh", 0, append(tc.env, "FAKE_WATCHED="+tc.watched)...)

			require.Error(t, err)
			assert.Contains(t, out, tc.says)
			assert.Equal(t, tc.ran, steps(t, fakes), "no pod lands on a worker whose taint stays")
		})
	}
}

func TestRetireWorkers_EmptiesAndDeletesEachWorkerOnAnOldImageOrOutsideTheGroupsOneAtATimeOnceItsJobsFinish(t *testing.T) {
	fakes, out, err := runWorkerScript(t, "retirer", "retire-workers.sh", currentImage,
		"FAKE_SERVERS="+servers("null",
			server(7001, steadyNode, steadyGroup, currentImage),
			server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage-1),
			server(7003, droppedNode, "shop-sub-0123-burst-cpx22-fsn1", currentImage)),
		"FAKE_NODES="+nodes(steadyWorker(steadyNode), burstWorker(burstNode), burstWorker(droppedNode)),
		"FAKE_BUSY="+runnerPod)

	require.Error(t, err, "the retirer ends when its node watch ends, so the Deployment starts it again")
	assert.Contains(t, out, "the node watch ended")
	assert.Equal(t, []string{
		serverList, nodesRead, settle(droppedNode),
		"kubectl cordon " + droppedNode, busyRead(droppedNode), busyRead(droppedNode), drain(droppedNode),
		"DELETE https://api.hetzner.cloud/v1/servers/7003", "kubectl delete node " + droppedNode + " --ignore-not-found",
		serverList, nodesRead, settle(burstNode),
		"kubectl cordon " + burstNode, busyRead(burstNode), drain(burstNode),
		"DELETE https://api.hetzner.cloud/v1/servers/7002", "kubectl delete node " + burstNode + " --ignore-not-found",
		serverList, nodesRead, settle(""),
	}, steps(t, fakes), "a worker of a group the autoscaler no longer keeps and one on an earlier image go one after the other, "+
		"the drain waits until the job on the worker finishes, and each pass deletes the released anchors no retirement holds")
	assert.Contains(t, fakes.Calls(t), "kubectl get pods --all-namespaces --field-selector spec.nodeName="+droppedNode+" --watch-only --output name",
		"the retirer waits on the worker's pods, not on a clock")
	require.FileExists(t, filepath.Join(fakes.Dir, "curl-config"), "curl reads its header from a config, not its command line")
}

func TestRetireWorkers_KeepsEveryWorkerItCannotReadDrainOrDeleteAndRemovesOnlyANodeObjectWhoseServerIsGone(t *testing.T) {
	oldBurst := "FAKE_SERVERS=" + servers("null", server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage-1))
	burstReady := "FAKE_NODES=" + nodes(burstWorker(burstNode))
	emptied := []string{serverList, nodesRead, settle(burstNode), "kubectl cordon " + burstNode, busyRead(burstNode), drain(burstNode), "DELETE https://api.hetzner.cloud/v1/servers/7002"}
	gone, joining := "shop-sub-0123-burst-cpx32-fsn1-0dead", "shop-sub-0123-burst-cpx32-fsn1-0beef"
	for name, tc := range map[string]struct {
		image int64
		env   []string
		says  string
		ran   []string
	}{
		"a not Ready Node object of a group whose server is gone is deleted, a Ready one and one of no group stay": {currentImage, []string{
			"FAKE_SERVERS=" + servers("null", server(7001, steadyNode, steadyGroup, currentImage)),
			"FAKE_NODES=" + nodes(node(steadyNode, true), node(gone, false), node(joining, true), node("shop-sub-0123-node-fsn1", false)),
		}, "the node watch ended", []string{serverList, nodesRead, "kubectl delete node " + gone + " --ignore-not-found", settle("")}},
		"no worker is retired while no worker image stands":    {0, []string{oldBurst, burstReady}, "the node watch ended", []string{serverList, nodesRead, settle("")}},
		"a failed anchor clean-up retires no worker":           {currentImage, []string{oldBurst, burstReady, "FAKE_SETTLE_EXIT=1"}, "cannot delete the released anchors", emptied[:3]},
		"no node is touched when Hetzner cannot be read":       {currentImage, []string{"FAKE_CURL_EXIT=22", burstReady}, "cannot read the cluster's Cloud workers from Hetzner", []string{serverList}},
		"no node is touched past a first page of 50 servers":   {currentImage, []string{"FAKE_SERVERS=" + servers("2", server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", 1)), burstReady}, "more than 50 Cloud workers", []string{serverList}},
		"a worker it could not drain keeps its server":         {currentImage, []string{oldBurst, burstReady, "FAKE_DRAIN_EXIT=1"}, "cannot drain " + burstNode, emptied[:6]},
		"a server Hetzner no longer holds counts as deleted":   {currentImage, []string{oldBurst, burstReady, "FAKE_DELETE_STATUS=404"}, "the node watch ended", append(emptied, "kubectl delete node "+burstNode+" --ignore-not-found", serverList, nodesRead, settle(""))},
		"any other answer to a deletion keeps the Node object": {currentImage, []string{oldBurst, burstReady, "FAKE_DELETE_STATUS=500"}, "Hetzner answered 500 to the deletion of the server 7002", emptied},
	} {
		t.Run(name, func(t *testing.T) {
			fakes, out, err := runWorkerScript(t, "retirer", "retire-workers.sh", tc.image, tc.env...)

			require.Error(t, err)
			assert.Contains(t, out, tc.says)
			assert.Equal(t, tc.ran, steps(t, fakes))
		})
	}
}

func TestRetireWorkers_NeverCordonsOrDeletesAnOldSteadyWorkerWhileFewerOtherSteadyWorkersThanTheMinimumAreReadyAndSchedulable(t *testing.T) {
	oldSteady := server(7001, steadyNode, steadyGroup, currentImage-1)
	cover := server(7004, coverNode, "shop-sub-0123-steady-cpx32-nbg1", currentImage)
	joining, cordoned := "shop-sub-0123-steady-cpx32-hel1-2c3d", "shop-sub-0123-steady-cpx32-hel1-3d4e"
	releasedAnchor := `{"items":[{"metadata":{"namespace":"` + components.SteadyAnchorNamespace + `","name":"steady-anchor-1","labels":{"` +
		components.SteadyAnchorLabel + `":"released"}},"status":{"phase":"Running"}}]}`
	anchorElsewhere := `{"items":[{"metadata":{"namespace":"runners","name":"runner-small-1","labels":{"` + components.SteadyAnchorLabel +
		`":"held"},"ownerReferences":[{"kind":"EphemeralRunner","controller":true}]},"status":{"phase":"Running"}}]}`
	retired := []string{
		serverList, nodesRead, settle(steadyNode), release(steadyNode), "kubectl cordon " + steadyNode, busyRead(steadyNode), serverList, nodesRead, drain(steadyNode),
		"DELETE https://api.hetzner.cloud/v1/servers/7001", "kubectl delete node " + steadyNode + " --ignore-not-found", serverList, nodesRead, settle(""),
	}
	recounted := []string{serverList, nodesRead, settle(steadyNode), release(steadyNode), "kubectl cordon " + steadyNode, busyRead(steadyNode), serverList, nodesRead,
		"kubectl uncordon " + steadyNode}
	cordonedLater := "FAKE_NODES_LATER=" + nodes(worker(steadyNode, `{}`, `{"unschedulable":true}`), steadyWorker(coverNode))
	coveredBy := func(env ...string) []string {
		return append([]string{"FAKE_SERVERS=" + servers("null", oldSteady, cover), "FAKE_NODES=" + nodes(steadyWorker(steadyNode), steadyWorker(coverNode))}, env...)
	}
	for name, tc := range map[string]struct {
		env  []string
		says string
		ran  []string
	}{
		"a worker no other steady worker covers gives up its anchor and stays, uncordoned after an earlier run cordoned it": {[]string{
			"FAKE_SERVERS=" + servers("null", oldSteady, server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage),
				server(7005, joining, "shop-sub-0123-steady-cpx32-hel1", currentImage), server(7006, cordoned, "shop-sub-0123-steady-cpx32-hel1", currentImage)),
			"FAKE_NODES=" + nodes(worker(steadyNode, `{}`, `{"unschedulable":true}`), burstWorker(burstNode),
				worker(joining, `{}`, `{"taints":[{"key":"`+components.AutoscalerStartupTaint+`","effect":"NoSchedule"}]}`),
				worker(cordoned, `{}`, `{"unschedulable":true}`)),
		}, steadyNode + " stays", []string{serverList, nodesRead, settle(steadyNode), release(steadyNode), "kubectl uncordon " + steadyNode}},
		"a worker another Ready and schedulable steady worker covers goes, its released anchor holding back no drain": {coveredBy("FAKE_BUSY=" + releasedAnchor), "the node watch ended", retired},
		"a job pod carrying the anchor label outside the anchors' namespace holds back the drain": {coveredBy("FAKE_BUSY=" + anchorElsewhere), "the node watch ended",
			slices.Insert(slices.Clone(retired), 6, busyRead(steadyNode))},
		"a worker whose cover went while its jobs finished is uncordoned and stays": {coveredBy(
			"FAKE_NODES_LATER=" + nodes(worker(steadyNode, `{}`, `{"unschedulable":true}`), node(coverNode, false))), steadyNode + " stays", recounted},
		"a worker whose cover's server Hetzner deleted while its jobs finished is uncordoned and stays": {coveredBy(
			"FAKE_SERVERS_LATER="+servers("null", oldSteady), cordonedLater), steadyNode + " stays", recounted},
		"a burst server whose node carries no burst label yet goes without giving up an anchor or waiting for cover": {[]string{
			"FAKE_SERVERS=" + servers("null", burstServer(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage-1)),
			"FAKE_NODES=" + nodes(worker(burstNode, `{}`, `{}`)),
		}, "the node watch ended", []string{serverList, nodesRead, settle(burstNode), "kubectl cordon " + burstNode, busyRead(burstNode), drain(burstNode),
			"DELETE https://api.hetzner.cloud/v1/servers/7002", "kubectl delete node " + burstNode + " --ignore-not-found", serverList, nodesRead, settle("")}},
		"a worker whose anchor cannot be released keeps its server": {coveredBy("FAKE_RELEASE_EXIT=1"), "cannot release the anchor on " + steadyNode,
			[]string{serverList, nodesRead, settle(steadyNode), release(steadyNode)}},
	} {
		t.Run(name, func(t *testing.T) {
			fakes, out, err := runWorkerScript(t, "retirer", "retire-workers.sh", currentImage, tc.env...)

			require.Error(t, err, "the retirer ends when its node watch ends, or on a call it cannot make")
			assert.Contains(t, out, tc.says)
			assert.Equal(t, tc.ran, steps(t, fakes), "a burst worker, a joining one still tainted and a cordoned one cover no steady worker")
		})
	}
}

func TestRetireWorkers_RemovesAGroupsWorkerNotReadyLongerThanTheBoundServerFirstWhileAnotherOfItsGroupIsReadyAndKeepsEveryOtherNode(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	past, within, dayAgo := now.Add(-components.WorkerReadyWithin-time.Minute), now.Add(-components.WorkerReadyWithin+time.Minute), now.Add(-24*time.Hour)
	listed := "FAKE_SERVERS=" + servers("null", server(7001, steadyNode, steadyGroup, currentImage), server(7004, coverNode, "shop-sub-0123-steady-cpx32-nbg1", currentImage),
		server(7005, groupmate, steadyGroup, currentImage))
	removed := []string{serverList, nodesRead, "DELETE https://api.hetzner.cloud/v1/servers/7001", "kubectl delete node " + steadyNode + " --ignore-not-found",
		serverList, nodesRead, settle("")}
	kept := []string{serverList, nodesRead, settle("")}
	for name, tc := range map[string]struct {
		nodes []string
		ran   []string
	}{
		"a worker whose kubelet stopped answering longer ago than the bound loses its server, then its Node object": {[]string{
			notReady(steadyNode, "Unknown", dayAgo, past), steadyWorker(groupmate)}, removed},
		"a worker that registered longer ago than the bound and never reported a Ready condition goes the same way": {[]string{
			notReady(steadyNode, "", past, past), steadyWorker(groupmate)}, removed},
		"a worker that turned not Ready within the bound stays though it registered a day ago": {[]string{
			notReady(steadyNode, "Unknown", dayAgo, within), steadyWorker(groupmate)}, kept},
		"a node of no group stays however long it is not Ready": {[]string{
			notReady("shop-sub-0123-node-fsn1", "Unknown", dayAgo, dayAgo), steadyWorker(steadyNode)}, kept},
	} {
		t.Run(name, func(t *testing.T) {
			fakes, out, err := runWorkerScript(t, "retirer", "retire-workers.sh", currentImage, listed, clockAt(now),
				"FAKE_NODES="+nodes(append(tc.nodes, steadyWorker(coverNode))...))

			require.Error(t, err, "the retirer ends when its node watch ends")
			assert.Contains(t, out, "the node watch ended")
			assert.Equal(t, tc.ran, steps(t, fakes), "a dead worker is neither cordoned nor drained, and a pass that removed one reads the cluster afresh")
		})
	}
}

func TestRetireWorkers_KeepsEveryDeadWorkerOfAGroupWithNoReadyWorkerAndSaysWhyOnceForThatGroup(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	past := now.Add(-components.WorkerReadyWithin - time.Minute)

	fakes, out, err := runWorkerScript(t, "retirer", "retire-workers.sh", currentImage, clockAt(now),
		"FAKE_SERVERS="+servers("null", server(7001, steadyNode, steadyGroup, currentImage), server(7005, groupmate, steadyGroup, currentImage),
			server(7004, coverNode, "shop-sub-0123-steady-cpx32-nbg1", currentImage)),
		"FAKE_NODES="+nodes(notReady(steadyNode, "Unknown", past, past), notReady(groupmate, "Unknown", past, past), steadyWorker(coverNode)))

	require.Error(t, err, "the retirer ends when its node watch ends")
	assert.Contains(t, out, "the node watch ended")
	assert.Equal(t, []string{serverList, nodesRead, settle("")}, steps(t, fakes),
		"a network split that cuts off a whole group looks like every worker of it dying, so no server or Node object of that group goes, "+
			"though a worker of another group is Ready")
	why := slices.DeleteFunc(strings.Split(out, "\n"), func(line string) bool { return !strings.Contains(line, "no worker of "+steadyGroup+" is Ready") })
	require.Len(t, why, 1, "one line for the group, whatever its count of dead workers, in %q", out)
	assert.Contains(t, why[0], steadyNode, "the line names each worker kept")
	assert.Contains(t, why[0], groupmate, "the line names each worker kept")
}

func TestRetireWorkers_RemovesAWorkerTheMomentItHasBeenNotReadyForTheBoundWithNoNodeEventToWakeIt(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	fakes, out, err := runWorkerScript(t, "retirer", "retire-workers.sh", currentImage, clockAt(now),
		"FAKE_NOW_LATER="+strconv.FormatInt(now.Add(time.Second).Unix(), 10), "FAKE_WATCH_SECONDS=5",
		"FAKE_SERVERS="+servers("null", server(7001, steadyNode, steadyGroup, currentImage)),
		"FAKE_NODES="+nodes(notReady(steadyNode, "Unknown", now.Add(-24*time.Hour), now.Add(-components.WorkerReadyWithin+time.Second)), steadyWorker(groupmate)))

	require.Error(t, err, "the retirer ends when its node watch ends")
	assert.Contains(t, out, "the node watch ended")
	assert.Equal(t, []string{serverList, nodesRead, settle(""), serverList, nodesRead, "DELETE https://api.hetzner.cloud/v1/servers/7001",
		"kubectl delete node " + steadyNode + " --ignore-not-found", serverList, nodesRead, settle("")}, steps(t, fakes),
		"the retirer wakes a second later, when the worker reaches the bound, though its node watch shows no event for five seconds")
}

func TestRetireWorkers_StopsWaitingOnARetiringWorkersJobWhenAnotherWorkerReachesTheBoundAndRemovesThatOneFirst(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	fakes, _, err := runWorkerScript(t, "retirer", "retire-workers.sh", currentImage, clockAt(now), "FAKE_BUSY="+runnerPod, "FAKE_BUSY_READS=2",
		"FAKE_NOW_LATER="+strconv.FormatInt(now.Add(time.Second).Unix(), 10), "FAKE_WATCH_SECONDS=5",
		"FAKE_SERVERS="+servers("null", server(7001, steadyNode, steadyGroup, currentImage), server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage-1)),
		"FAKE_NODES="+nodes(notReady(steadyNode, "Unknown", now.Add(-24*time.Hour), now.Add(-components.WorkerReadyWithin+time.Second)), burstWorker(burstNode),
			steadyWorker(groupmate)))

	require.Error(t, err, "the retirer ends when its node watch ends")
	assert.Equal(t, []string{serverList, nodesRead, settle(burstNode), "kubectl cordon " + burstNode, busyRead(burstNode), busyRead(burstNode),
		serverList, nodesRead, "DELETE https://api.hetzner.cloud/v1/servers/7001", "kubectl delete node " + steadyNode + " --ignore-not-found",
		serverList, nodesRead, settle(burstNode), "kubectl cordon " + burstNode, busyRead(burstNode), drain(burstNode),
		"DELETE https://api.hetzner.cloud/v1/servers/7002", "kubectl delete node " + burstNode + " --ignore-not-found", serverList, nodesRead, settle(""),
	}, steps(t, fakes), "the retirer stops waiting on the job a second later, though no pod event comes for five seconds, and goes back to the retirement after")
}
