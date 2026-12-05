package topology_test

// The retirer empties and deletes, one at a time and once its jobs finish, each Cloud worker on an image other than the
// current worker image or outside the autoscaler's groups, and deletes the Node object of a worker whose server is gone.

import (
	"fmt"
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
)

// fakeCluster answers a node read with FAKE_NODES less each node deleted, answers the first pod read on a node with
// FAKE_BUSY and later ones with no pod, answers a pod watch with one event and ends the node watch, and fails a drain
// with FAKE_DRAIN_EXIT.
const fakeCluster = `
touch "$HOME/gone-nodes"
case "$*" in
  "get nodes --output json")
    printf '%s' "$FAKE_NODES" | jq -c --rawfile gone "$HOME/gone-nodes" \
      '.items |= map(select(.metadata.name as $n | ($gone | split("\n") | index($n)) == null))' ;;
  "get nodes --watch-only --output name") exit "${FAKE_WATCH_EXIT:-1}" ;;
  "get pods --all-namespaces --field-selector spec.nodeName="*" --output json")
    if [ -e "$HOME/busy-read" ] || [ -z "${FAKE_BUSY-}" ]; then echo '{"items":[]}'; else : > "$HOME/busy-read"; printf '%s' "$FAKE_BUSY"; fi ;;
  "get pods --all-namespaces --field-selector spec.nodeName="*" --watch-only --output name") echo pod/runners/runner-small-1 ;;
  "cordon "*) ;;
  "drain "*) exit "${FAKE_DRAIN_EXIT:-0}" ;;
  "delete node "*" --ignore-not-found") printf '%s\n' "$3" >> "$HOME/gone-nodes" ;;
  *) exit 1 ;;
esac
`

// fakeCloud answers a server list with FAKE_SERVERS less each server deleted, answers a deletion with the status
// FAKE_DELETE_STATUS, fails every call with FAKE_CURL_EXIT, and records the headers curl's config named.
const fakeCloud = `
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
  *) printf '%s' "$FAKE_SERVERS" | jq -c --rawfile gone "$HOME/gone-servers" \
      '.servers |= map(select((.id | tostring) as $i | ($gone | split("\n") | index($i)) == null))' ;;
esac
`

const (
	currentImage = 4242
	serverList   = "GET https://api.hetzner.cloud/v1/servers?label_selector=mitstack.dev%2Frole%3Dcloud-worker&per_page=50"
	nodesRead    = "kubectl get nodes --output json"
)

func retirerContainer(t *testing.T, image int64) map[string]any {
	t.Helper()
	in := components.AutoscalerInputs{
		Pool:           components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cpx32"}, Locations: []string{"fsn1", "nbg1"}, IdleMinutes: 15},
		NamePrefix:     "shop-sub-0123",
		SnapshotLabels: "mitstack.dev/role=worker-image",
		Network:        "4711",
		Firewall:       "4712",
		ServerLabels:   map[string]string{"mitstack.dev/role": "cloud-worker"},
		Region:         "eu-central",
		WorkerImage:    image,
	}
	_, manifests, err := components.Default().Autoscaler(&in, testutil.ToolsImage)
	require.NoError(t, err)
	for _, m := range manifests {
		for _, doc := range testutil.Kind(testutil.Documents(t, m.Bytes), "Deployment") {
			for _, c := range testutil.Field(t, doc, "spec", "template", "spec", "containers").([]any) {
				if container := c.(map[string]any); container["name"] == "retirer" {
					return container
				}
			}
		}
	}
	require.FailNow(t, "no retirer in the autoscaler's Deployment")
	return nil
}

func runRetirer(t *testing.T, image int64, env ...string) (*testutil.Tools, string, error) {
	t.Helper()
	c := retirerContainer(t, image)
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/retire-workers.sh"}, testutil.Field(t, c, "command"),
		"the Deployment runs the retirer the tools image carries")
	script, err := os.ReadFile(filepath.Join("scripts", "retire-workers.sh"))
	require.NoError(t, err)
	fakes := testutil.NewTools(t, map[string]string{"kubectl": fakeCluster, "curl": fakeCloud})
	fakes.AddImageJq(t)
	vars := []string{}
	for _, e := range c["env"].([]any) {
		entry := e.(map[string]any)
		switch value, ok := entry["value"].(string); {
		case ok:
			vars = append(vars, entry["name"].(string)+"="+value)
		case entry["name"] == "HCLOUD_TOKEN":
			vars = append(vars, "HCLOUD_TOKEN="+labellerToken)
		}
	}
	out, err := testutil.RunBash(t, string(script), fakes.Env(append(vars, env...)...))
	assert.NotContains(t, out, labellerToken)
	return fakes, out, err
}

// steps are the retirer's calls but its watches, whose start runs beside its other calls: each kubectl call as it ran
// and each curl call as its method and URL.
func steps(t *testing.T, fakes *testutil.Tools) []string {
	t.Helper()
	var out []string
	for _, call := range fakes.Calls(t) {
		switch {
		case strings.Contains(call, "--watch-only"):
		case strings.HasPrefix(call, "curl "):
			assert.NotContains(t, call, labellerToken, "the token never sits on curl's command line")
			fields := strings.Fields(call)
			method := "GET"
			if strings.Contains(call, "--request DELETE") {
				method = "DELETE"
			}
			out = append(out, method+" "+fields[len(fields)-1])
		default:
			out = append(out, call)
		}
	}
	return out
}

func watched(t *testing.T, fakes *testutil.Tools) []string {
	t.Helper()
	var out []string
	for _, call := range fakes.Calls(t) {
		if strings.Contains(call, "--watch-only") {
			out = append(out, call)
		}
	}
	return out
}

// server is one Cloud worker as Hetzner lists it, named node, of group and booted from image.
func server(id int, node, group string, image int) string {
	return fmt.Sprintf(`{"id":%d,"name":%q,"image":{"id":%d},"labels":{"hcloud/node-group":%q,"mitstack.dev/role":"cloud-worker"}}`,
		id, node, image, group)
}

func serverListing(servers ...string) string {
	return `{"servers":[` + strings.Join(servers, ",") + `],"meta":{"pagination":{"next_page":null}}}`
}

// node is one Node object as the cluster lists it, Ready or not.
func node(name string, ready bool) string {
	status := "False"
	if ready {
		status = "True"
	}
	return fmt.Sprintf(`{"metadata":{"name":%q},"status":{"conditions":[{"type":"Ready","status":%q}]}}`, name, status)
}

func nodeListing(nodes ...string) string {
	return `{"items":[` + strings.Join(nodes, ",") + `]}`
}

const (
	steadyNode  = "shop-sub-0123-steady-fsn1-5f2a"
	burstNode   = "shop-sub-0123-burst-cpx32-fsn1-77c1"
	droppedNode = "shop-sub-0123-burst-cpx22-fsn1-9b0e"
)

func drain(node string) string {
	return "kubectl drain " + node + " --ignore-daemonsets --delete-emptydir-data --force --timeout=" + components.AutoscalerDrainTimeout
}

func busyRead(node string) string {
	return "kubectl get pods --all-namespaces --field-selector spec.nodeName=" + node + " --output json"
}

func serverDeletion(id int) string {
	return fmt.Sprintf("DELETE https://api.hetzner.cloud/v1/servers/%d", id)
}

// runnerPod is a runner's job pod on a worker, which the retirer waits on.
const runnerPod = `{"items":[{"metadata":{"namespace":"runners","name":"runner-small-1","ownerReferences":[{"kind":"EphemeralRunner","controller":true}]},"status":{"phase":"Running"}}]}`

func TestRetireWorkers_EmptiesAndDeletesEachWorkerOnAnOldImageOrOutsideTheGroupsOneAtATimeOnceItsJobsFinish(t *testing.T) {
	fakes, out, err := runRetirer(t, currentImage,
		"FAKE_SERVERS="+serverListing(
			server(7001, steadyNode, "shop-sub-0123-steady-fsn1", currentImage),
			server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage-1),
			server(7003, droppedNode, "shop-sub-0123-burst-cpx22-fsn1", currentImage)),
		"FAKE_NODES="+nodeListing(node(steadyNode, true), node(burstNode, true), node(droppedNode, true)),
		"FAKE_BUSY="+runnerPod)

	require.Error(t, err, "the retirer ends when its node watch ends, so the Deployment starts it again")
	assert.Contains(t, out, "the node watch ended")
	assert.Equal(t, []string{
		serverList, nodesRead,
		"kubectl cordon " + droppedNode, busyRead(droppedNode), busyRead(droppedNode), drain(droppedNode),
		serverDeletion(7003), "kubectl delete node " + droppedNode + " --ignore-not-found",
		serverList, nodesRead,
		"kubectl cordon " + burstNode, busyRead(burstNode), drain(burstNode),
		serverDeletion(7002), "kubectl delete node " + burstNode + " --ignore-not-found",
		serverList, nodesRead,
	}, steps(t, fakes), "a worker of a group the autoscaler no longer keeps and one on an earlier image go one after the other, "+
		"and the drain waits until the job on the worker finishes")
	assert.Contains(t, watched(t, fakes), "kubectl get pods --all-namespaces --field-selector spec.nodeName="+droppedNode+" --watch-only --output name",
		"the retirer waits on the worker's pods, not on a clock")
	config, err := os.ReadFile(filepath.Join(fakes.Dir, "curl-config"))
	require.NoError(t, err, "curl reads its header from a config, not its command line")
	assert.Contains(t, string(config), "Authorization: Bearer "+labellerToken)
}

func TestRetireWorkers_DeletesTheNodeObjectOfAGroupsWorkerWhoseServerIsGoneOnceItIsNotReady(t *testing.T) {
	gone, joining := "shop-sub-0123-burst-cpx32-fsn1-0dead", "shop-sub-0123-burst-cpx32-fsn1-0beef"

	fakes, _, err := runRetirer(t, currentImage,
		"FAKE_SERVERS="+serverListing(server(7001, steadyNode, "shop-sub-0123-steady-fsn1", currentImage)),
		"FAKE_NODES="+nodeListing(node(steadyNode, true), node(gone, false), node(joining, true), node("shop-sub-0123-node-fsn1", false)))

	require.Error(t, err)
	assert.Equal(t, []string{serverList, nodesRead, "kubectl delete node " + gone + " --ignore-not-found"}, steps(t, fakes),
		"a Ready node and a node of no group stay, and no worker is retired")
}

func TestRetireWorkers_RetiresNoWorkerWhileNoWorkerImageStands(t *testing.T) {
	fakes, _, err := runRetirer(t, 0,
		"FAKE_SERVERS="+serverListing(server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage-1)),
		"FAKE_NODES="+nodeListing(node(burstNode, true)))

	require.Error(t, err)
	assert.Equal(t, []string{serverList, nodesRead}, steps(t, fakes))
}

func TestRetireWorkers_StopsWithoutAChangeWhenItCannotReadTheWorkers(t *testing.T) {
	for name, tc := range map[string]struct {
		env  []string
		says string
	}{
		"Hetzner cannot be read": {[]string{"FAKE_CURL_EXIT=22"}, "cannot read the cluster's Cloud workers from Hetzner"},
		"a second page of servers": {[]string{"FAKE_SERVERS=" + strings.Replace(serverListing(server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", 1)),
			`"next_page":null`, `"next_page":2`, 1)}, "more than 50 Cloud workers"},
	} {
		t.Run(name, func(t *testing.T) {
			fakes, out, err := runRetirer(t, currentImage, append(tc.env, "FAKE_NODES="+nodeListing(node(burstNode, true)))...)

			require.Error(t, err)
			assert.Contains(t, out, tc.says)
			assert.NotContains(t, strings.Join(steps(t, fakes), "\n"), "kubectl", "no node is read, cordoned or deleted")
		})
	}
}

func TestRetireWorkers_KeepsTheServerOfAWorkerItCouldNotDrain(t *testing.T) {
	fakes, out, err := runRetirer(t, currentImage, "FAKE_DRAIN_EXIT=1",
		"FAKE_SERVERS="+serverListing(server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage-1)),
		"FAKE_NODES="+nodeListing(node(burstNode, true)))

	require.Error(t, err)
	assert.Contains(t, out, "cannot drain "+burstNode)
	assert.Equal(t, []string{serverList, nodesRead, "kubectl cordon " + burstNode, busyRead(burstNode), drain(burstNode)}, steps(t, fakes),
		"the next start drains it again")
}

func TestRetireWorkers_TakesAServerHetznerNoLongerHoldsAsDeletedAndStopsOnAnyOtherAnswer(t *testing.T) {
	for status, fails := range map[string]bool{"404": false, "500": true} {
		t.Run(status, func(t *testing.T) {
			fakes, out, err := runRetirer(t, currentImage, "FAKE_DELETE_STATUS="+status,
				"FAKE_SERVERS="+serverListing(server(7002, burstNode, "shop-sub-0123-burst-cpx32-fsn1", currentImage-1)),
				"FAKE_NODES="+nodeListing(node(burstNode, true)))

			require.Error(t, err)
			deleted := slices.Contains(steps(t, fakes), "kubectl delete node "+burstNode+" --ignore-not-found")
			if fails {
				assert.Contains(t, out, "Hetzner answered 500 to the deletion of the server 7002")
				assert.False(t, deleted, "the Node object stays while its server may still run")
			} else {
				assert.Contains(t, out, "the node watch ended")
				assert.True(t, deleted)
			}
		})
	}
}
