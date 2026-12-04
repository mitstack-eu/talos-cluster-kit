package topology_test

// The joined-node labeller labels each worker the autoscaler orders with its zone, the region and its kind as the node
// joins, before it takes a pod, then lifts the taint the worker joined with.

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/mitstack-eu/talos-cluster-kit/topology"
)

// fakeWatch answers the first node watch with FAKE_NODES, one "<node> <taint keys>" line per event, and ends the
// second with FAKE_WATCH_EXIT; it fails a label with FAKE_LABEL_EXIT.
const fakeWatch = `
case "$1 $2" in
  "get nodes")
    if [ ! -e "$HOME/watched" ]; then : > "$HOME/watched"; printf '%s' "$FAKE_NODES"; exit 0; fi
    exit "${FAKE_WATCH_EXIT:-1}" ;;
  "label node") exit "${FAKE_LABEL_EXIT:-0}" ;;
  "taint node") exit 0 ;;
  *) exit 1 ;;
esac
`

func labellerContainer(t *testing.T) any {
	t.Helper()
	in := components.AutoscalerInputs{
		Pool:           components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cpx32"}, Locations: []string{"fsn1", "nbg1"}, IdleMinutes: 15},
		NamePrefix:     "shop-sub-0123",
		SnapshotLabels: "mitstack.dev/role=worker-image",
		Network:        "4711",
		Firewall:       "4712",
		ServerLabels:   map[string]string{"mitstack.dev/role": "cloud-worker"},
		Region:         "eu-central",
	}
	_, manifests, err := components.Default().Autoscaler(&in, testutil.ToolsImage)
	require.NoError(t, err)
	for _, m := range manifests {
		for _, doc := range testutil.Kind(testutil.Documents(t, m.Bytes), "Deployment") {
			if testutil.Field(t, doc, "metadata", "name") == components.AutoscalerName+"-labeller" {
				return testutil.Field(t, doc, "spec", "template", "spec", "containers", "0")
			}
		}
	}
	require.FailNow(t, "no labeller Deployment")
	return nil
}

func runJoined(t *testing.T, env ...string) (*testutil.Tools, string, error) {
	t.Helper()
	c := labellerContainer(t)
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/label-joined.sh"}, testutil.Field(t, c, "command"),
		"the Deployment runs the labeller the tools image carries")
	script, err := os.ReadFile(filepath.Join("scripts", "label-joined.sh"))
	require.NoError(t, err)
	fakes := testutil.NewTools(t, map[string]string{"kubectl": fakeWatch})
	vars := []string{}
	for name, value := range testutil.ContainerEnv(t, c) {
		vars = append(vars, name+"="+value)
	}
	out, err := testutil.RunBash(t, string(script), fakes.Env(append(vars, env...)...))
	return fakes, out, err
}

const watchCall = `kubectl get nodes --watch --output jsonpath={.metadata.name}{" "}{.spec.taints[*].key}{"\n"}`

func joinedLabel(node, zone, burst string) string {
	return "kubectl label node " + node + " --overwrite --field-manager=" + topology.FieldManager + " " +
		topology.ZoneLabel + "=" + zone + " " + topology.RegionLabel + "=eu-central " + burst
}

func untaint(node string) string {
	return "kubectl taint node " + node + " " + components.AutoscalerStartupTaint + ":NoSchedule-"
}

func TestLabelJoined_LabelsEachTaintedWorkerByItsGroupThenLiftsTheTaint(t *testing.T) {
	nodes := "shop-sub-0123-steady-fsn1-5f2a " + components.AutoscalerStartupTaint + "\n" +
		"shop-sub-0123-burst-cpx32-nbg1-77c1 node.kubernetes.io/not-ready " + components.AutoscalerStartupTaint + "\n" +
		"shop-sub-0123-node-fsn1 node-role.kubernetes.io/control-plane\n" +
		"shop-sub-0123-steady-fsn1-9b0e \n"

	tools, out, err := runJoined(t, "FAKE_NODES="+nodes)

	require.Error(t, err, "the labeller ends when its watch ends, so the Deployment starts it again")
	assert.Contains(t, out, "the node watch ended")
	assert.Equal(t, []string{
		watchCall,
		joinedLabel("shop-sub-0123-steady-fsn1-5f2a", "fsn1", "mitstack.dev/burst-"),
		untaint("shop-sub-0123-steady-fsn1-5f2a"),
		joinedLabel("shop-sub-0123-burst-cpx32-nbg1-77c1", "nbg1", "mitstack.dev/burst=true"),
		untaint("shop-sub-0123-burst-cpx32-nbg1-77c1"),
		watchCall,
	}, tools.Calls(t), "a node without the startup taint is left as it is")
}

func TestLabelJoined_LeavesATaintedNodeOfNoGroupTaintedAndSaysSo(t *testing.T) {
	nodes := "shop-sub-0123-steadyish-fsn1-1 " + components.AutoscalerStartupTaint + "\n"

	tools, out, err := runJoined(t, "FAKE_NODES="+nodes)

	require.Error(t, err)
	assert.Contains(t, out, "shop-sub-0123-steadyish-fsn1-1 belongs to none of the autoscaler's groups")
	assert.Equal(t, []string{watchCall, watchCall}, tools.Calls(t), "no label and no lifted taint")
}

func TestLabelJoined_KeepsTheTaintOnANodeItCouldNotLabel(t *testing.T) {
	nodes := "shop-sub-0123-steady-fsn1-5f2a " + components.AutoscalerStartupTaint + "\n"

	tools, out, err := runJoined(t, "FAKE_NODES="+nodes, "FAKE_LABEL_EXIT=1")

	require.Error(t, err)
	assert.Contains(t, out, "cannot label shop-sub-0123-steady-fsn1-5f2a")
	assert.Equal(t, []string{watchCall, joinedLabel("shop-sub-0123-steady-fsn1-5f2a", "fsn1", "mitstack.dev/burst-")}, tools.Calls(t),
		"the taint stays, so no pod lands on an unlabelled node, and the next start labels it")
}
