package topology_test

// The joined-node labeller gives each worker the autoscaler orders the provider ID of its server, then labels it with
// its zone, the region and its kind as the node joins, before it takes a pod, then lifts the taint the worker joined with.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/mitstack-eu/talos-cluster-kit/topology"
)

// fakeWatch answers the first node watch with FAKE_NODES, one "<node>|<provider ID>|<taint keys>" line per event, and
// ends the second with FAKE_WATCH_EXIT; it fails a label with FAKE_LABEL_EXIT and a provider ID's patch with
// FAKE_PATCH_EXIT.
const fakeWatch = `
case "$1 $2" in
  "get nodes")
    if [ ! -e "$HOME/watched" ]; then : > "$HOME/watched"; printf '%s' "$FAKE_NODES"; exit 0; fi
    exit "${FAKE_WATCH_EXIT:-1}" ;;
  "patch node") exit "${FAKE_PATCH_EXIT:-0}" ;;
  "label node") exit "${FAKE_LABEL_EXIT:-0}" ;;
  "taint node") exit 0 ;;
  *) exit 1 ;;
esac
`

// fakeHetzner answers a server lookup with FAKE_SERVERS, or fails it with FAKE_CURL_EXIT, and records the headers
// curl's config named, so a test can tell the token reached Hetzner off the command line.
const fakeHetzner = `
for arg in "$@"; do
  case "$arg" in /dev/fd/*|/proc/*) cat "$arg" >> "$HOME/curl-config" ;; esac
done
[ "${FAKE_CURL_EXIT:-0}" = 0 ] || exit "$FAKE_CURL_EXIT"
printf '%s' "${FAKE_SERVERS-}"
`

const labellerToken = "hetzner-connection-token-0123456789abcdef"

func labellerContainer(t *testing.T) map[string]any {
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
			if testutil.Field(t, doc, "metadata", "name") != components.AutoscalerName {
				continue
			}
			for _, c := range testutil.Field(t, doc, "spec", "template", "spec", "containers").([]any) {
				if container := c.(map[string]any); container["name"] == "labeller" {
					return container
				}
			}
		}
	}
	require.FailNow(t, "no labeller in the autoscaler's Deployment")
	return nil
}

func runJoined(t *testing.T, env ...string) (*testutil.Tools, string, error) {
	t.Helper()
	c := labellerContainer(t)
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/label-joined.sh"}, testutil.Field(t, c, "command"),
		"the Deployment runs the labeller the tools image carries")
	script, err := os.ReadFile(filepath.Join("scripts", "label-joined.sh"))
	require.NoError(t, err)
	fakes := testutil.NewTools(t, map[string]string{"kubectl": fakeWatch, "curl": fakeHetzner})
	fakes.AddImageJq(t)
	vars := []string{}
	for _, e := range c["env"].([]any) {
		entry := e.(map[string]any)
		switch value, ok := entry["value"].(string); {
		case ok:
			vars = append(vars, entry["name"].(string)+"="+value)
		case entry["name"] == "HCLOUD_TOKEN":
			assert.Equal(t, map[string]any{"secretKeyRef": map[string]any{"name": components.AutoscalerSecret, "key": components.AutoscalerTokenItem}},
				entry["valueFrom"], "the labeller reads the token from the autoscaler's one Secret")
			vars = append(vars, "HCLOUD_TOKEN="+labellerToken)
		}
	}
	out, err := testutil.RunBash(t, string(script), fakes.Env(append(vars, env...)...))
	return fakes, out, err
}

const watchCall = `kubectl get nodes --watch --output jsonpath={.metadata.name}{"|"}{.spec.providerID}{"|"}{.spec.taints[*].key}{"\n"}`

func joinedLabel(node, zone, burst string) string {
	return "kubectl label node " + node + " --overwrite --field-manager=" + topology.FieldManager + " " +
		topology.ZoneLabel + "=" + zone + " " + topology.RegionLabel + "=eu-central " + burst
}

func untaint(node string) string {
	return "kubectl taint node " + node + " " + components.AutoscalerStartupTaint + ":NoSchedule-"
}

func providerID(node, id string) string {
	return `kubectl patch node ` + node + ` --type=merge --patch {"spec":{"providerID":"hcloud://` + id + `"}}`
}

// servers is Hetzner's answer to a lookup by name: one server of id named node, in group.
func servers(id, node, group string) string {
	return `{"servers":[{"id":` + id + `,"name":"` + node + `","labels":{"hcloud/node-group":"` + group + `","mitstack.dev/role":"cloud-worker"}}]}`
}

// lookups are the server lookups the labeller asked Hetzner for, each by the URL it read.
func lookups(t *testing.T, fakes *testutil.Tools) []string {
	t.Helper()
	var urls []string
	for _, call := range fakes.Calls(t) {
		if !strings.HasPrefix(call, "curl ") {
			continue
		}
		assert.NotContains(t, call, labellerToken, "the token never sits on curl's command line")
		fields := strings.Fields(call)
		urls = append(urls, fields[len(fields)-1])
	}
	return urls
}

func kubectlCalls(t *testing.T, fakes *testutil.Tools) []string {
	t.Helper()
	var calls []string
	for _, call := range fakes.Calls(t) {
		if strings.HasPrefix(call, "kubectl ") {
			calls = append(calls, call)
		}
	}
	return calls
}

func TestLabelJoined_GivesEachTaintedWorkerItsServersProviderIDThenLabelsItByItsGroupThenLiftsTheTaint(t *testing.T) {
	nodes := "shop-sub-0123-steady-fsn1-5f2a||" + components.AutoscalerStartupTaint + "\n" +
		"shop-sub-0123-burst-cpx32-nbg1-77c1|hcloud://4242|node.kubernetes.io/not-ready " + components.AutoscalerStartupTaint + "\n" +
		"shop-sub-0123-node-fsn1||node-role.kubernetes.io/control-plane\n" +
		"shop-sub-0123-steady-fsn1-9b0e||\n"

	fakes, out, err := runJoined(t, "FAKE_NODES="+nodes,
		"FAKE_SERVERS="+servers("7001", "shop-sub-0123-steady-fsn1-5f2a", "shop-sub-0123-steady-fsn1"))

	require.Error(t, err, "the labeller ends when its watch ends, so the Deployment starts it again")
	assert.Contains(t, out, "the node watch ended")
	assert.Equal(t, []string{
		watchCall,
		providerID("shop-sub-0123-steady-fsn1-5f2a", "7001"),
		joinedLabel("shop-sub-0123-steady-fsn1-5f2a", "fsn1", "mitstack.dev/burst-"),
		untaint("shop-sub-0123-steady-fsn1-5f2a"),
		joinedLabel("shop-sub-0123-burst-cpx32-nbg1-77c1", "nbg1", "mitstack.dev/burst=true"),
		untaint("shop-sub-0123-burst-cpx32-nbg1-77c1"),
		watchCall,
	}, kubectlCalls(t, fakes), "a node without the startup taint is left as it is, and one with a provider ID keeps it")
	assert.Equal(t, []string{"https://api.hetzner.cloud/v1/servers?name=shop-sub-0123-steady-fsn1-5f2a"}, lookups(t, fakes),
		"only the node without a provider ID is looked up, by its name")
	config, err := os.ReadFile(filepath.Join(fakes.Dir, "curl-config"))
	require.NoError(t, err, "curl reads its header from a config, not its command line")
	assert.Contains(t, string(config), "Authorization: Bearer "+labellerToken)
}

func TestLabelJoined_KeepsTheTaintOnANodeNoServerOfItsGroupIsNamedFor(t *testing.T) {
	for name, answer := range map[string]string{
		"no server":           `{"servers":[]}`,
		"another group's":     servers("7001", "shop-sub-0123-steady-fsn1-5f2a", "shop-sub-0123-steady-nbg1"),
		"a server unlabelled": `{"servers":[{"id":7001,"name":"shop-sub-0123-steady-fsn1-5f2a","labels":{}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			nodes := "shop-sub-0123-steady-fsn1-5f2a||" + components.AutoscalerStartupTaint + "\n"

			fakes, out, err := runJoined(t, "FAKE_NODES="+nodes, "FAKE_SERVERS="+answer)

			require.Error(t, err)
			assert.Contains(t, out, "no server of the group shop-sub-0123-steady-fsn1 is named shop-sub-0123-steady-fsn1-5f2a")
			assert.Equal(t, []string{watchCall, watchCall}, kubectlCalls(t, fakes), "no provider ID, no label and no lifted taint")
		})
	}
}

func TestLabelJoined_KeepsTheTaintAndStartsAgainWhenHetznerCannotBeRead(t *testing.T) {
	nodes := "shop-sub-0123-steady-fsn1-5f2a||" + components.AutoscalerStartupTaint + "\n"

	fakes, out, err := runJoined(t, "FAKE_NODES="+nodes, "FAKE_CURL_EXIT=22")

	require.Error(t, err)
	assert.Contains(t, out, "cannot read the server named shop-sub-0123-steady-fsn1-5f2a from Hetzner")
	assert.NotContains(t, out, labellerToken)
	assert.Equal(t, []string{watchCall}, kubectlCalls(t, fakes), "the labeller stops with the taint kept, and its next start reads it again")
}

func TestLabelJoined_KeepsTheTaintOnANodeWhoseProviderIDItCouldNotSet(t *testing.T) {
	nodes := "shop-sub-0123-steady-fsn1-5f2a||" + components.AutoscalerStartupTaint + "\n"

	fakes, out, err := runJoined(t, "FAKE_NODES="+nodes, "FAKE_PATCH_EXIT=1",
		"FAKE_SERVERS="+servers("7001", "shop-sub-0123-steady-fsn1-5f2a", "shop-sub-0123-steady-fsn1"))

	require.Error(t, err)
	assert.Contains(t, out, "cannot set the provider ID of shop-sub-0123-steady-fsn1-5f2a")
	assert.Equal(t, []string{watchCall, providerID("shop-sub-0123-steady-fsn1-5f2a", "7001")}, kubectlCalls(t, fakes))
}

func TestLabelJoined_LeavesATaintedNodeOfNoGroupTaintedAndSaysSo(t *testing.T) {
	nodes := "shop-sub-0123-steadyish-fsn1-1||" + components.AutoscalerStartupTaint + "\n"

	fakes, out, err := runJoined(t, "FAKE_NODES="+nodes)

	require.Error(t, err)
	assert.Contains(t, out, "shop-sub-0123-steadyish-fsn1-1 belongs to none of the autoscaler's groups")
	assert.Equal(t, []string{watchCall, watchCall}, fakes.Calls(t), "no lookup, no label and no lifted taint")
}

func TestLabelJoined_KeepsTheTaintOnANodeItCouldNotLabel(t *testing.T) {
	nodes := "shop-sub-0123-steady-fsn1-5f2a|hcloud://7001|" + components.AutoscalerStartupTaint + "\n"

	fakes, out, err := runJoined(t, "FAKE_NODES="+nodes, "FAKE_LABEL_EXIT=1")

	require.Error(t, err)
	assert.Contains(t, out, "cannot label shop-sub-0123-steady-fsn1-5f2a")
	assert.Equal(t, []string{watchCall, joinedLabel("shop-sub-0123-steady-fsn1-5f2a", "fsn1", "mitstack.dev/burst-")}, fakes.Calls(t),
		"the taint stays, so no pod lands on an unlabelled node, and the next start labels it")
}
