package noderollout_test

import (
	_ "embed"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/internal/redundanttest"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const release = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// fakeKubectl lists FAKE_NODES, each "<name>:<address>:<control|worker>[:<zone>[:<platform>]]" in zone fsn1 unless one is
// given, annotated with FAKE_STATE/<name>'s release and running FAKE_STATE/<name>.talos's Talos or else TALOS_VERSION and
// FAKE_STATE/<name>.kubelet's kubelet or else KUBERNETES_VERSION, its wait answers at once whether the node reads what it
// waits for, a node FAKE_DOWN_AFTER_UPGRADE names never reading Ready once it runs TALOS_VERSION, and it fails the call
// FAKE_FAIL names. It lists FAKE_BUDGETS, each "<namespace>/<name>:<expected pods>:<desired healthy>[:<observed
// generation>]" of generation 1, observed unless given, each allowing a disruption but one FAKE_BUDGET_HELD names once a
// node has changed.
const fakeKubectl = `
[ "$*" != "${FAKE_FAIL:-}" ] || { echo "error: the server is currently unable to handle the request" >&2; exit 1; }
[[ -z "${FAKE_BUDGET_GONE:-}" || "$1 ${5:-} ${6:-}" != "wait ${FAKE_BUDGET_GONE%%/*} pdb/${FAKE_BUDGET_GONE#*/}" ]] ||
  { echo "Error from server (NotFound): poddisruptionbudgets.policy \"${6#pdb/}\" not found" >&2; exit 1; }
budgets_json() {
  local sep= id expected desired observed
  printf '{"items":['
  for b in ${FAKE_BUDGETS:-}; do
    IFS=: read -r id expected desired observed <<<"$b"
    [ ! -f "$FAKE_STATE/observed.${id#*/}" ] || observed=1
    printf '%s{"metadata":{"namespace":"%s","name":"%s","generation":1},"status":{"observedGeneration":%s,"expectedPods":%s,"desiredHealthy":%s}}' \
      "$sep" "${id%%/*}" "${id#*/}" "${observed:-1}" "$expected" "$desired"
    sep=,
  done
  printf ']}\n'
}
os_image() { echo "Talos ($(cat "$FAKE_STATE/$1.talos" 2>/dev/null || echo "$TALOS_VERSION"))"; }
kubelet() { cat "$FAKE_STATE/$1.kubelet" 2>/dev/null || echo "$KUBERNETES_VERSION"; }
node_json() {
  local labels="{\"topology.kubernetes.io/zone\":\"${4:-fsn1}\"}" annotations='{}'
  [ "$3" = control ] && labels="{\"topology.kubernetes.io/zone\":\"${4:-fsn1}\",\"node-role.kubernetes.io/control-plane\":\"\"}"
  [ -f "$FAKE_STATE/$1" ] && annotations="{\"mitstack.dev/machine-config\":\"$(cat "$FAKE_STATE/$1")\"}"
  printf '{"metadata":{"name":"%s","labels":%s,"annotations":%s},"status":{"addresses":[{"type":"InternalIP","address":"%s"}],"conditions":[{"type":"Ready","status":"True"}],"nodeInfo":{"osImage":"%s","kubeletVersion":"%s"}}}' \
    "$1" "$labels" "$annotations" "$2" "$(os_image "$1")" "$(kubelet "$1")"
}
timed_out() { echo "error: timed out waiting for the condition on nodes/$1" >&2; exit 1; }
case "$*" in
  "get nodes -o json")
    printf '{"items":['
    sep=
    for n in $FAKE_NODES; do IFS=: read -r name address role zone _ <<<"$n"; printf '%s' "$sep"; node_json "$name" "$address" "$role" "$zone"; sep=,; done
    printf ']}\n' ;;
  "get node/"*" -o jsonpath={.status.nodeInfo.osImage}") os_image "${2#node/}" ;;
  "get poddisruptionbudgets -A -o json") budgets_json ;;
  "wait --for=condition=DisruptionAllowed "*)
    [[ " ${FAKE_BUDGET_HELD:-} " != *" $5/${6#pdb/} "* || ! -f "$FAKE_STATE/.changed" ]] ||
      { echo "error: timed out waiting for the condition on poddisruptionbudgets/${6#pdb/}" >&2; exit 1; } ;;
  "wait --for=jsonpath={.status.observedGeneration}="*)
    [[ " ${FAKE_BUDGET_UNREAD:-} " != *" $5/${6#pdb/} "* ]] ||
      { echo "error: timed out waiting for the condition on poddisruptionbudgets/${6#pdb/}" >&2; exit 1; }
    : >"$FAKE_STATE/observed.${6#pdb/}" ;;
  "wait --for=condition=Ready "*)
    [[ " ${FAKE_DOWN_AFTER_UPGRADE:-} " != *" ${4#node/} "* || "$(os_image "${4#node/}")" != "Talos ($TALOS_VERSION)" ]] ||
      timed_out "${4#node/}" ;;
  "wait --for=jsonpath={.status.nodeInfo.osImage}="*) [ "$(os_image "${4#node/}")" = "${2##*=}" ] || timed_out "${4#node/}" ;;
  "wait --for=jsonpath={.status.nodeInfo.kubeletVersion}="*) [ "$(kubelet "${4#node/}")" = "${2##*=}" ] || timed_out "${4#node/}" ;;
  "wait --for=jsonpath="*) [ "$(cat "$FAKE_STATE/${4#node/}" 2>/dev/null)" = "${2##*=}" ] || timed_out "${4#node/}" ;;
esac
`

// fakeTalosctl answers a node's configuration as text and its platform from FAKE_NODES, hcloud unless one is given,
// watches etcd a line per field as Talos prints it, unhealthy on FAKE_UNHEALTHY or, after an apply,
// FAKE_UNHEALTHY_AFTER_APPLY, recovering on FAKE_RECOVERING, destroyed on FAKE_GONE and an error on stderr in place of
// FAKE_WATCH_ERRS_ON, or fails the watch on FAKE_WATCH_FAILS, records an apply's release as the annotation unless FAKE_APPLY_IGNORED names it and moves its kubelet
// to KUBERNETES_VERSION unless FAKE_KUBELET_STUCK names it, records an upgrade as TALOS_VERSION unless
// FAKE_UPGRADE_IGNORED names it, fails the upgrade of a node FAKE_UNPULLABLE names as one whose installer it cannot pull
// and, as Talos does, of an installer named by tag and digest, marks FAKE_STATE/.changed once it applies or upgrades, and never answers a FAKE_HANG call.
const fakeTalosctl = `
[[ -z "${FAKE_HANG:-}" || "$*" != *"$FAKE_HANG"* ]] || exec timeout 10 tail -f /dev/null
node_named() { for n in $FAKE_NODES; do IFS=: read -r name address role zone platform <<<"$n"; [ "$address" != "$1" ] || return 0; done; return 1; }
case "$3 $4" in
  "get machineconfig") echo "the running configuration of $2" ;;
  "get platformmetadata") node_named "$2"; printf '%s' "${platform:-hcloud}" ;;
  "upgrade --image")
    [[ " ${FAKE_UNPULLABLE:-} " != *" $2 "* ]] || { echo "error: failed to pull image $5: dial tcp: i/o timeout" >&2; exit 1; }
    [[ ! "$5" =~ :[^/]*@ ]] || { echo "error: installer image \"$5\" not found in containerd store: image \"$5\": not found" >&2; exit 1; }
    : >"$FAKE_STATE/.changed"
    [[ " ${FAKE_UPGRADE_IGNORED:-} " != *" $2 "* ]] || exit 0
    node_named "$2" && echo "$TALOS_VERSION" >"$FAKE_STATE/$name.talos" ;;
  "get service")
    [ -z "${FAKE_WATCH_FAILS:-}" ] || { echo "rpc error: code = PermissionDenied desc = not authorized" >&2; exit 1; }
    for address in ${2//,/ }; do
      [[ " ${FAKE_WATCH_ERRS_ON:-} " != *" $address "* ]] ||
        { echo "rpc error: code = Unavailable desc = dial tcp $address:50000: connect: connection refused" >&2; continue; }
      [[ " ${FAKE_RECOVERING:-} " != *" $address "* ]] || printf '%s\n' "$address" updated false
      event=created healthy=true
      [[ " ${FAKE_GONE:-} " != *" $address "* ]] || event=destroyed
      [[ " ${FAKE_UNHEALTHY:-} $(cat "$FAKE_STATE/.unhealthy" 2>/dev/null) " != *" $address "* ]] || healthy=false
      printf '%s\n' "$address" "$event" "$healthy"
    done ;;
  "apply-config --mode")
    : >"$FAKE_STATE/.changed"
    [[ " ${FAKE_APPLY_IGNORED:-} " != *" $2 "* ]] || exit 0
    for n in $FAKE_NODES; do
      IFS=: read -r name address role <<<"$n"
      [ "$address" = "$2" ] || continue
      sed -n 's/^release: //p' "$7" > "$FAKE_STATE/$name"
      [[ " ${FAKE_KUBELET_STUCK:-} " == *" $2 "* ]] || rm -f "$FAKE_STATE/$name.kubelet"
    done
    echo "${FAKE_UNHEALTHY_AFTER_APPLY:-}" >"$FAKE_STATE/.unhealthy" ;;
esac
`

// fakeMachineConfig renders a configuration naming the release, and refuses with machine-config's own refusal the
// configuration of each address FAKE_REBOOT_ONLY names.
const fakeMachineConfig = `
running=$(cat)
for address in ${FAKE_REBOOT_ONLY:-}; do
  if [ "$running" = "the running configuration of $address" ]; then
    echo "machine-config: render the running configuration: the release changes machine.install: a node takes this setting only when it reboots" >&2
    exit 3
  fi
done
printf 'release: %s\n' "$2"
`

// threeNodes lists a worker first, so the order the Job takes nodes in is its own.
const threeNodes = "poc-worker1:10.0.1.4:worker poc-cp2:10.0.0.5:control poc-cp1:10.0.0.4:control"

var rolloutBegan = time.Date(2026, 11, 19, 9, 0, 0, 0, time.UTC)

// serving is what a node report reads serving beside etcd, which a rollout records as its zone starts: an unsealed
// OpenBao member and a kit component Application Healthy and Synced.
const serving = `"openbao":{"members":[{"name":"openbao-0","initialized":true,"sealed":false}]},` +
	`"argocd":{"applications":[{"name":"component-argocd","health":"Healthy","sync":"Synced"}]}`

// etcdReport is a node report read a minute after the Update began, its three members healthy but those unhealthy names.
func etcdReport(unhealthy ...string) report.Read {
	var members []string
	for _, hostname := range []string{"poc-cp1", "poc-cp2", "poc-cp3"} {
		members = append(members, fmt.Sprintf(`{"hostname":%q,"healthy":%t}`, hostname, !slices.Contains(unhealthy, hostname)))
	}
	return report.Read{Body: []byte(`{"etcd":{"members":[` + strings.Join(members, ",") + `]},` + serving + `}`), At: rolloutBegan.Add(time.Minute)}
}

// oneMemberReport is a node report read at at, listing poc-cp1 as the only etcd member, healthy as given.
func oneMemberReport(healthy bool, at time.Time) report.Read {
	return report.Read{Body: fmt.Appendf(nil, `{"etcd":{"members":[{"hostname":"poc-cp1","healthy":%t}]},%s}`, healthy, serving), At: at}
}

const zone = "fsn1"

func rollout(read report.Read) noderollout.Rollout {
	return noderollout.Rollout{ToolsImage: testutil.ToolsImage, Zone: zone, Nodes: 3, Report: read, StepStart: rolloutBegan, Guard: redundanttest.Guard}
}

func renderJob(t *testing.T) ([]map[string]any, map[string]any) {
	t.Helper()
	return renderZone(t, zone)
}

func renderZone(t *testing.T, zone string) ([]map[string]any, map[string]any) {
	t.Helper()
	r := rollout(etcdReport())
	r.Zone = zone
	rendered, err := noderollout.Job(r)
	require.NoError(t, err)
	docs := testutil.Documents(t, rendered)
	jobs := testutil.Kind(docs, "Job")
	require.Len(t, jobs, 1)
	return docs, testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0").(map[string]any)
}

type cluster struct {
	tools *testutil.Tools
	state string
	env   []string
}

func newCluster(t *testing.T, nodes string, atRelease ...string) cluster {
	t.Helper()
	c := cluster{state: t.TempDir(), tools: testutil.NewTools(t, map[string]string{"kubectl": fakeKubectl, "talosctl": fakeTalosctl, "machine-config": fakeMachineConfig})}
	c.tools.AddImageJq(t)
	for _, name := range atRelease {
		require.NoError(t, os.WriteFile(filepath.Join(c.state, name), []byte(release+"\n"), 0o600))
	}
	c.env = []string{"FAKE_NODES=" + nodes, "FAKE_STATE=" + c.state, "NODE_WAIT_SECONDS=5"}
	return c
}

// runningTalos has each named node run Talos version until an upgrade changes it.
func (c cluster) runningTalos(t *testing.T, version string, names ...string) {
	t.Helper()
	for _, name := range names {
		require.NoError(t, os.WriteFile(filepath.Join(c.state, name+".talos"), []byte(version+"\n"), 0o600))
	}
}

// runningKubelet has each named node's kubelet run Kubernetes version until an apply moves it.
func (c cluster) runningKubelet(t *testing.T, version string, names ...string) {
	t.Helper()
	for _, name := range names {
		require.NoError(t, os.WriteFile(filepath.Join(c.state, name+".kubelet"), []byte(version+"\n"), 0o600))
	}
}

func (c cluster) run(t *testing.T, extra ...string) (string, error) {
	t.Helper()
	return c.runZone(t, zone, extra...)
}

// runZone runs the script of the rollout of zone with the environment its Job gives it, but the shorter
// NODE_WAIT_SECONDS of the cluster's.
func (c cluster) runZone(t *testing.T, zone string, extra ...string) (string, error) {
	t.Helper()
	_, container := renderZone(t, zone)
	jobEnv := testutil.ContainerEnv(t, container)
	var given []string
	for _, name := range []string{"RELEASE", "ZONE", "TALOS_VERSION", "KUBERNETES_VERSION", "INSTALLERS", "NODE_WAIT_SECONDS", "UPGRADE_WAIT_SECONDS"} {
		require.Contains(t, jobEnv, name, "the Job's environment")
		given = append(given, name+"="+jobEnv[name])
	}
	env := slices.Concat(given, c.env, extra)
	return testutil.RunBash(t, testutil.Field(t, container, "command", "2").(string), c.tools.Env(env...))
}

// upgrades are the calls that start a node's Talos upgrade.
func upgrades(calls []string) []string {
	return slices.DeleteFunc(slices.Clone(calls), func(call string) bool { return !strings.Contains(call, " upgrade ") })
}

// calls are the tools' calls, an applied file's path read as <rendered>, since the script picks its own directory.
func (c cluster) calls(t *testing.T) []string {
	t.Helper()
	return strings.Split(regexp.MustCompile(`--file \S+`).ReplaceAllString(strings.Join(c.tools.Calls(t), "\n"), "--file <rendered>"), "\n")
}

func applies(calls []string) []string {
	return slices.DeleteFunc(slices.Clone(calls), func(call string) bool { return !strings.Contains(call, "apply-config") })
}

func TestJob_GivesEachNodeTheReleasesConfigurationOneAtATimeTheControlPlaneFirstAndKeepsNoConfiguration(t *testing.T) {
	c := newCluster(t, threeNodes)
	tmp := t.TempDir()

	out, err := c.run(t, "TMPDIR="+tmp, "FAKE_RECOVERING=10.0.0.5")

	require.NoError(t, err, out)
	change := func(address, name string) []string {
		return []string{"kubectl get poddisruptionbudgets -A -o json",
			"talosctl -n 10.0.0.4,10.0.0.5 get service etcd --watch -o jsonpath={.node}{.event}{.spec.healthy}",
			"talosctl -n " + address + " apply-config --mode no-reboot --file <rendered>",
			`kubectl wait --for=jsonpath={.metadata.annotations.mitstack\.dev/machine-config}=` + release + " --timeout=5s node/" + name,
			"kubectl wait --for=jsonpath={.status.nodeInfo.kubeletVersion}=" + tools.Pin("KUBERNETES_VERSION") + " --timeout=5s node/" + name,
			"kubectl wait --for=condition=Ready --timeout=5s node/" + name}
	}
	assert.Equal(t, slices.Concat([]string{"kubectl get nodes -o json",
		"talosctl -n 10.0.0.4 get machineconfig v1alpha1 -o jsonpath={.spec}", "machine-config --release " + release,
		"talosctl -n 10.0.0.5 get machineconfig v1alpha1 -o jsonpath={.spec}", "machine-config --release " + release,
		"talosctl -n 10.0.1.4 get machineconfig v1alpha1 -o jsonpath={.spec}", "machine-config --release " + release,
	}, change("10.0.0.4", "poc-cp1"), change("10.0.0.5", "poc-cp2"), change("10.0.1.4", "poc-worker1")),
		c.calls(t), "every node's configuration is rendered before the first one changes, then each changes once Talos's watch reads etcd healthy again and only after the one before it runs the release")
	left, err := os.ReadDir(tmp)
	require.NoError(t, err)
	assert.Empty(t, left, "files the Job left, which hold the cluster's keys")
	assert.NotContains(t, out, "the running configuration of", "the Job printed a node's configuration")
}

func TestJob_ChangesOnlyTheNodesThatDoNotRunTheReleaseYet(t *testing.T) {
	for _, tc := range []struct {
		name            string
		atRelease, want []string
	}{
		{"a sent-again Update", []string{"poc-cp1", "poc-cp2"}, []string{"talosctl -n 10.0.1.4 apply-config --mode no-reboot --file <rendered>"}},
		{"a cluster at the release", []string{"poc-cp1", "poc-cp2", "poc-worker1"}, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCluster(t, threeNodes, tc.atRelease...)

			out, err := c.run(t)

			require.NoError(t, err, out)
			assert.Equal(t, tc.want, applies(c.calls(t)))
			assert.NotRegexp(t, `-n 10\.0\.0\.[45] get`, strings.Join(c.calls(t), "\n"), "the configuration of a node at the release is read")
		})
	}
}

func TestJob_ChangesNoNodeAfterARefusalOrANodeThatDoesNotComeUpAtTheRelease(t *testing.T) {
	for _, tc := range []struct {
		name, nodes, env string
		exit             int
		applies, names   []string
	}{
		{"a setting a node takes only at reboot", threeNodes, "FAKE_REBOOT_ONLY=10.0.1.4", 3, []string{}, []string{"poc-worker1", "machine.install"}},
		{"an unhealthy etcd member", threeNodes, "FAKE_UNHEALTHY=10.0.0.5", 1, []string{}, []string{"10.0.0.5"}},
		{"an etcd service that is gone", threeNodes, "FAKE_GONE=10.0.0.5", 1, []string{}, []string{"etcd does not read healthy on 10.0.0.5,"}},
		{"an etcd watch that never answers", threeNodes, "FAKE_HANG=get service", 1, []string{}, []string{"10.0.0.4,10.0.0.5"}},
		{"an etcd watch that fails", threeNodes, "FAKE_WATCH_FAILS=1", 1, []string{}, []string{
			"watching etcd on 10.0.0.4,10.0.0.5 failed with status 1", "rpc error: code = PermissionDenied desc = not authorized", "poc-cp1 keeps its configuration"}},
		{"an etcd watch that errors on one node", threeNodes, "FAKE_WATCH_ERRS_ON=10.0.0.5", 1, []string{}, []string{
			"etcd does not read healthy on 10.0.0.5", "dial tcp 10.0.0.5:50000: connect: connection refused", "poc-cp1 keeps its configuration"}},
		{"a node list the API server does not answer", threeNodes, "FAKE_FAIL=get nodes -o json", 1, []string{}, []string{`listing the nodes failed with exit status 1. kubectl said: "error: the server is currently unable to handle the request"`}},
		{"an apply that never answers", threeNodes, "FAKE_HANG=apply-config", 1, []string{"talosctl -n 10.0.0.4 apply-config --mode no-reboot --file <rendered>"}, []string{"applying the configuration to poc-cp1 did not answer within 5s"}},
		{"an etcd member that turns unhealthy after the first node", threeNodes, "FAKE_UNHEALTHY_AFTER_APPLY=10.0.0.5", 1, []string{"talosctl -n 10.0.0.4 apply-config --mode no-reboot --file <rendered>"}, []string{"10.0.0.5", "poc-cp2 keeps its configuration"}},
		{"a control-plane node listing no address", "poc-cp2:10.0.0.5:control poc-cp1::control", "NODE_WAIT_SECONDS=0", 1, []string{}, []string{"poc-cp1 lists no internal address to read etcd at"}},
		{"a worker listing no address", "poc-cp1:10.0.0.4:control poc-worker1::worker", "NODE_WAIT_SECONDS=0", 1, []string{}, []string{"poc-worker1 lists no internal address to reach its Talos API at"}},
		{"a node that does not come up at the release", threeNodes, "FAKE_APPLY_IGNORED=10.0.0.4", 1, []string{"talosctl -n 10.0.0.4 apply-config --mode no-reboot --file <rendered>"}, []string{"poc-cp1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCluster(t, tc.nodes)

			out, err := c.run(t, tc.env)

			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			assert.Equal(t, tc.exit, exit.ExitCode(), "the Job's pod failure policy fails the Job on exit 3 without a retry")
			assert.Equal(t, tc.applies, applies(c.calls(t)), "the nodes that changed")
			for _, name := range tc.names {
				assert.Contains(t, out, name)
			}
		})
	}
}

func TestJob_RendersNoRolloutUnlessTheReportReadsEveryEtcdMemberServingSinceTheUpdateBegan(t *testing.T) {
	for _, tc := range []struct {
		name string
		read report.Read
		want []string
	}{
		{"an unhealthy member", etcdReport("poc-cp2"), []string{"refused:redundancy-below-minimum", `"poc-cp2" read not serving at 2026-11-19T09:01:00Z`}},
		{"a report read before the Update began", report.Read{Body: etcdReport().Body, At: rolloutBegan.Add(-time.Minute)}, []string{"before the step began"}},
		{"a report listing no member", report.Read{Body: []byte(`{"etcd":{"members":[]}}`), At: rolloutBegan.Add(time.Minute)}, []string{"no etcd member"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered, err := noderollout.Job(rollout(tc.read))

			require.Error(t, err)
			assert.Empty(t, rendered, "the rollout Job rendered")
			for _, want := range tc.want {
				assert.Contains(t, err.Error(), want)
			}
		})
	}
}

func TestJob_RendersNoRolloutFromAReportThatReadsNoOpenBaoMemberUnsealedOrNoApplicationHealthy(t *testing.T) {
	etcd := `"etcd":{"members":[{"hostname":"poc-cp1","healthy":true},{"hostname":"poc-cp2","healthy":true},{"hostname":"poc-cp3","healthy":true}]}`
	apps := `"argocd":{"applications":[{"name":"component-argocd","health":"Healthy","sync":"Synced"}]}`
	for _, tc := range []struct{ name, body, want string }{
		{"no OpenBao member", `{` + etcd + `,` + apps + `}`, "no OpenBao member"},
		{"every OpenBao member sealed", `{` + etcd + `,"openbao":{"members":[{"name":"openbao-0","initialized":true,"sealed":true}]},` + apps + `}`,
			"no OpenBao member"},
		{"no Application Healthy", `{` + etcd + `,"openbao":{"members":[{"name":"openbao-0","initialized":true,"sealed":false}]},` +
			`"argocd":{"applications":[{"name":"component-argocd","health":"Progressing","sync":"Synced"}]}}`, "no Application"},
		{"the runner pool's report, for a cluster that runs OpenBao", string(runnerClusterReport), "no OpenBao member unsealed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered, err := noderollout.Job(rollout(report.Read{Body: []byte(tc.body), At: rolloutBegan.Add(time.Minute)}))

			require.Error(t, err, "a rollout whose gate would judge the zone against nothing")
			assert.Empty(t, rendered, "the rollout Job rendered")
			assert.Contains(t, err.Error(), tc.want)
			assert.Contains(t, err.Error(), zone, "the refusal names the zone")
		})
	}
}

func TestJob_EndsByADeadlineThatOutlastsEveryWaitOfEachAttemptAtTheZonesNodesAndFailsTheJobPastIt(t *testing.T) {
	for _, nodes := range []int{1, 4} {
		t.Run(fmt.Sprint(nodes, " nodes"), func(t *testing.T) {
			r := rollout(etcdReport())
			r.Nodes = nodes

			rendered, err := noderollout.Job(r)

			require.NoError(t, err)
			job := testutil.Kind(testutil.Documents(t, rendered), "Job")[0]
			env := testutil.ContainerEnv(t, testutil.Field(t, job, "spec", "template", "spec", "containers", "0").(map[string]any))
			seconds := func(v any) int {
				n, err := strconv.Atoi(fmt.Sprint(v))
				require.NoError(t, err, "a whole number of seconds or attempts, read %v", v)
				return n
			}
			node, upgrade := seconds(env["NODE_WAIT_SECONDS"]), seconds(env["UPGRADE_WAIT_SECONDS"])
			attempts := seconds(testutil.Field(t, job, "spec", "backoffLimit")) + 1
			// An attempt lists the nodes, then reads each node's configuration, renders the next and reads the platform,
			// then for each lists the disruption budgets, waits for them, lists them again, watches etcd, applies, waits
			// for the annotation and the kubelet, waits Ready, reads and upgrades Talos, waits for it, and waits Ready
			// again: one node wait, then twelve node waits and three upgrade waits per node.
			// Kubernetes counts each pod's start and the delay before each retry against the deadline too.
			assert.Greater(t, seconds(testutil.Field(t, job, "spec", "activeDeadlineSeconds")), attempts*(node+nodes*(12*node+3*upgrade)),
				"the Job's deadline, past which Kubernetes fails it and the zone's rollout stops")
		})
	}
	r := rollout(etcdReport())
	r.Nodes = 0
	_, err := noderollout.Job(r)
	require.Error(t, err, "a rollout naming no node of its zone")
	assert.Contains(t, err.Error(), zone)
}

func TestJob_EndsByADeadlineThatOutlastsEveryBoundedCallTheScriptMakesAtEachNodeOfEachAttempt(t *testing.T) {
	script, err := os.ReadFile("scripts/apply-machine-config.sh")
	require.NoError(t, err)
	bounded := func(wait string) int {
		return len(regexp.MustCompile(`timeout "\$`+wait+`"|--timeout="\$\{`+wait+`\}s"|SECONDS \+ `+wait).FindAll(script, -1))
	}
	nodeCalls, upgradeCalls := bounded("node_wait"), bounded("upgrade_wait")
	require.Positive(t, nodeCalls, "the script's calls bounded by NODE_WAIT_SECONDS")
	require.Positive(t, upgradeCalls, "the script's calls bounded by UPGRADE_WAIT_SECONDS")
	assert.NotRegexp(t, `(?m)^\s*machine-config `, string(script), "the script renders a configuration only under a timeout")
	const nodes = 10
	r := rollout(etcdReport())
	r.Nodes = nodes

	rendered, err := noderollout.Job(r)

	require.NoError(t, err)
	job := testutil.Kind(testutil.Documents(t, rendered), "Job")[0]
	env := testutil.ContainerEnv(t, testutil.Field(t, job, "spec", "template", "spec", "containers", "0").(map[string]any))
	seconds := func(v any) int {
		n, err := strconv.Atoi(fmt.Sprint(v))
		require.NoError(t, err, "a whole number of seconds or attempts, read %v", v)
		return n
	}
	node, upgrade := seconds(env["NODE_WAIT_SECONDS"]), seconds(env["UPGRADE_WAIT_SECONDS"])
	attempts := seconds(testutil.Field(t, job, "spec", "backoffLimit")) + 1
	assert.Greater(t, seconds(testutil.Field(t, job, "spec", "activeDeadlineSeconds")), attempts*nodes*(nodeCalls*node+upgradeCalls*upgrade),
		"a deadline every bounded call of the script, counted at each node, fits within, so a call the script gains raises it")
}

func TestJob_RendersNoRolloutWhoseGateAfterTheZoneAlreadyFailsAsItStarts(t *testing.T) {
	etcd := `"etcd":{"members":[{"hostname":"poc-cp1","healthy":true},{"hostname":"poc-cp2","healthy":true},{"hostname":"poc-cp3","healthy":true}]}`
	unsealed := `"openbao":{"members":[{"name":"openbao-0","initialized":true,"sealed":false}]}`
	for _, tc := range []struct{ name, body, want string }{
		{"a kit component Application out of sync", `{` + etcd + `,` + unsealed + `,"argocd":{"applications":[` +
			`{"name":"component-argocd","health":"Healthy","sync":"OutOfSync"},{"name":"shop","health":"Healthy","sync":"Synced"}]}}`,
			"component-argocd"},
		{"no kit component Application", `{` + etcd + `,` + unsealed + `,"argocd":{"applications":[{"name":"shop","health":"Healthy","sync":"Synced"}]}}`,
			"no kit component Application"},
		{"an OpenBao member sealed beside one unsealed", `{` + etcd + `,"openbao":{"members":[` +
			`{"name":"openbao-0","initialized":true,"sealed":false},{"name":"openbao-1","initialized":true,"sealed":true}]},` +
			`"argocd":{"applications":[{"name":"component-argocd","health":"Healthy","sync":"Synced"}]}}`, "openbao-1"},
		{"no OpenBao member", `{` + etcd + `,"argocd":{"applications":[{"name":"component-argocd","health":"Healthy","sync":"Synced"}]}}`,
			"no OpenBao member"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered, err := noderollout.Job(rollout(report.Read{Body: []byte(tc.body), At: rolloutBegan.Add(time.Minute)}))

			require.ErrorIs(t, err, noderollout.ErrGateCannotPass, "a zone whose gate fails before any node changes")
			assert.Empty(t, rendered, "the rollout Job rendered")
			assert.Contains(t, err.Error(), tc.want, "the refusal names the check")
			assert.Contains(t, err.Error(), zone, "the refusal names the zone")
		})
	}
}

func TestJob_RendersNoRolloutOfAZoneWhoseJobNameIsLongerThanKubernetesTakes(t *testing.T) {
	longest := strings.Repeat("z", 26)
	r := rollout(etcdReport())
	r.Zone = longest
	_, err := noderollout.Job(r)
	require.NoError(t, err, "a zone whose Job name is 63 characters")

	r.Zone = longest + "z"
	rendered, err := noderollout.Job(r)

	require.Error(t, err, "a zone whose Job name is longer than a label value")
	assert.Empty(t, rendered)
	assert.Contains(t, err.Error(), r.Zone, "the refusal names the zone")
}

func TestJob_GivesANodeWhoseKubeletRunsAnotherPatchReleaseThePinnedKubernetesThroughItsConfigurationAndWaitsForIt(t *testing.T) {
	pinned := tools.Pin("KUBERNETES_VERSION")
	c := newCluster(t, threeNodes, "poc-cp1", "poc-cp2", "poc-worker1")
	c.runningKubelet(t, pinned[:strings.LastIndex(pinned, ".")]+".99", "poc-cp2")

	out, err := c.run(t)

	require.NoError(t, err, out)
	assert.Equal(t, []string{"talosctl -n 10.0.0.5 apply-config --mode no-reboot --file <rendered>"}, applies(c.calls(t)),
		"only the node whose kubelet runs another release than the kit pins takes the release's configuration again")
	assert.Contains(t, c.calls(t), "kubectl wait --for=jsonpath={.status.nodeInfo.kubeletVersion}="+pinned+" --timeout=5s node/poc-cp2",
		"the Job waits for the node's kubelet to run the pinned release")
}

func TestJob_StopsTheZoneAtANodeWhoseKubeletDoesNotRunThePinnedKubernetesAfterItsConfigurationAndChangesNoOtherNode(t *testing.T) {
	pinned := tools.Pin("KUBERNETES_VERSION")
	c := newCluster(t, threeNodes, "poc-cp1", "poc-cp2", "poc-worker1")
	c.runningKubelet(t, pinned[:strings.LastIndex(pinned, ".")]+".99", "poc-cp1", "poc-cp2")

	out, err := c.run(t, "FAKE_KUBELET_STUCK=10.0.0.4")

	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, out)
	assert.Equal(t, 1, exit.ExitCode())
	assert.Equal(t, []string{"talosctl -n 10.0.0.4 apply-config --mode no-reboot --file <rendered>"}, applies(c.calls(t)),
		"the zone's next node took the configuration after the first one's kubelet stayed on its release")
	assert.Contains(t, out, "poc-cp1 does not run Kubernetes "+pinned+" within 5s of taking the configuration")
}

//go:embed testdata/runner-cluster-report.json
var runnerClusterReport []byte

func TestJob_RendersTheRolloutOfAClusterThatRunsNoOpenBaoFromItsRunnerPoolsReportWhoseGateAfterTheZoneJudgesNoOpenBaoMember(t *testing.T) {
	r := rollout(report.Read{Body: runnerClusterReport, At: rolloutBegan.Add(time.Minute)})
	r.WithoutOpenBao = true

	rendered, err := noderollout.Job(r)

	require.NoError(t, err, "Job(the runner pool's report, for a cluster that runs no OpenBao)")
	recorded, err := noderollout.RecordedBaseline(rendered)
	require.NoError(t, err)
	recorded.WithoutOpenBao = true
	failed, err := recorded.Gate(r.Report)
	require.NoError(t, err)
	assert.Empty(t, failed, "the gate after the zone, on the same report of a cluster that runs no OpenBao")
}

func TestJob_RendersTheRolloutOnAOneNodePlaneWhoseOnlyEtcdMemberReadsServingSinceTheUpdateBegan(t *testing.T) {
	read := oneMemberReport(true, rolloutBegan.Add(time.Minute))

	rendered, err := noderollout.Job(rollout(read))

	require.NoError(t, err, "Job(a one-member report read serving since the Update began)")
	jobs := testutil.Kind(testutil.Documents(t, rendered), "Job")
	require.Len(t, jobs, 1)
	assert.Equal(t, noderollout.JobName(release, zone), testutil.Field(t, jobs[0], "metadata", "name"))
}

func TestJob_RendersNoRolloutOnAOneNodePlaneUnlessItsOnlyEtcdMemberReadsServingSinceTheUpdateBegan(t *testing.T) {
	for _, tc := range []struct {
		name string
		r    noderollout.Rollout
		held bool
		want string
	}{
		{"a member read not serving", rollout(oneMemberReport(false, rolloutBegan.Add(time.Minute))), true, `"poc-cp1" read not serving at 2026-11-19T09:01:00Z`},
		{"a report read before the Update began", rollout(oneMemberReport(true, rolloutBegan.Add(-time.Minute))), true, `"poc-cp1" read at 2026-11-19T08:59:00Z, before the step began`},
		{"a block that passes no guard", noderollout.Rollout{ToolsImage: testutil.ToolsImage, Zone: zone, Report: oneMemberReport(true, rolloutBegan.Add(time.Minute)), StepStart: rolloutBegan}, false, "passes no redundancy guard"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered, err := noderollout.Job(tc.r)

			require.Error(t, err)
			assert.Empty(t, rendered, "the rollout Job rendered")
			assert.Contains(t, err.Error(), tc.want)
			assert.Equal(t, tc.held, redundant.Held(err), "Held(%v)", err)
		})
	}
}

func TestJob_RunsTheToolsImageWithTheLeastRightsAndNoRetryOnARefusal(t *testing.T) {
	docs, container := renderJob(t)
	job := testutil.Kind(docs, "Job")[0]

	assert.Equal(t, testutil.ToolsImage, container["image"])
	assert.Equal(t, release, testutil.ContainerEnv(t, container)["RELEASE"])
	assert.Equal(t, []any{map[string]any{
		"action":      "FailJob",
		"onExitCodes": map[string]any{"containerName": "apply-machine-config", "operator": "In", "values": []any{3}},
	}, map[string]any{
		"action":          "Ignore",
		"onPodConditions": []any{map[string]any{"type": "DisruptionTarget"}},
	}}, testutil.Field(t, job, "spec", "podFailurePolicy", "rules"), "a pod the upgrade of its own node evicts is no failed attempt")
	assert.Equal(t, 3, testutil.Field(t, job, "spec", "backoffLimit"), "the retries of any other failure")
	var talosRoles []any
	for _, account := range testutil.Kind(docs, "ServiceAccount") {
		if account["apiVersion"] == "talos.dev/v1alpha1" {
			talosRoles = append(talosRoles, testutil.Field(t, account, "spec", "roles").([]any)...)
		}
	}
	assert.Equal(t, []any{"os:admin"}, talosRoles, "Talos applies a configuration and answers one for os:admin alone")
	roles := testutil.Kind(docs, "ClusterRole")
	require.Len(t, roles, 1)
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{""}, "resources": []any{"nodes"}, "verbs": []any{"get", "list", "watch"}},
		map[string]any{"apiGroups": []any{"policy"}, "resources": []any{"poddisruptionbudgets"}, "verbs": []any{"get", "list", "watch"}},
	}, roles[0]["rules"], "the Kubernetes identity reads the nodes and the disruption budgets, and changes nothing")
	for _, doc := range docs {
		if doc["kind"] != "ClusterRole" && doc["kind"] != "ClusterRoleBinding" {
			assert.Equal(t, "mitstack-node", testutil.Field(t, doc, "metadata", "namespace"), "the namespace of the %s", doc["kind"])
		}
	}
	assert.Contains(t, container["volumeMounts"], map[string]any{"name": "talos-secrets", "mountPath": "/var/run/secrets/talos.dev", "readOnly": true},
		"the Talos identity's Secret sits where talosctl reads it")
	assert.Contains(t, testutil.Field(t, job, "spec", "template", "spec", "volumes"),
		map[string]any{"name": "talos-secrets", "secret": map[string]any{"secretName": testutil.Field(t, job, "metadata", "name")}},
		"the Secret Talos issues for the Job's Talos identity, which shares the Job's name")
}

func TestRelease_IsTheToolsImagesDigestAndNamesItsRolloutInTheClustersOwnDirectory(t *testing.T) {
	got, err := noderollout.Release(testutil.ToolsImage)
	require.NoError(t, err)
	_, err = noderollout.Release("ghcr.io/mitstack-eu/talos-tools:v0.1.0")
	require.Error(t, err, "a tools image named by its tag alone")
	path := noderollout.Path(release, "nbg1")

	assert.Equal(t, release, got)
	assert.Equal(t, "cluster/mitstack-machine-config-0123456789ab-nbg1.yaml", path)
	assert.Equal(t, "mitstack-machine-config-0123456789ab-nbg1", noderollout.JobName(release, "nbg1"))
	assert.True(t, noderollout.IsPath(path))
	assert.True(t, noderollout.IsPath("cluster/mitstack-machine-config-0123456789ab.yaml"), "a rollout of every zone at once, which an earlier release committed")
	for _, other := range []string{etcd.RemovalPath("poc-cp1"), "cluster/component-argocd.yaml", "components/mitstack-machine-config-0123456789ab-nbg1.yaml",
		"cluster/mitstack-machine-config-.yaml", "cluster/mitstack-machine-config-0123456789ab-.yaml", "cluster/mitstack-machine-config-0123456789ab-NBG1.yaml"} {
		assert.False(t, noderollout.IsPath(other), other)
	}
}

func TestJob_RendersARolloutOfOneZoneThatRecordsWhatServesAsItStartsAndRunsAwayFromThatZone(t *testing.T) {
	r := rollout(report.Read{At: rolloutBegan.Add(time.Minute), Body: []byte(`{
		"etcd":{"members":[{"hostname":"poc-cp1","healthy":true},{"hostname":"poc-cp2","healthy":true},{"hostname":"poc-cp3","healthy":true}]},
		"openbao":{"members":[{"name":"openbao-0","initialized":true,"sealed":false},{"name":"openbao-1","initialized":true,"sealed":false}]},
		"argocd":{"applications":[{"name":"component-cilium","health":"Healthy","sync":"Synced"},{"name":"shop","health":"Degraded","sync":"Synced"},
			{"name":"component-argocd","health":"Healthy","sync":"Synced"}]}}`)})
	r.Zone = "nbg1"

	rendered, err := noderollout.Job(r)

	require.NoError(t, err)
	docs := testutil.Documents(t, rendered)
	job := testutil.Kind(docs, "Job")[0]
	container := testutil.Field(t, job, "spec", "template", "spec", "containers", "0")
	recorded, err := noderollout.RecordedBaseline(rendered)
	require.NoError(t, err)
	assert.Equal(t, "mitstack-machine-config-0123456789ab-nbg1", testutil.Field(t, job, "metadata", "name"))
	assert.Equal(t, "nbg1", testutil.ContainerEnv(t, container)["ZONE"])
	assert.Equal(t, noderollout.Baseline{Healthy: []string{"component-argocd", "component-cilium"}, Unsealed: []string{"openbao-0", "openbao-1"},
		Etcd: []string{"poc-cp1", "poc-cp2", "poc-cp3"}}, recorded, "what the gate after the zone reads again")
	assert.Equal(t, []any{map[string]any{"weight": 100, "preference": map[string]any{"matchExpressions": []any{map[string]any{
		"key": "topology.kubernetes.io/zone", "operator": "NotIn", "values": []any{"nbg1"}}}}}},
		testutil.Field(t, job, "spec", "template", "spec", "affinity", "nodeAffinity", "preferredDuringSchedulingIgnoredDuringExecution"),
		"the Job prefers a node its own upgrades leave running")
}

func TestJob_GivesTheScriptThePinnedTalosReleaseAndTheInstallerOfEachPlatform(t *testing.T) {
	installers, err := tools.Installers()
	require.NoError(t, err)

	_, container := renderJob(t)

	env := testutil.ContainerEnv(t, container)
	assert.Equal(t, tools.Pin("TALOS_VERSION"), env["TALOS_VERSION"])
	assert.Equal(t, "hcloud="+installers["hcloud"]+" metal="+installers["metal"], env["INSTALLERS"])
}

func TestJob_RendersNoRolloutOfAZoneThatIsNoLabelValue(t *testing.T) {
	for _, bad := range []string{"", "FSN1", "fsn1 nbg1", "fsn1\n"} {
		r := rollout(etcdReport())
		r.Zone = bad

		rendered, err := noderollout.Job(r)

		require.Error(t, err, "Job(zone %q)", bad)
		assert.Empty(t, rendered, "Job(zone %q) rendered", bad)
	}
}

func TestJob_UpgradesEachNodeOfItsZoneThroughItsPlatformsInstallerOnceItsConfigurationIsApplied(t *testing.T) {
	installers, err := tools.Installers()
	require.NoError(t, err)
	c := newCluster(t, "poc-worker1:10.0.1.4:worker:fsn1:metal poc-cp2:10.0.0.5:control:nbg1 poc-cp1:10.0.0.4:control:fsn1", "poc-worker1")
	c.runningTalos(t, "v1.13.4", "poc-cp1", "poc-cp2", "poc-worker1")
	talos := tools.Pin("TALOS_VERSION")

	out, err := c.run(t)

	require.NoError(t, err, out)
	osWait := "kubectl wait --for=jsonpath={.status.nodeInfo.osImage}=Talos (" + talos + ") --timeout=900s node/"
	assert.Equal(t, []string{"kubectl get nodes -o json",
		"talosctl -n 10.0.0.4 get machineconfig v1alpha1 -o jsonpath={.spec}", "machine-config --release " + release,
		"talosctl -n 10.0.0.4 get platformmetadata -o jsonpath={.spec.platform}",
		"talosctl -n 10.0.1.4 get platformmetadata -o jsonpath={.spec.platform}",
		"kubectl get poddisruptionbudgets -A -o json",
		"talosctl -n 10.0.0.4,10.0.0.5 get service etcd --watch -o jsonpath={.node}{.event}{.spec.healthy}",
		"talosctl -n 10.0.0.4 apply-config --mode no-reboot --file <rendered>",
		`kubectl wait --for=jsonpath={.metadata.annotations.mitstack\.dev/machine-config}=` + release + " --timeout=5s node/poc-cp1",
		"kubectl wait --for=jsonpath={.status.nodeInfo.kubeletVersion}=" + tools.Pin("KUBERNETES_VERSION") + " --timeout=5s node/poc-cp1",
		"kubectl wait --for=condition=Ready --timeout=900s node/poc-cp1",
		"kubectl get node/poc-cp1 -o jsonpath={.status.nodeInfo.osImage}",
		"talosctl -n 10.0.0.4 upgrade --image " + strings.Replace(installers["hcloud"], ":"+talos+"@", "@", 1) + " --wait=false",
		osWait + "poc-cp1",
		"kubectl wait --for=condition=Ready --timeout=5s node/poc-cp1",
		"kubectl get poddisruptionbudgets -A -o json",
		"talosctl -n 10.0.0.4,10.0.0.5 get service etcd --watch -o jsonpath={.node}{.event}{.spec.healthy}",
		"kubectl wait --for=condition=Ready --timeout=900s node/poc-worker1",
		"kubectl get node/poc-worker1 -o jsonpath={.status.nodeInfo.osImage}",
		"talosctl -n 10.0.1.4 upgrade --image " + strings.Replace(installers["metal"], ":"+talos+"@", "@", 1) + " --wait=false",
		osWait + "poc-worker1",
		"kubectl wait --for=condition=Ready --timeout=5s node/poc-worker1",
	}, c.calls(t), "the zone's platforms are read and its configurations rendered before any node changes, each node takes its configuration before its upgrade, and the node of the other zone is left alone")
}

func TestJob_ChangesNoNodeOfAZoneHoldingANodeOnAPlatformNoInstallerIsPinnedFor(t *testing.T) {
	c := newCluster(t, "poc-cp1:10.0.0.4:control:fsn1 poc-worker1:10.0.1.4:worker:fsn1:aws")
	c.runningTalos(t, "v1.13.4", "poc-cp1", "poc-worker1")

	out, err := c.run(t)

	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	assert.Equal(t, 3, exit.ExitCode(), "a refusal the Job's pod failure policy fails the Job on without a retry")
	assert.Empty(t, applies(c.calls(t)), "a node's configuration changed")
	assert.Empty(t, upgrades(c.calls(t)), "a node's Talos changed")
	assert.Contains(t, out, `poc-worker1 at 10.0.1.4 runs on the platform "aws", for which the kit pins no installer`)
}

func TestJob_StopsTheZoneAtANodeThatCannotPullItsInstallerOrDoesNotComeUpAtThePinnedTalosRelease(t *testing.T) {
	installer := "factory.talos.dev/hcloud-installer/" + strings.Repeat("3", 64) + ":v1.14.7@sha256:" + strings.Repeat("5", 64)
	pull := "error: failed to pull image " + strings.Replace(installer, ":v1.14.7@", "@", 1) + ": dial tcp: i/o timeout"
	said := pull[:96] + " ... " + pull[len(pull)-96:]
	for _, tc := range []struct{ name, env, want string }{
		{"an installer the node cannot pull", "FAKE_UNPULLABLE=10.0.0.4", pull + "\napply-machine-config: upgrading the Talos of poc-cp1 to " + installer +
			` failed with exit status 1, so it keeps its running release. talosctl said: "` + said + `"`},
		{"a node that does not come up at the release", "FAKE_UPGRADE_IGNORED=10.0.0.4", "poc-cp1 does not run " + tools.Pin("TALOS_VERSION")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCluster(t, "poc-cp1:10.0.0.4:control:fsn1 poc-cp2:10.0.0.5:control:fsn1", "poc-cp1", "poc-cp2")
			c.runningTalos(t, "v1.13.4", "poc-cp1", "poc-cp2")

			out, err := c.run(t, tc.env, "UPGRADE_WAIT_SECONDS=1", "INSTALLERS=hcloud="+installer)

			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			assert.Equal(t, 1, exit.ExitCode())
			assert.Len(t, upgrades(c.calls(t)), 1, "the zone's second node upgraded after the first failed")
			assert.Contains(t, out, tc.want)
			testutil.Golden(t, filepath.Join("testdata", "upgrade-stop", strings.ReplaceAll(tc.name, " ", "-")+".log"), []byte(out))
		})
	}
}

func TestJob_UpgradesThroughAnInstallerOnARegistryWithAPortByItsDigestAloneAndThroughOneWithNoDigestAsPinned(t *testing.T) {
	c := newCluster(t, "poc-cp1:10.0.0.4:control:fsn1 poc-worker1:10.0.1.4:worker:fsn1:metal", "poc-cp1", "poc-worker1")
	c.runningTalos(t, "v1.13.4", "poc-cp1", "poc-worker1")

	out, err := c.run(t, "INSTALLERS=hcloud=registry.local:5000/installer:v1.14.7@sha256:"+strings.Repeat("5", 64)+" metal=registry.local:5000/installer:v1.14.7")

	require.NoError(t, err, out)
	assert.Equal(t, []string{"talosctl -n 10.0.0.4 upgrade --image registry.local:5000/installer@sha256:" + strings.Repeat("5", 64) + " --wait=false",
		"talosctl -n 10.0.1.4 upgrade --image registry.local:5000/installer:v1.14.7 --wait=false"}, upgrades(c.calls(t)))
}

func TestJob_LeavesANodeOfItsZoneAlreadyAtTheReleaseAndThePinnedTalosAsItIs(t *testing.T) {
	c := newCluster(t, "poc-cp1:10.0.0.4:control:fsn1 poc-cp2:10.0.0.5:control:nbg1", "poc-cp1")
	c.runningTalos(t, "v1.13.4", "poc-cp2")

	out, err := c.run(t)

	require.NoError(t, err, out)
	assert.Equal(t, []string{"kubectl get nodes -o json"}, c.calls(t), "the zone's one node runs both, and the behind node is of another zone")
}

func TestJob_StopsAZoneNoNodeCarriesNamingTheZoneAndChangesNoNode(t *testing.T) {
	c := newCluster(t, "poc-cp1:10.0.0.4:control:nbg1 poc-cp2:10.0.0.5:control:hel1")
	c.runningTalos(t, "v1.13.4", "poc-cp1", "poc-cp2")

	out, err := c.run(t)

	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, out)
	assert.Equal(t, 1, exit.ExitCode())
	assert.Equal(t, []string{"kubectl get nodes -o json"}, c.calls(t), "a node changed although none carries the zone")
	assert.Contains(t, out, "no node carries topology.kubernetes.io/zone=fsn1")
}

func TestJob_StopsTheZoneAtANodeWhoseTalosReleaseCannotBeReadAndUpgradesNoNode(t *testing.T) {
	c := newCluster(t, "poc-cp1:10.0.0.4:control:fsn1 poc-cp2:10.0.0.5:control:fsn1", "poc-cp1", "poc-cp2")
	c.runningTalos(t, "v1.13.4", "poc-cp1", "poc-cp2")

	out, err := c.run(t, "FAKE_FAIL=get node/poc-cp1 -o jsonpath={.status.nodeInfo.osImage}")

	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, out)
	assert.Equal(t, 1, exit.ExitCode())
	assert.Empty(t, upgrades(c.calls(t)), "a node whose Talos release could not be read was upgraded")
	assert.Contains(t, out, `reading the Talos release of poc-cp1 failed with exit status 1, so its Talos stays as it is. kubectl said: "error: the server is currently unable to handle the request"`)
}

func TestJob_StopsTheZoneAtANodeThatDoesNotReadReadyAfterItsUpgradeAndUpgradesNoOtherNode(t *testing.T) {
	c := newCluster(t, "poc-cp1:10.0.0.4:control:fsn1 poc-cp2:10.0.0.5:control:fsn1", "poc-cp1", "poc-cp2")
	c.runningTalos(t, "v1.13.4", "poc-cp1", "poc-cp2")

	out, err := c.run(t, "FAKE_DOWN_AFTER_UPGRADE=poc-cp1")

	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, out)
	assert.Equal(t, 1, exit.ExitCode())
	assert.Len(t, upgrades(c.calls(t)), 1, "the zone's second node upgraded after the first did not read Ready")
	assert.Contains(t, out, "poc-cp1 does not read Ready within 5s of naming "+release+" on Talos "+tools.Pin("TALOS_VERSION"))
}

// budgets are OpenBao's budget, which allows a disruption while its three members serve, two its controller has not
// yet observed, of which strict never allows a disruption once read, one that never allows a disruption, which no
// drain can keep, and one that covers no pod.
const budgets = "FAKE_BUDGETS=openbao/openbao:3:2 argocd/fresh:2:1:0 argocd/strict:1:1:0 kube-system/single:1:1 default/empty:0:0"

func TestJob_WaitsBeforeEachNodeForEveryDisruptionBudgetThatCanAllowADisruptionToAllowOne(t *testing.T) {
	c := newCluster(t, threeNodes)

	out, err := c.run(t, budgets)

	require.NoError(t, err, out)
	calls := c.calls(t)
	all := strings.Join(calls, "\n")
	first := slices.IndexFunc(calls, func(call string) bool { return strings.Contains(call, "apply-config") })
	require.Positive(t, first, "a node changes")
	for _, budget := range []string{"pdb/fresh", "pdb/strict"} {
		assert.True(t, slices.ContainsFunc(calls[:first], func(call string) bool {
			return strings.Contains(call, "wait --for=jsonpath={.status.observedGeneration}=1 ") && strings.Contains(call, budget)
		}), "the first node waits for the controller to read %s", budget)
	}
	assert.NotContains(t, all, "DisruptionAllowed --timeout=0s", "each wait is given the time left")
	assert.NotRegexp(t, `DisruptionAllowed .*pdb/strict`, all, "a budget read as never allowing a disruption is not waited on to allow one")
	waited, changed := map[string]bool{}, 0
	for _, call := range calls {
		for _, budget := range []string{"pdb/openbao", "pdb/fresh"} {
			if strings.Contains(call, "wait --for=condition=DisruptionAllowed") && strings.Contains(call, budget) {
				waited[budget] = true
			}
		}
		if strings.Contains(call, "apply-config") {
			changed++
			assert.Equal(t, map[string]bool{"pdb/openbao": true, "pdb/fresh": true}, waited, "the budgets read before the node of %s changes", call)
			waited = map[string]bool{}
		}
	}
	assert.Equal(t, 3, changed, "every node of the zone takes the release")
	assert.NotContains(t, all, "pdb/single", "a budget that never allows a disruption is not waited on")
	assert.NotContains(t, all, "pdb/empty", "a budget that covers no pod is not waited on")
	for _, budget := range []string{"kube-system/single", "argocd/strict"} {
		assert.Equal(t, 3, strings.Count(out, "the disruption budget "+budget+" never allows a disruption, so the drain before poc-"),
			"each node's log names %s, which the drain evicts past", budget)
	}
	assert.NotContains(t, out, "default/empty", "a budget that covers no pod keeps no pod a drain evicts")
}

func TestJob_ChecksEachDisruptionBudgetOnceWhenTheTimeForTheBudgetsIsSpentAndTakesADeletedBudgetAsGuardingNothing(t *testing.T) {
	t.Run("spent", func(t *testing.T) {
		c := newCluster(t, threeNodes)

		out, err := c.run(t, budgets, "UPGRADE_WAIT_SECONDS=0")

		require.NoError(t, err, out)
		assert.Len(t, applies(c.calls(t)), 3, "budgets that allow a disruption pass a check made once the time is spent")
		assert.Contains(t, strings.Join(c.calls(t), "\n"), "DisruptionAllowed --timeout=0s -n openbao pdb/openbao")
	})
	t.Run("deleted", func(t *testing.T) {
		c := newCluster(t, threeNodes)

		out, err := c.run(t, budgets, "FAKE_BUDGET_HELD=openbao/openbao", "FAKE_BUDGET_GONE=openbao/openbao")

		require.NoError(t, err, out)
		assert.Len(t, applies(c.calls(t)), 3, "a budget deleted before its wait holds no node")
	})
}

func TestJob_StopsTheZoneAtADisruptionBudgetThatAllowsNoDisruptionAgainOrBudgetsThatCannotBeListedAndChangesNoOtherNode(t *testing.T) {
	t.Run("held", func(t *testing.T) {
		c := newCluster(t, threeNodes)

		out, err := c.run(t, budgets, "FAKE_BUDGET_HELD=openbao/openbao")

		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, out)
		assert.Equal(t, 1, exit.ExitCode())
		assert.Contains(t, out, "the disruption budget openbao/openbao allows no disruption within ")
		assert.Contains(t, out, "error: timed out waiting for the condition on poddisruptionbudgets/openbao, so poc-cp2 keeps its configuration and its Talos",
			"the stop quotes what kubectl answered")
		changed := applies(c.calls(t))
		require.Len(t, changed, 1, "only the zone's first node changes")
		assert.Contains(t, changed[0], "10.0.0.4", "the first control-plane node changes before the budget holds")
	})
	t.Run("unlisted", func(t *testing.T) {
		c := newCluster(t, threeNodes)

		out, err := c.run(t, budgets, "FAKE_FAIL=get poddisruptionbudgets -A -o json")

		require.Error(t, err, out)
		assert.Contains(t, out, `listing the disruption budgets failed with exit status 1, so poc-cp1 keeps its configuration and its Talos. kubectl said: "error: the server is currently unable to handle the request"`)
		assert.Empty(t, applies(c.calls(t)), "no node changes")
	})
	t.Run("unread", func(t *testing.T) {
		c := newCluster(t, threeNodes)

		out, err := c.run(t, budgets, "FAKE_BUDGET_UNREAD=argocd/fresh")

		require.Error(t, err, out)
		assert.Contains(t, out, "the disruption budget argocd/fresh is not read by its controller within ")
		assert.Contains(t, out, "so poc-cp1 keeps its configuration and its Talos")
		assert.Empty(t, applies(c.calls(t)), "no node changes")
	})
}
