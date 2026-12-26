package pools_test

// A worker's Jobs drain it under its pods' disruption budgets, naming the budget that holds one, and remove its Node
// object once they have released each claim on a local volume of it.

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const worker = "shop-cloud-worker-fsn1-1"

// fakeKubectl drains with FAKE_DRAIN_EXIT and answers each read from testdata, a claim's uid as a new claim of its name has.
const fakeKubectl = `
case "$*" in
  drain*) exit "${FAKE_DRAIN_EXIT:-0}" ;;
  "get job"*) printf '%s' "${FAKE_FAILED:-}"; exit "${FAKE_JOB_EXIT:-0}" ;;
  "get pods -A"*) cat "${FAKE_PODS:-testdata/pods.json}" ;;
  "get pods -n"*) cat testdata/claim-pods.json ;;
  "get pv "*) cat testdata/volumes.json ;;
  "get pvc data-db-0"*) printf uid-of-data-db-0 ;;
  "get pvc cache-0"*) printf uid-of-cache-0 ;;
  "get node "*) printf '%s' "${FAKE_NODE:-}" ;;
  "delete --raw"*) cat ;;
esac
`

// fakeCurl answers a dry-run eviction of the pod FAKE_HELD names as the API does one a disruption budget refuses.
const fakeCurl = `
if [ -n "${FAKE_ANSWER:-}" ]; then
  printf '%s' "$FAKE_ANSWER"
elif [ "${*: -1}" = "https://10.96.0.1:443/api/v1/namespaces/shop/pods/${FAKE_HELD:-}/eviction?dryRun=All" ]; then
  cat testdata/eviction-429.json
else
  printf '{"kind":"Status","status":"Success","code":201}'
fi
`

// runWorkerJob runs step's container as the kubelet would on node, with fake settings such as the Job's failed attempts.
func runWorkerJob(t *testing.T, step, node string, fakes ...string) (string, []string, error) {
	t.Helper()
	rendered, err := pools.RenderWorkerJob(step, "fsn1-1", worker)
	require.NoError(t, err)
	return runJob(t, rendered, node, fakes...)
}

func runIdleDrain(t *testing.T, node string, fakes ...string) (string, []string, error) {
	t.Helper()
	rendered, err := pools.RenderIdleDrainJob("fsn1-1", worker)
	require.NoError(t, err)
	return runJob(t, rendered, node, fakes...)
}

func runJob(t *testing.T, rendered []byte, node string, fakes ...string) (string, []string, error) {
	t.Helper()
	jobs := testutil.Kind(testutil.Documents(t, rendered), "Job")
	require.Len(t, jobs, 1)
	container := testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0")
	tools := testutil.NewTools(t, map[string]string{"kubectl": fakeKubectl, "curl": fakeCurl})
	tools.AddImageJq(t)
	account := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(account, "token"), []byte("token-of-the-job"), 0o600))
	out, err := tools.RunContainer(t, container, append([]string{"NODE_NAME=" + node, "JOB_NAMESPACE=mitstack-node", "SERVICE_ACCOUNT_DIR=" + account,
		"KUBERNETES_SERVICE_HOST=10.96.0.1", "KUBERNETES_SERVICE_PORT=443"}, fakes...)...)
	return out, tools.Calls(t), err
}

func TestWorkerJob_DrainsTheNodeUnderItsPodsDisruptionBudgets(t *testing.T) {
	out, calls, err := runWorkerJob(t, pools.DrainStep, "shop-node-hel1")

	require.NoError(t, err, out)
	assert.Equal(t, []string{"kubectl drain " + worker + " --ignore-daemonsets --delete-emptydir-data --force --timeout=600s"}, calls)
}

func TestWorkerJob_ADrainADisruptionBudgetHoldsFailsNamingTheBudgetAndUncordonsOnlyOnItsLastAttempt(t *testing.T) {
	for name, tc := range map[string]struct {
		failed, jobExit string
		uncordons       bool
	}{
		"its first attempt":                           {"", "0", false},
		"an attempt before last":                      {"4", "0", false},
		"its last attempt":                            {"5", "0", true},
		"an attempt that cannot read its Job's count": {"", "1", true},
	} {
		t.Run(name, func(t *testing.T) {
			out, calls, err := runWorkerJob(t, pools.DrainStep, "shop-node-hel1", "FAKE_DRAIN_EXIT=1", "FAKE_FAILED="+tc.failed,
				"FAKE_JOB_EXIT="+tc.jobExit, "FAKE_HELD=web-0")

			require.Error(t, err, "the drain of a node whose pod a budget holds")
			lines := strings.Split(strings.TrimSpace(out), "\n")
			assert.Equal(t, "drain: pod shop/web-0 waits on a disruption budget in namespace shop: The disruption budget web needs 1 healthy pods and has 1 currently",
				lines[len(lines)-1], "the Job's last words, which its failed pod's message keeps")
			assert.Contains(t, strings.Join(calls, "\n"), "Authorization: Bearer token-of-the-job", "the dry-run eviction's credential")
			assert.Equal(t, tc.uncordons, slices.Contains(calls, "kubectl uncordon "+worker), "the node given back to the scheduler: %v", calls)
		})
	}
}

func TestWorkerJob_ADrainWhoseDryRunEvictionTheAPIRefusesFailsNamingTheAPIsAnswer(t *testing.T) {
	out, _, err := runWorkerJob(t, pools.DrainStep, "shop-node-hel1", "FAKE_DRAIN_EXIT=1",
		`FAKE_ANSWER={"kind":"Status","status":"Failure","reason":"Forbidden","message":"pods/eviction is forbidden","code":403}`)

	require.Error(t, err, "the drain whose dry-run eviction the API refuses")
	assert.Contains(t, out, "403", "the Job's last words")
	assert.NotContains(t, out, "no disruption budget refuses", "the Job's last words")
}

func TestWorkerJob_AnIdleDrainUncordonsTheNodeAndFailsNamingEachPodThatIsNotTheClustersOwnWithoutEvictingIt(t *testing.T) {
	out, calls, err := runIdleDrain(t, "shop-node-hel1", "FAKE_PODS=testdata/busy-pods.json")

	require.Error(t, err, "the idle drain of a node that runs an app's pod")
	assert.Contains(t, out, "shop/web-0", "the Job's last words name the pod that keeps the node")
	assert.Contains(t, out, "shop/agent-0", "a pod a DaemonSet owns but does not control is no pod of the cluster's own, as the node report reads it")
	assert.NotContains(t, out, "kube-system/cilium-x7k2q", "the Job's last words name no DaemonSet's pod")
	assert.NotContains(t, out, "ci/done-1", "the Job's last words name no finished pod")
	assert.Equal(t, []string{"kubectl cordon " + worker, "kubectl uncordon " + worker}, withoutReads(calls),
		"an idle drain cordons the node first and gives it back with no eviction")
}

func TestWorkerJob_AnIdleDrainThatCannotReadTheNodesPodsUncordonsItAndFails(t *testing.T) {
	out, calls, err := runIdleDrain(t, "shop-node-hel1", "FAKE_PODS=testdata/no-such-file.json")

	require.Error(t, err, "the idle drain whose read of the node's pods fails")
	assert.Equal(t, []string{"kubectl cordon " + worker, "kubectl uncordon " + worker}, withoutReads(calls),
		"an idle drain gives the node back when it cannot tell whether a pod runs there: %s", out)
}

func TestWorkerJob_AnIdleDrainDrainsANodeThatRunsOnlyTheClustersOwnPodsAndFinishedOnes(t *testing.T) {
	out, calls, err := runIdleDrain(t, "shop-node-hel1", "FAKE_PODS=testdata/idle-pods.json")

	require.NoError(t, err, out)
	assert.Equal(t, []string{"kubectl cordon " + worker, "kubectl drain " + worker + " --ignore-daemonsets --delete-emptydir-data --force --timeout=600s"},
		withoutReads(calls), "an idle drain cordons the node before it reads the pods, then drains it")
}

func withoutReads(calls []string) []string {
	return slices.DeleteFunc(calls, func(call string) bool { return strings.HasPrefix(call, "kubectl get ") })
}

func TestWorkerJob_RemoveNodeReleasesEachClaimOnALocalVolumeOfTheListedWorkerAndDeletesItsNodeObjectAloneByItsUID(t *testing.T) {
	released := []string{"kubectl delete pvc data-db-0 -n shop --wait=false", "kubectl delete pod db-0 -n shop --wait=false"}
	deleted := append(slices.Clone(released), "kubectl delete --raw /api/v1/nodes/"+worker+" -f -")
	leftAlone := []string{}
	// Each node is its uid, its creation and its kubelet's last heartbeat, as the Job reads them.
	for name, tc := range map[string]struct {
		node  string
		calls []string
	}{
		"a worker whose kubelet last reported before it was listed off":                        {"uid-1 2026-11-01T08:00:00Z 2026-11-05T11:59:00Z", deleted},
		"a worker whose kubelet last reported in the second it was listed off":                 {"uid-1 2026-11-01T08:00:00Z 2026-11-05T12:00:00Z", deleted},
		"a worker its kubelet registered again before it was listed off":                       {"uid-1 2026-11-05T11:58:00Z 2026-11-05T11:58:00Z", deleted},
		"a worker whose Node object holds no heartbeat":                                        {"uid-1 2026-11-01T08:00:00Z ", deleted},
		"a worker whose Node object is gone":                                                   {"", released},
		"a successor that registered since":                                                    {"uid-2 2026-11-05T12:01:00Z 2026-11-05T12:09:00Z", leftAlone},
		"a successor that registered since and holds no heartbeat":                             {"uid-2 2026-11-05T12:01:00Z ", leftAlone},
		"a successor whose kubelet took the Node object of the worker before it over":          {"uid-1 2026-11-01T08:00:00Z 2026-11-05T12:01:00Z", leftAlone},
		"a successor whose kubelet reported one second after the worker before was listed off": {"uid-1 2026-11-01T08:00:00Z 2026-11-05T12:00:01Z", leftAlone},
	} {
		t.Run(name, func(t *testing.T) {
			out, calls, err := runWorkerJob(t, pools.RemoveNodeStep, "shop-node-hel1", "LISTED_AT=2026-11-05T12:00:00Z", "FAKE_NODE="+tc.node)

			require.NoError(t, err, out)
			assert.Equal(t, tc.calls, withoutReads(calls),
				"the claim on another node's volume, a claim made anew under a released one's name and a network volume's are kept")
			if slices.Equal(tc.calls, deleted) {
				assert.Contains(t, out, `"preconditions":{"uid":"uid-1"}`, "what the deletion of the Node object holds to")
			}
		})
	}
}

func TestWorkerJob_RefusesToActOnTheNodeItRunsOn(t *testing.T) {
	for _, step := range []string{pools.DrainStep, pools.RemoveNodeStep} {
		out, calls, err := runWorkerJob(t, step, worker)

		require.Error(t, err, "the %s Job on the node it acts on", step)
		assert.Contains(t, out, "runs on "+worker, "the %s Job's refusal", step)
		assert.Empty(t, calls, "the %s Job's calls", step)
	}
}

func TestWorkerJob_GrantsEachStepOnlyItsOneNodeAndCountsTheAttemptsItsJobGets(t *testing.T) {
	for step, verbs := range map[string][]any{pools.DrainStep: {"get", "patch"}, pools.RemoveNodeStep: {"get", "delete"}} {
		rendered, err := pools.RenderWorkerJob(step, "fsn1-1", worker)
		require.NoError(t, err)
		docs := testutil.Documents(t, rendered)

		roles, jobs := testutil.Kind(docs, "ClusterRole"), testutil.Kind(docs, "Job")
		require.Len(t, roles, 1)
		require.Len(t, jobs, 1)
		nodes := testutil.Field(t, roles[0], "rules", "0")
		assert.Equal(t, []any{"nodes"}, testutil.Field(t, nodes, "resources"), "the %s Job's first rule", step)
		assert.Equal(t, []any{worker}, testutil.Field(t, nodes, "resourceNames"), "the nodes the %s Job may change", step)
		assert.Equal(t, verbs, testutil.Field(t, nodes, "verbs"), "what the %s Job may do to its node", step)
		assert.Equal(t, "mitstack-"+step+"-fsn1-1", testutil.Field(t, jobs[0], "metadata", "name"), "the %s Job's name", step)
		env := testutil.ContainerEnv(t, testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0"))
		assert.Equal(t, fmt.Sprint(testutil.Field(t, jobs[0], "spec", "backoffLimit").(int)+1), env["ATTEMPTS"], "the attempts the %s Job's script counts", step)
	}
}

func TestWorkerJob_EachStepRunsOnASoleControlPlaneNodeARolloutLeftCordonedSinceTheRolloutWaitsOnTheReplacement(t *testing.T) {
	for _, step := range []string{pools.DrainStep, pools.RemoveNodeStep} {
		rendered, err := pools.RenderWorkerJob(step, "fsn1-1", worker)
		require.NoError(t, err)

		jobs := testutil.Kind(testutil.Documents(t, rendered), "Job")

		require.Len(t, jobs, 1)
		assert.Contains(t, testutil.Field(t, jobs[0], "spec", "template", "spec", "tolerations"),
			map[string]any{"key": "node.kubernetes.io/unschedulable", "operator": "Exists", "effect": "NoSchedule"}, "the %s Job's tolerations", step)
	}
}

func TestWorkerJob_EachStepCountsNoRetryForAPodTheRebootOfADrainedControlPlaneNodeEnds(t *testing.T) {
	for _, step := range []string{pools.DrainStep, pools.RemoveNodeStep} {
		rendered, err := pools.RenderWorkerJob(step, "fsn1-1", worker)
		require.NoError(t, err)

		jobs := testutil.Kind(testutil.Documents(t, rendered), "Job")

		require.Len(t, jobs, 1)
		assert.Contains(t, testutil.Field(t, jobs[0], "spec", "podFailurePolicy", "rules"),
			map[string]any{"action": "Ignore", "onPodConditions": []any{map[string]any{"type": "DisruptionTarget"}}},
			"the %s Job's pod failure rules, since its pod may land on a control-plane node a rollout drained and reboots", step)
	}
}
