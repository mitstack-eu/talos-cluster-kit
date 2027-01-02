package report_test

// The node report sets the one-day TTL on its own CronJob's finished Jobs that lack it, once its report is posted.

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const ttlPatch = `kubectl patch jobs.batch --namespace mitstack-node --type merge --patch {"spec":{"ttlSecondsAfterFinished":86400}}`

// withJobs is the workload read's answer with each Job of jobs, a jq array, added to the fixture's items.
func withJobs(jobs string) string {
	return `jq --argjson jobs '` + jobs + `' '.items += $jobs' testdata/workloads.json`
}

// reportJob is a Job of the CronJob owner in namespace, with conditions and spec as jq objects.
func reportJob(namespace, name, owner, conditions, spec string) string {
	return `{"kind": "Job", "apiVersion": "batch/v1", "metadata": {"namespace": "` + namespace + `", "name": "` + name +
		`", "ownerReferences": [{"apiVersion": "batch/v1", "kind": "CronJob", "name": "` + owner + `", "controller": true}]}, "spec": ` +
		spec + `, "status": {"conditions": ` + conditions + `}}`
}

const (
	failedRun   = `[{"type": "FailureTarget", "status": "True"}, {"type": "Failed", "status": "True"}]`
	completeRun = `[{"type": "SuccessCriteriaMet", "status": "True"}, {"type": "Complete", "status": "True"}]`
	runningRun  = `[]`
	noTTL       = `{"backoffLimit": 0}`
)

// requireRunEnd asserts that a run whose workload read failed ended non-zero naming the Jobs it could not read, once
// its report was posted, and that any other run ended zero.
func requireRunEnd(t *testing.T, workloadReadFailed bool, out string, err error) {
	t.Helper()
	if !workloadReadFailed {
		require.NoError(t, err, out)
		return
	}
	require.Error(t, err, "a run that could not list its Jobs passed:\n%s", out)
	assert.Contains(t, out, "report: could not read the Jobs of mitstack-node-report in mitstack-node, so none gained the one-day TTL: ")
}

func TestReport_SetsTheDayLongTTLOnItsOwnCronJobsFinishedJobsThatLackOneAndOnNoOtherJob(t *testing.T) {
	for _, tc := range []struct {
		name, jobs string
		calls      []string
	}{
		{"no Job of its own lacks a TTL, so the run neither asks nor writes", `[]`, nil},
		{"its own failed and complete Jobs without a TTL, beside Jobs it leaves alone", "[" +
			reportJob("mitstack-node", "mitstack-node-report-old-failed", "mitstack-node-report", failedRun, noTTL) + "," +
			reportJob("mitstack-node", "mitstack-node-report-old-complete", "mitstack-node-report", completeRun, noTTL) + "," +
			reportJob("mitstack-node", "mitstack-node-report-running", "mitstack-node-report", runningRun, noTTL) + "," +
			reportJob("mitstack-node", "mitstack-node-report-with-ttl", "mitstack-node-report", failedRun, `{"ttlSecondsAfterFinished": 86400}`) + "," +
			reportJob("mitstack-node", "mitstack-mesh-probe-old", "mitstack-mesh-probe", failedRun, noTTL) + "," +
			reportJob("app-shop", "mitstack-node-report-elsewhere", "mitstack-node-report", failedRun, noTTL) + "," +
			reportJob("mitstack-node", "mitstack-node-report-not-failed", "mitstack-node-report", `[{"type": "Failed", "status": "False"}]`, noTTL) + "]",
			[]string{"kubectl " + selfCheck, ttlPatch + " mitstack-node-report-old-failed mitstack-node-report-old-complete"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tools, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{
				workloadsRead: withJobs(tc.jobs), "patch jobs.batch": "echo patched"})})

			require.NoError(t, err, out)
			assert.Equal(t, 1, posted.posts, "the report the platform took")
			assert.Equal(t, tc.calls, ttlStepCalls(t, tools), "the run asks once whether it may patch, then sets the TTL on its own "+
				"finished Jobs alone, in one call")
			assert.Equal(t, 1, strings.Count(strings.Join(tools.Calls(t), "\n"), "kubectl "+workloadsRead),
				"the run lists Jobs once, in the workload read its report already makes")
		})
	}
}

// ttlStepCalls are the calls of the run's TTL step in the order it made them: its question and its patch.
func ttlStepCalls(t *testing.T, tools *testutil.Tools) []string {
	t.Helper()
	var calls []string
	for _, call := range tools.Calls(t) {
		if call == "kubectl "+selfCheck || strings.HasPrefix(call, "kubectl patch jobs.batch") {
			calls = append(calls, call)
		}
	}
	return calls
}

func TestReport_PostsItsReportAndLeavesItsFinishedJobsToALaterRunWhileItMayNotYetPatchThem(t *testing.T) {
	jobs := "[" + reportJob("mitstack-node", "mitstack-node-report-old-failed", "mitstack-node-report", failedRun, noTTL) + "," +
		reportJob("mitstack-node", "mitstack-node-report-old-complete", "mitstack-node-report", completeRun, noTTL) + "]"
	for _, answer := range []string{"no", "no - RBAC: role.rbac.authorization.k8s.io \"mitstack-node-report-finished-jobs\" not found"} {
		t.Run(answer, func(t *testing.T) {
			tools, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{workloadsRead: withJobs(jobs),
				selfCheck: "echo '" + answer + "'; exit 1", "patch jobs.batch": "echo patched"})})

			require.NoError(t, err, "a run whose right has not arrived ends as its own work ended:\n%s", out)
			assert.Equal(t, 1, posted.posts, "the report the platform took")
			assert.Equal(t, []string{"kubectl " + selfCheck}, ttlStepCalls(t, tools), "the run asks, then patches no Job")
			assert.Contains(t, out, "report: this run may not yet patch the Jobs in mitstack-node, so mitstack-node-report-old-failed "+
				"mitstack-node-report-old-complete gain the one-day TTL on a later run\n")
		})
	}
}

func TestReport_PostsItsReportThenEndsNonZeroWhenItCannotAskWhetherItMayPatchItsJobs(t *testing.T) {
	jobs := "[" + reportJob("mitstack-node", "mitstack-node-report-old-failed", "mitstack-node-report", failedRun, noTTL) + "]"
	for _, tc := range []struct{ name, answer, want string }{
		{"an API server that refuses the account's token", `echo 'error: You must be logged in to the server (Unauthorized)' >&2; exit 1`,
			"error: You must be logged in to the server (Unauthorized)"},
		{"an answer that is neither yes nor no", `echo maybe`, "maybe"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tools, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{workloadsRead: withJobs(jobs),
				selfCheck: tc.answer, "patch jobs.batch": "echo patched"})})

			require.Error(t, err, "a run that could not ask about its right passed:\n%s", out)
			assert.Equal(t, 1, posted.posts, "the report, posted before the TTL step")
			assert.Equal(t, []string{"kubectl " + selfCheck}, ttlStepCalls(t, tools), "the run asks, then patches no Job")
			assert.Contains(t, out, "report: could not ask whether this run may patch the Jobs in mitstack-node, so none gained the one-day TTL: "+
				tc.want)
		})
	}
}

func TestReport_PostsItsReportThenEndsNonZeroNamingTheJobsWhenTheTTLPatchIsRefused(t *testing.T) {
	jobs := "[" + reportJob("mitstack-node", "mitstack-node-report-old-failed", "mitstack-node-report", failedRun, noTTL) + "]"

	tools, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{workloadsRead: withJobs(jobs),
		"patch jobs.batch": `echo 'Error from server (Forbidden): jobs.batch "mitstack-node-report-old-failed" is forbidden' >&2; exit 1`})})

	require.Error(t, err, "a run whose TTL patch was refused passed:\n%s", out)
	assert.Equal(t, 1, posted.posts, "the report, posted before the TTL step")
	assert.Equal(t, []string{"kubectl " + selfCheck, ttlPatch + " mitstack-node-report-old-failed"}, ttlStepCalls(t, tools),
		"the API server answered yes before it refused the patch")
	assert.Contains(t, out, "report: could not set the one-day TTL on mitstack-node-report-old-failed in mitstack-node: "+
		`Error from server (Forbidden): jobs.batch "mitstack-node-report-old-failed" is forbidden`)
}

func TestReport_PostsItsReportThenEndsNonZeroWhenTheWorkloadReadItFindsItsJobsInFailed(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(workloadsRead, `echo 'Error from server (Forbidden): jobs.batch is forbidden' >&2; exit 1`))

	require.Error(t, err, "a run that could not list its Jobs passed:\n%s", out)
	assert.Equal(t, 1, posted.posts, "the report, which names the failed read")
	assert.Contains(t, out, "report: could not read the Jobs of mitstack-node-report in mitstack-node, so none gained the one-day TTL: "+
		"Error from server (Forbidden): jobs.batch is forbidden")
}

func TestReport_EndsWithinItsBudgetWhenACallOfItsTTLStepHangsAfterALatePost(t *testing.T) {
	// With reads limited to a second each the budget is 9*(1+5) + 5+5 + 20 = 84 seconds. Eight posts closed unanswered
	// put the post's answer about 40 seconds in, and the TTL step, which starts only with 20 seconds left for its question
	// and its patch, each cut off after 5 seconds and a 5-second grace, must end before the budget does.
	const budget = 84 * time.Second
	jobs := "[" + reportJob("mitstack-node", "mitstack-node-report-old-failed", "mitstack-node-report", failedRun, noTTL) + "]"
	for _, tc := range []struct{ name, hangs, want string }{
		{"the question", selfCheck, "report: could not ask whether this run may patch the Jobs in mitstack-node, so none gained the one-day TTL: " +
			"the call ran out of its 5 seconds"},
		{"the patch", "patch jobs.batch", "report: could not set the one-day TTL on mitstack-node-report-old-failed in mitstack-node: " +
			"the call ran out of its 5 seconds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			start := time.Now()

			_, posted, out, err := runReportClosing(t, 8, map[string]string{"kubectl": kubectlAnswering(map[string]string{workloadsRead: withJobs(jobs),
				"patch jobs.batch": "echo patched", tc.hangs: "exec sleep 120"})}, "REPORT_READ_SECONDS=1")

			took := time.Since(start)
			require.Error(t, err, "a run whose %s never answered passed:\n%s", tc.name, out)
			assert.Equal(t, 1, posted.posts, "the report the platform took")
			assert.Contains(t, out, tc.want)
			assert.Less(t, took, budget, "the run's time, which ends within the budget its reads, its post and the TTL step share")
		})
	}
}
