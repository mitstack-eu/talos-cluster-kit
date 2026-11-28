package report_test

// The report's watcher starts one report a quiet second after a pod no node can take, gathers the pods that arrive
// together into it for ten seconds at most, and runs beside the CronJob as the same pod with the watch argument.

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

var podWatch = "get pods -n " + components.RunnersNamespace + " --watch --output-watch-events -o json"

// podEvent is one event of the pod watch, for a pod in phase that no node can take when waiting, else one scheduled.
func podEvent(t *testing.T, kind, name, phase string, waiting bool) string {
	t.Helper()
	scheduled := map[string]any{"type": "PodScheduled", "status": "True", "lastTransitionTime": "2026-11-28T12:00:00Z"}
	if waiting {
		scheduled = map[string]any{"type": "PodScheduled", "status": "False", "reason": "Unschedulable",
			"lastTransitionTime": "2026-11-28T12:00:00Z", "message": "0/4 nodes are available: 4 Insufficient cpu."}
	}
	event, err := json.Marshal(map[string]any{"type": kind, "object": map[string]any{
		"metadata": map[string]any{"name": name, "namespace": components.RunnersNamespace, "uid": name + "-uid"},
		"status":   map[string]any{"phase": phase, "conditions": []any{scheduled}}}})
	require.NoError(t, err)
	return "printf '%s\\n' '" + string(event) + "'"
}

func pause(d time.Duration) string { return fmt.Sprintf("sleep %.3f", d.Seconds()) }

// stamp appends the time in nanoseconds to the file at path, so a test reads when the stream or a report got there.
func stamp(path string) string { return "date +%s%N >> " + path }

// playedOut is the status the fake pod watch fails with once it has played every watch it was given, which ends the
// watcher and reads as no error.
const playedOut = 99

// watching runs the watcher against a pod watch that plays steps, recording when each report it starts reads the nodes.
func watching(t *testing.T, dir string, steps []string, env ...string) (*postedReport, []time.Time, error) {
	t.Helper()
	return watchingWith(t, dir, nil, [][]string{steps}, env...)
}

// watchingWith is watching with answers in place of the fake kubectl's for the reads they name, playing each of
// watches in turn as the watcher opens the pod watch again.
func watchingWith(t *testing.T, dir string, answers map[string]string, watches [][]string, env ...string) (*postedReport, []time.Time, error) {
	t.Helper()
	started, opened := filepath.Join(dir, "started"), filepath.Join(dir, "opened")
	play := "echo >> " + opened + "\ncase $(wc -l < " + opened + ") in\n"
	for i, steps := range watches {
		play += fmt.Sprintf("%d)\n%s\n;;\n", i+1, strings.Join(steps, "\n"))
	}
	play += fmt.Sprintf("*) exit %d ;;\nesac", playedOut)
	all := map[string]string{podWatch: play, nodesRead: stamp(started) + "\ncat testdata/nodes.json"}
	maps.Copy(all, answers)
	_, posted, out, err := runScript(t, map[string]string{"kubectl": kubectlAnswering(all)}, []string{"watch"},
		append([]string{"RUNNERS_NAMESPACE=" + components.RunnersNamespace}, env...)...)
	t.Log(out)
	if exit := (*exec.ExitError)(nil); errors.As(err, &exit) && exit.ExitCode() == playedOut {
		err = nil
	}
	return posted, stamps(t, started), err
}

// exitStatus is the status the watcher exited with, 0 when it ran without error.
func exitStatus(t *testing.T, err error) int {
	t.Helper()
	var exit *exec.ExitError
	if err != nil {
		require.ErrorAs(t, err, &exit)
		return exit.ExitCode()
	}
	return 0
}

func stamps(t *testing.T, path string) []time.Time {
	t.Helper()
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	var at []time.Time
	for _, line := range strings.Fields(string(data)) {
		ns, err := strconv.ParseInt(line, 10, 64)
		require.NoError(t, err)
		at = append(at, time.Unix(0, ns))
	}
	return at
}

func only(t *testing.T, path string) time.Time {
	t.Helper()
	at := stamps(t, path)
	require.Len(t, at, 1, "the stream's stamps in %s", path)
	return at[0]
}

func TestWatch_StartsOneReportAQuietSecondAfterAPodNoNodeCanTakeAndNoneForTheSamePodAgain(t *testing.T) {
	dir := t.TempDir()
	last := filepath.Join(dir, "last")

	posted, started, err := watching(t, dir, []string{
		podEvent(t, "ADDED", "runner-a", "Pending", true), stamp(last), pause(2500 * time.Millisecond),
		podEvent(t, "MODIFIED", "runner-a", "Pending", true), pause(1500 * time.Millisecond),
	})

	require.NoError(t, err)
	assert.Equal(t, 1, posted.posts, "one report for the pod, and none when the same wait is read again")
	require.Len(t, started, 1, "the reports started")
	assert.WithinRange(t, started[0], only(t, last).Add(time.Second), only(t, last).Add(2*time.Second),
		"the report starts within a second of a quiet second after the pod")
}

func TestWatch_StartsOneReportForTwentyPodsArrivingATenthOfASecondApartAQuietSecondAfterTheLast(t *testing.T) {
	dir := t.TempDir()
	last := filepath.Join(dir, "last")
	var steps []string
	for i := range 20 {
		steps = append(steps, podEvent(t, "ADDED", fmt.Sprintf("runner-%d", i), "Pending", true))
		if i == 19 {
			steps = append(steps, stamp(last))
		}
		steps = append(steps, pause(100*time.Millisecond))
	}

	posted, started, err := watching(t, dir, append(steps, pause(2500*time.Millisecond)))

	require.NoError(t, err)
	assert.Equal(t, 1, posted.posts, "one report for the twenty pods")
	require.Len(t, started, 1, "the reports started")
	assert.WithinRange(t, started[0], only(t, last).Add(time.Second), only(t, last).Add(2*time.Second),
		"the report starts within a second of a quiet second after the twentieth pod")
}

func TestWatch_StartsAReportOnceTheFirstPodHasWaitedTheGatherLimitThoughPodsStillArrive(t *testing.T) {
	dir := t.TempDir()
	first, last := filepath.Join(dir, "first"), filepath.Join(dir, "last")
	steps := []string{stamp(first)}
	for i := range 9 {
		steps = append(steps, podEvent(t, "ADDED", fmt.Sprintf("runner-%d", i), "Pending", true), pause(500*time.Millisecond))
	}

	posted, started, err := watching(t, dir, append(steps, stamp(last), pause(2500*time.Millisecond)), "REPORT_GATHER_MOST_SECONDS=2")

	require.NoError(t, err)
	require.NotEmpty(t, started, "the reports started")
	assert.WithinRange(t, started[0], only(t, first).Add(2*time.Second), only(t, first).Add(3*time.Second),
		"the first report starts once the first pod has waited the gather limit")
	assert.True(t, started[0].Before(only(t, last)), "while pods still arrive")
	assert.GreaterOrEqual(t, posted.posts, 2, "and a later report carries the pods that arrived after it")
}

func TestWatch_StartsNoReportForAPodThatIsScheduledFinishedOrDeleted(t *testing.T) {
	posted, started, err := watching(t, t.TempDir(), []string{
		podEvent(t, "ADDED", "runner-a", "Running", false),
		podEvent(t, "MODIFIED", "runner-b", "Succeeded", true),
		podEvent(t, "DELETED", "runner-c", "Pending", true),
		pause(2 * time.Second),
	})

	require.NoError(t, err)
	assert.Zero(t, posted.posts, "the reports posted")
	assert.Empty(t, started, "the reports started")
}

func TestWatch_PostsThePodsItGatheredWhenThePodWatchFailsAndExitsWithTheWatchsStatus(t *testing.T) {
	posted, started, err := watching(t, t.TempDir(), []string{podEvent(t, "ADDED", "runner-a", "Pending", true), "exit 3"})

	assert.Equal(t, 3, exitStatus(t, err), "the watcher exits as the pod watch did, so its Deployment starts it again")
	assert.Equal(t, 1, posted.posts, "the pod gathered before the watch ended is reported")
	assert.Len(t, started, 1, "the reports started")
}

func TestWatch_OpensThePodWatchAgainWhenItEndsCleanlyAndReportsNoWaitItReportedBefore(t *testing.T) {
	posted, started, err := watchingWith(t, t.TempDir(), nil, [][]string{
		{podEvent(t, "ADDED", "runner-a", "Pending", true), pause(1500 * time.Millisecond)},
		{podEvent(t, "ADDED", "runner-a", "Pending", true), podEvent(t, "ADDED", "runner-b", "Pending", true), pause(1500 * time.Millisecond)},
	})

	require.NoError(t, err, "the watcher exits only once a pod watch fails")
	assert.Equal(t, 2, posted.posts, "one report for runner-a from the first watch, and one for runner-b alone from the second")
	assert.Len(t, started, 2, "the reports started")
}

func TestWatch_ExitsWithTheStatusOfAReportThatFailsSoItsDeploymentStartsItAgainAndListsThePodsAnew(t *testing.T) {
	posted, started, err := watchingWith(t, t.TempDir(), map[string]string{applicationsRead: failedRead}, [][]string{{
		podEvent(t, "ADDED", "runner-a", "Pending", true), pause(2500 * time.Millisecond),
		podEvent(t, "ADDED", "runner-b", "Pending", true), pause(2500 * time.Millisecond),
	}})

	assert.NotZero(t, exitStatus(t, err), "the watcher exits once a report it started fails")
	assert.Equal(t, 1, posted.posts, "the error report the failed report posts, and no report after it")
	assert.Len(t, started, 1, "the reports started")
}

func TestManifests_RunsTheReportWatcherOnlyWithRunnerInputsAsTheReportsOwnPodWithTheWatchArgument(t *testing.T) {
	rendered, err := report.Manifests(runnerReportInputs())
	require.NoError(t, err)
	docs := testutil.Documents(t, rendered)

	watcher := testutil.Named(t, docs, "Deployment", "mitstack-node-report-watch")
	cron := testutil.Named(t, docs, "CronJob", "mitstack-node-report")

	assert.Equal(t, nodeconfig.TalosAPINamespace, testutil.Field(t, watcher, "metadata", "namespace"))
	assert.EqualValues(t, 1, testutil.Field(t, watcher, "spec", "replicas"))
	labels := stringMap(testutil.Field(t, watcher, "spec", "template", "metadata", "labels"))
	assert.Equal(t, "mitstack-node-report", labels["app.kubernetes.io/name"], "the label the report's network policies select")
	assert.Equal(t, labels, stringMap(testutil.Field(t, watcher, "spec", "selector", "matchLabels")))
	assert.NotEqual(t, stringMap(testutil.Field(t, cron, "spec", "jobTemplate", "spec", "template", "metadata", "labels")), labels,
		"the Deployment selects no pod of the CronJob's")

	want := testutil.Field(t, cron, "spec", "jobTemplate", "spec", "template", "spec").(map[string]any)
	want["restartPolicy"] = "Always"
	want["containers"].([]any)[0].(map[string]any)["command"] = []any{"bash", tools.ScriptDir + "/report.sh", "watch"}
	assert.Equal(t, want, testutil.Field(t, watcher, "spec", "template", "spec"),
		"the CronJob's pod, which a Deployment starts again whenever it exits, running the watch")

	assert.Empty(t, testutil.Kind(testutil.Documents(t, manifests(t, reportURL)), "Deployment"), "a cluster that runs no scale set has no watcher")
}

// watcherDeployment is the workload read holding the watcher's Deployment with ready of its pods ready.
func watcherDeployment(ready int) map[string]string {
	list, _ := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": "mitstack-node-report-watch", "namespace": nodeconfig.TalosAPINamespace},
		"spec":     map[string]any{"replicas": 1, "template": map[string]any{"spec": map[string]any{"containers": []any{}}}},
		"status":   map[string]any{"replicas": 1, "readyReplicas": ready}}}})
	return kubectlWith(workloadsRead, "echo '"+string(list)+"'")
}

func TestReport_CarriesWhetherTheWatcherHasAReadyPodAndReadsAMissingDeploymentAsNoneOnAClusterThatRunsOne(t *testing.T) {
	runs := "RUNNERS_NAMESPACE=" + components.RunnersNamespace
	cases := map[string]struct {
		fakes map[string]string
		env   []string
		want  any
	}{
		"a watcher with its pod ready":                           {watcherDeployment(1), []string{runs}, map[string]any{"ready": true}},
		"a watcher with no pod ready":                            {watcherDeployment(0), []string{runs}, map[string]any{"ready": false}},
		"a cluster that runs a watcher whose Deployment is gone": {nil, []string{runs}, map[string]any{"ready": false}},
		"a cluster that has no watcher":                          {nil, nil, nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, posted, out, err := runReport(t, tc.fakes, tc.env...)

			require.NoError(t, err, out)
			assert.Equal(t, tc.want, posted.body["watcher"], "the report's watcher member")
		})
	}
}
