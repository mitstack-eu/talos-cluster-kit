package robotcluster_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
)

const runnersSubscription = "sub_runners0001"

var sweptAt = time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)

// sweepReport is a node report received at, whose runners member lists one entry for each scale set, or which carries
// none when no entry is given.
func sweepReport(t *testing.T, at time.Time, scaleSets ...map[string]any) observe.NodeReport {
	t.Helper()
	if scaleSets == nil {
		return reportOfRunners(t, at, nil)
	}
	return reportOfRunners(t, at, scaleSets)
}

// reportOfRunners is a node report received at carrying runners as its runners member, or none when runners is nil.
func reportOfRunners(t *testing.T, at time.Time, runners any) observe.NodeReport {
	t.Helper()
	body := map[string]any{"subscriptionId": runnersSubscription, "nodes": []any{}}
	if runners != nil {
		body["runners"] = runners
	}
	data, err := json.Marshal(body)
	require.NoError(t, err)
	return observe.NodeReport{ReceivedAt: at, Body: data}
}

// sweepingCluster is a cluster running the runner services runners names, or failing to read them with runnersErr,
// read ten minutes after sweptAt, whose node reports are reports, or the read's err.
func sweepingCluster(runners *components.RunnerInputs, runnersErr error, reports []observe.NodeReport, err error) *robotcluster.Cluster {
	return robotcluster.New(robotcluster.Config{Block: testBlock, Boundary: "test-boundary",
		Runners:     func(contract.Desired) (*components.RunnerInputs, error) { return runners, runnersErr },
		Autoscaler:  true,
		Now:         func() time.Time { return sweptAt.Add(10 * time.Minute) },
		NodeReports: func(context.Context, contract.Desired, string) ([]observe.NodeReport, error) { return reports, err }})
}

// failedReport is the unsigned report the node report posts when one of its reads fails, which names the read and
// carries no runners member.
func failedReport(t *testing.T, at time.Time) observe.NodeReport {
	t.Helper()
	data, err := json.Marshal(map[string]any{"subscriptionId": runnersSubscription, "reportedAt": at.Format(time.RFC3339),
		"error": map[string]any{"read": "kubectl get nodes", "exitStatus": 3, "stderr": "error: the server is gone"}})
	require.NoError(t, err)
	return observe.NodeReport{ReceivedAt: at, Body: data}
}

func refused(name string, id, status int, message string) map[string]any {
	return map[string]any{"name": name, "id": id, "status": status, "message": message}
}

// mediumSweep and largeSweep are entry as the sweep writes it for the medium and the large size's scale set.
func mediumSweep(entry map[string]any) map[string]any { return ofScaleSet(entry, "mitstack-ci-medium") }

func largeSweep(entry map[string]any) map[string]any { return ofScaleSet(entry, "mitstack-ci-large") }

func ofScaleSet(entry map[string]any, scaleSet string) map[string]any {
	entry = maps.Clone(entry)
	entry["scaleSet"] = scaleSet
	return entry
}

func TestCluster_RunnersDegradedNamesEachRunnerTheNewestReportsSweepCouldNotRemoveOrWhyThatIsUnknown(t *testing.T) {
	const left, unproven = robotcluster.CauseRunnersLeft, robotcluster.CauseSweepUnproven
	cleanSweep := map[string]any{"scaleSet": "mitstack-ci", "listed": 3, "removed": []any{"mitstack-ci-runner-tlmgf"}, "unremoved": []any{},
		"busy": []any{}, "deferred": 0, "unlisted": 0}
	refusedSweep := map[string]any{"scaleSet": "mitstack-ci", "listed": 2, "removed": []any{}, "busy": []any{}, "deferred": 0, "unlisted": 0, "unremoved": []any{
		refused("mitstack-ci-runner-tlmgf", 21, 403, "Resource not accessible by integration"),
		refused("mitstack-ci-runner-h5j6k", 22, 500, "Server Error")}}
	busySweep := map[string]any{"scaleSet": "mitstack-ci", "listed": 1, "removed": []any{}, "unremoved": []any{},
		"busy": []any{"mitstack-ci-runner-tlmgf"}, "deferred": 1, "unlisted": 0}
	otherSweep := map[string]any{"scaleSet": "mitstack-ci", "listed": 3, "removed": []any{"mitstack-ci-runner-h5j6k"}, "unremoved": []any{},
		"busy": []any{}, "deferred": 0, "unlisted": 0}
	emptySweep := map[string]any{"scaleSet": "mitstack-ci", "listed": 2, "removed": []any{}, "unremoved": []any{}, "busy": []any{}, "deferred": 0, "unlisted": 0}
	pastPagesSweep := map[string]any{"scaleSet": "mitstack-ci", "listed": 0, "removed": []any{}, "unremoved": []any{}, "busy": []any{}, "deferred": 0, "unlisted": 5}
	mediumRemoved := map[string]any{"scaleSet": "mitstack-ci", "listed": 1, "removed": []any{"mitstack-ci-medium-runner-tlmgf"}, "unremoved": []any{},
		"busy": []any{}, "deferred": 0, "unlisted": 0}
	largeBusy := map[string]any{"scaleSet": "mitstack-ci", "listed": 1, "removed": []any{}, "unremoved": []any{},
		"busy": []any{"mitstack-ci-large-runner-tlmgf"}, "deferred": 1, "unlisted": 0}
	cases := map[string]struct {
		runsNone   bool
		runnersErr error
		reports    []observe.NodeReport
		err        error
		cause      string
		named      []string
	}{
		"each runner whose removal GitHub refused reads degraded naming it, its scale set and GitHub's answer": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, refusedSweep)}, cause: left,
			named: []string{"scale set mitstack-ci: mitstack-ci-runner-tlmgf, mitstack-ci-runner-h5j6k (403 Resource not accessible by integration, 500 Server Error)"}},
		"a sweep that removed every offline runner reads no problem": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, cleanSweep)}},
		"a runner the newest sweep and an older sweep both removed reads degraded naming it, since GitHub listed it again after answering its removal as done": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt.Add(-5*time.Minute), cleanSweep), sweepReport(t, sweptAt, cleanSweep)}, cause: left,
			named: []string{"mitstack-ci-runner-tlmgf", "mitstack-ci", "removal"}},
		"a runner only the newest sweep removed reads no problem, though an older sweep removed another": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt.Add(-5*time.Minute), otherSweep), sweepReport(t, sweptAt, cleanSweep)}},
		"a runner only older sweeps removed reads no problem, since the newest sweep found none to remove": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt.Add(-10*time.Minute), cleanSweep), sweepReport(t, sweptAt.Add(-5*time.Minute), cleanSweep),
				sweepReport(t, sweptAt, emptySweep)}},
		"a later sweep that removed the runner GitHub refused before reads no problem": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, refusedSweep), sweepReport(t, sweptAt.Add(5*time.Minute), cleanSweep)}},
		"a later report whose other read failed carries no sweep, so the problem of the sweep before it still reads degraded": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, pastPagesSweep), failedReport(t, sweptAt.Add(5*time.Minute))}, cause: unproven,
			named: []string{"5 more runners"}},
		"a cluster whose only reports name a failed read reads degraded, since no sweep has reported": {
			reports: []observe.NodeReport{failedReport(t, sweptAt)}, cause: unproven, named: []string{"no node report"}},
		"a sweep that could not read GitHub's runners or the runner pods reads degraded naming why": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, map[string]any{"scaleSet": "mitstack-ci", "unread": "GitHub answered 401 to the runner list: Bad credentials"})},
			cause:   unproven, named: []string{"GitHub answered 401 to the runner list: Bad credentials"}},
		"a sweep that read three pages while GitHub lists more runners reads degraded naming how many it left unread": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, pastPagesSweep)}, cause: unproven, named: []string{"5 more runners", "acme-ci-runners"}},
		"a sweep with a refusal and runners past its pages names both causes and each of the two": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, map[string]any{"scaleSet": "mitstack-ci", "listed": 2, "removed": []any{}, "busy": []any{},
				"deferred": 0, "unlisted": 7, "unremoved": []any{refused("mitstack-ci-runner-tlmgf", 21, 403, "Resource not accessible by integration")}})},
			cause: left, named: []string{"also " + unproven, "7 more runners", "mitstack-ci-runner-tlmgf (403"}},
		"a sweep skipped before the first runner token is leased reads degraded naming why, since no runner registers before it either": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, map[string]any{"scaleSet": "mitstack-ci", "skipped": "no runner token is leased yet"})},
			cause:   unproven, named: []string{"no runner token is leased yet"}},
		"a sweep of another scale set than the one the cluster runs reads degraded naming both": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, map[string]any{"scaleSet": "old-ci", "listed": 0, "removed": []any{}, "unremoved": []any{},
				"busy": []any{}, "deferred": 0, "unlisted": 0})},
			cause: unproven, named: []string{`"old-ci"`, `"mitstack-ci"`}},
		"a sweep that names neither how many runners it listed nor why it listed none reads degraded": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, map[string]any{"scaleSet": "mitstack-ci"})}, cause: unproven, named: []string{"how many runners it listed"}},
		"a report from a kit that sweeps nothing reads degraded, since the cluster runs a scale set": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt)}, cause: unproven, named: []string{"carries no runner sweep"}},
		"a sweep that read each size's scale set and removed every offline runner reads no problem": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, cleanSweep, mediumSweep(emptySweep), largeSweep(emptySweep))}},
		"a medium runner the newest sweep and an older sweep both removed reads degraded naming it and its scale set": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt.Add(-5*time.Minute), emptySweep, mediumSweep(mediumRemoved)),
				sweepReport(t, sweptAt, emptySweep, mediumSweep(mediumRemoved))},
			cause: left, named: []string{"mitstack-ci-medium-runner-tlmgf", "mitstack-ci-medium", "removal"}},
		"a large runner the sweeps half an hour apart both read busy with no pod reads degraded naming it and its scale set": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt.Add(-30*time.Minute), emptySweep, largeSweep(largeBusy)),
				sweepReport(t, sweptAt, emptySweep, largeSweep(largeBusy))},
			cause: left, named: []string{"mitstack-ci-large-runner-tlmgf", "mitstack-ci-large", "busy", "30 minutes"}},
		"a sweep of each size's scale set and of one the cluster does not run reads degraded naming that one": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt, cleanSweep, mediumSweep(emptySweep),
				map[string]any{"scaleSet": "mitstack-ci-huge", "listed": 0, "removed": []any{}, "unremoved": []any{}, "busy": []any{}, "deferred": 0, "unlisted": 0})},
			cause: unproven, named: []string{`"mitstack-ci-huge"`, `"mitstack-ci-large"`}},
		"a report from a kit whose runners member is the small scale set's one object reads as that scale set's sweep": {
			reports: []observe.NodeReport{reportOfRunners(t, sweptAt.Add(-5*time.Minute), cleanSweep), reportOfRunners(t, sweptAt, cleanSweep)},
			cause:   left, named: []string{"mitstack-ci-runner-tlmgf", "removal"}},
		"a cluster that has sent no report yet reads degraded": {cause: unproven, named: []string{"no node report"}},
		"a newest full report older than three report intervals reads degraded naming when it was received": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt.Add(-10*time.Minute), cleanSweep), failedReport(t, sweptAt.Add(5*time.Minute))},
			cause:   unproven, named: []string{"2026-11-23T08:50:00Z"}},
		"a runner the sweeps half an hour apart both read busy with no pod reads degraded naming it": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt.Add(-30*time.Minute), busySweep), sweepReport(t, sweptAt, busySweep)},
			cause:   left, named: []string{"mitstack-ci-runner-tlmgf", "busy", "30 minutes"}},
		"a runner read busy with no pod for less than half an hour reads no problem while GitHub may still end its job": {
			reports: []observe.NodeReport{sweepReport(t, sweptAt.Add(-25*time.Minute), busySweep), sweepReport(t, sweptAt, busySweep)}},
		"node reports that cannot be read read degraded naming the read": {
			err: errors.New("the platform answered 503 for the node reports"), cause: unproven, named: []string{"the platform answered 503 for the node reports"}},
		"a cluster that runs no scale set reads no problem, having nothing to sweep": {runsNone: true},
		"runner services that cannot be read read degraded naming why": {
			runnersErr: errors.New("the request names no runner group"), cause: unproven, named: []string{"the request names no runner group"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			runners := &components.RunnerInputs{Organization: "acme-org", Group: "acme-ci-runners", ScaleSet: "mitstack-ci"}
			if tc.runsNone {
				runners = nil
			}
			cluster := sweepingCluster(runners, tc.runnersErr, tc.reports, tc.err)

			degraded := runnersDegraded(cluster)

			if tc.cause == "" {
				assert.Nil(t, degraded)
				return
			}
			require.NotNil(t, degraded)
			assert.Equal(t, tc.cause, degraded.Cause)
			for _, named := range tc.named {
				assert.Contains(t, degraded.Detail, named)
			}
		})
	}
}

func runnersDegraded(cluster *robotcluster.Cluster) *contract.Degraded {
	return cluster.RunnersDegraded(context.Background(), contract.Desired{Identity: contract.Identity{SubscriptionID: runnersSubscription}})
}

func TestCluster_RunnersDegradedClearsAtTheNextSweepThatRemovesTheRunnerWithNoSubscribe(t *testing.T) {
	sweep := func(removed, unremoved []any) map[string]any {
		return map[string]any{"scaleSet": "mitstack-ci", "listed": 1, "removed": removed, "unremoved": unremoved, "busy": []any{}, "deferred": 0, "unlisted": 0}
	}
	reports := []observe.NodeReport{sweepReport(t, sweptAt, sweep([]any{}, []any{refused("mitstack-ci-runner-tlmgf", 21, 403, "Resource not accessible by integration")}))}
	read := func() *contract.Degraded {
		return runnersDegraded(sweepingCluster(&components.RunnerInputs{ScaleSet: "mitstack-ci"}, nil, reports, nil))
	}

	before := read()
	reports = append(reports, sweepReport(t, sweptAt.Add(5*time.Minute), sweep([]any{"mitstack-ci-runner-tlmgf"}, []any{})))
	after := read()

	require.NotNil(t, before, "after the sweep GitHub refused")
	assert.Contains(t, before.Detail, "mitstack-ci-runner-tlmgf")
	assert.Nil(t, after, "after the next clean sweep, with only a newer node report between the two reads")
}

func TestCluster_RunnersDegradedNamesWhyTheSweepReadNoneOnceThoughEachScaleSetsEntryCarriesIt(t *testing.T) {
	unread := map[string]any{"scaleSet": "mitstack-ci", "unread": "GitHub answered 401 to the runner list: Bad credentials"}
	cluster := sweepingCluster(&components.RunnerInputs{Group: "acme-ci-runners", ScaleSet: "mitstack-ci"}, nil,
		[]observe.NodeReport{sweepReport(t, sweptAt, unread, mediumSweep(unread), largeSweep(unread))}, nil)

	degraded := runnersDegraded(cluster)

	require.NotNil(t, degraded)
	assert.Equal(t, 1, strings.Count(degraded.Detail, "Bad credentials"), degraded.Detail)
}

// The cases share one standing cluster, since each sets anew what its workers run before the report the check reads.
func TestCluster_IsolatesJobsOnlyWhileTheNewestReportReadsEveryWorkerWithCrunOnTheReleasesConfigurationAndNoHold(t *testing.T) {
	t.Parallel()
	e := standingCluster(t, withRunners(isolatingPool))
	worker := e.Plane().Name("worker")
	fresh := e.OrderAsTheAutoscaler("steady-fsn1", e.WorkerImage()).Name
	image, err := e.Plane().WorkerConfigName()
	require.NoError(t, err)
	noCrun := "the worker " + worker + " carries no crun extension"
	for name, tc := range map[string]struct {
		runs    func()
		joining string
		lacks   string
		unknown string
	}{
		"every worker on the release with crun": {runs: func() {}},
		"a Cloud worker fresh from the release's worker image": {runs: func() {
			e.Earlier = map[string]string{fresh: image}
		}},
		"a control-plane node on an earlier release": {runs: func() {
			e.Earlier = map[string]string{e.ByRole(controlplane.RoleNode)[0].Name: earlierRelease}
		}},
		"a worker without crun": {runs: func() { e.WithoutCrun = map[string]bool{worker: true} }, lacks: noCrun},
		"a worker without crun on an earlier release": {runs: func() {
			e.WithoutCrun, e.Earlier = map[string]bool{worker: true}, map[string]string{worker: earlierRelease}
		}, lacks: noCrun},
		"a worker without crun beside one on an earlier release": {runs: func() {
			e.WithoutCrun, e.Earlier = map[string]bool{worker: true}, map[string]string{fresh: earlierRelease}
		}, lacks: noCrun},
		"a worker on an earlier release": {runs: func() { e.Earlier = map[string]string{worker: earlierRelease} },
			unknown: "the worker " + worker + " runs another release's machine configuration"},
		"a worker held back from CI jobs": {runs: func() { e.HeldBack = map[string]bool{worker: true} },
			unknown: "the worker " + worker + " is held back from CI jobs"},
		"a worker that has just joined, before Talos labels it": {runs: func() {}, joining: fresh,
			unknown: "the worker " + fresh + " names no machine configuration yet"},
	} {
		t.Run(name, func(t *testing.T) {
			e.Earlier, e.WithoutCrun, e.HeldBack = nil, nil, nil
			tc.runs()
			e.Now = e.Now.Add(time.Minute)
			report := e.Report()
			for _, node := range report["nodes"].([]map[string]any) {
				if node["name"] == tc.joining {
					node["machineConfig"], node["extensions"] = nil, []string{}
				}
			}
			e.SendReport(report)

			isolates, why, err := e.Cluster.IsolatesJobs(context.Background(), e.Desired())

			if tc.unknown != "" {
				assert.False(t, isolates)
				assert.True(t, robotclustertest.Waiting(err), "a worker not yet proven is unknown, and is never recorded as one that isolates no job: %v", err)
				assert.ErrorContains(t, err, tc.unknown)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.lacks == "", isolates, why)
			assert.Equal(t, tc.lacks, why, "the reason names only the worker known to lack crun")
		})
	}
}

func TestCluster_IsolatesNoJobsWithTheSwitchOffOrNoRunnersWhateverTheNodeReportsSay(t *testing.T) {
	for name, runners := range map[string]*components.RunnerInputs{
		"the switch off": {Group: "acme-ci-runners", ScaleSet: "mitstack-ci"},
		"no runners":     nil,
	} {
		t.Run(name, func(t *testing.T) {
			cluster := sweepingCluster(runners, nil, nil, errors.New("the reports are never read"))

			isolates, why, err := cluster.IsolatesJobs(context.Background(), contract.Desired{Identity: contract.Identity{SubscriptionID: runnersSubscription}})

			require.NoError(t, err)
			assert.False(t, isolates)
			assert.Contains(t, why, "isolates no job")
		})
	}
}

func TestCluster_IsolatesJobsOfAClusterWithNoWorkerAtTheMoment(t *testing.T) {
	idle := observe.NodeReport{ReceivedAt: sweptAt, Body: json.RawMessage(`{"nodes": [{"name": "shop-cp1", "controlPlane": true, "extensions": []}]}`)}
	cluster := sweepingCluster(&components.RunnerInputs{ScaleSet: "mitstack-ci", IsolateJobs: true}, nil, []observe.NodeReport{idle}, nil)

	isolates, why, err := cluster.IsolatesJobs(context.Background(), contract.Desired{Identity: contract.Identity{SubscriptionID: runnersSubscription}})

	require.NoError(t, err)
	assert.True(t, isolates, "each worker the autoscaler orders later boots the image that carries crun: %s", why)
}

func TestCluster_IsolatesJobsWaitsWhileNoFreshReportReadsEachWorkersExtensions(t *testing.T) {
	unlisted := reportOfRunners(t, sweptAt, nil)
	earlierKit := observe.NodeReport{ReceivedAt: sweptAt, Body: json.RawMessage(
		`{"nodes": [{"name": "shop-cp1", "controlPlane": true, "extensions": []}, {"name": "shop-worker"}]}`)}
	stale := unlisted
	stale.ReceivedAt = sweptAt.Add(-time.Hour)
	for name, tc := range map[string]struct {
		reports []observe.NodeReport
		readErr error
		names   string
	}{
		"no report":                         {nil, nil, "no node report that read everything has reached the platform"},
		"only a report of a failed read":    {[]observe.NodeReport{failedReport(t, sweptAt)}, nil, "no node report that read everything has reached the platform"},
		"a report naming no node":           {[]observe.NodeReport{unlisted}, nil, "lists no node"},
		"a report an earlier kit's sent":    {[]observe.NodeReport{earlierKit}, nil, "reads no Talos extensions of shop-worker"},
		"a report over an hour old":         {[]observe.NodeReport{stale}, nil, "received at 2026-11-23T08:00:00Z"},
		"reports the platform did not hand": {nil, errors.New("the platform answered 503"), "the platform answered 503"},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := sweepingCluster(&components.RunnerInputs{ScaleSet: "mitstack-ci", IsolateJobs: true}, nil, tc.reports, tc.readErr)

			isolates, _, err := cluster.IsolatesJobs(context.Background(), contract.Desired{Identity: contract.Identity{SubscriptionID: runnersSubscription}})

			assert.False(t, isolates)
			assert.True(t, robotclustertest.Waiting(err), "an unread worker is unknown, and is never recorded as one that isolates no job: %v", err)
			assert.ErrorContains(t, err, tc.names)
		})
	}
}

func TestCluster_RunnersDegradedNamesANewestReportThatIsNotTheNodeReportsJSON(t *testing.T) {
	cluster := sweepingCluster(&components.RunnerInputs{ScaleSet: "mitstack-ci"}, nil,
		[]observe.NodeReport{{ReceivedAt: sweptAt, Body: json.RawMessage(`{"runners": "not an object"}`)}}, nil)

	degraded := runnersDegraded(cluster)

	require.NotNil(t, degraded)
	assert.Equal(t, robotcluster.CauseSweepUnproven, degraded.Cause)
	assert.Contains(t, degraded.Detail, "runners")
}
