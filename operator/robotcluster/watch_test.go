package robotcluster_test

// Pods that arrive together lead to one decision with one decision's Hetzner calls, a quiet pool sends none, and a
// stopped report watcher reads unhealthy while the scheduled report still grows the pool.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
)

// twentyWaiting is twenty runner pods that each began waiting at since, or carry no such time when since is zero, as
// a report from before the watcher reads.
func twentyWaiting(since time.Time) []map[string]any {
	pods := make([]map[string]any, 0, 20)
	for i := range 20 {
		pod := runnerAsking(fmt.Sprintf("runner-%d", i), "250m", "512Mi")
		if !since.IsZero() {
			pod["waitingSince"] = since.UTC().Format(time.RFC3339)
		}
		pods = append(pods, pod)
	}
	return pods
}

// subscribeCalls is the Cloud reads and writes of one subscribe and its observe, and the members it created.
func subscribeCalls(t *testing.T, e *robotclustertest.Env) (reads cloudtest.Reads, writes, created int) {
	t.Helper()
	members, before := len(e.ByRole(controlplane.RoleCloudWorker)), e.Cloud.Writes()
	reads = listsOfOneRequest(e, func(ctx context.Context) {
		_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
		require.True(t, err == nil || robotclustertest.Waiting(err), "the subscribe: %v", err)
		observeEach(t, ctx, e, e.Desired())
	})
	return reads, e.Cloud.Writes() - before, len(e.ByRole(controlplane.RoleCloudWorker)) - members
}

func TestPool_TwentyPodsArrivingTogetherHoldUntilAQuietSecondAndThenSendTheCloudCallsOfTheOneDecisionTheySentBefore(t *testing.T) {
	before := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	settleWith(before, "1", "24")
	before.WaitingPods = twentyWaiting(time.Time{})
	before.Now = before.Now.Add(time.Minute)
	before.Progress()
	wantReads, wantWrites, wantCreated := subscribeCalls(t, before)
	require.Equal(t, 20, wantCreated, "a report from before the watcher grows the pool for all twenty in one decision")

	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	settleWith(e, "1", "24")
	e.Now = e.Now.Add(time.Minute)
	e.WaitingPods = twentyWaiting(e.Now)
	e.Progress()
	reads, writes, created := subscribeCalls(t, e)

	assert.Zero(t, created, "a report made in the second the twentieth pod began waiting creates no member")
	assert.Zero(t, writes, "and sends Hetzner no write")
	assert.Zero(t, reads["AvailableServerTypes"], "and lists no server type")

	e.Now = e.Now.Add(2 * time.Second)
	e.Progress()
	reads, writes, created = subscribeCalls(t, e)

	assert.Equal(t, wantCreated, created, "the report a quiet second later grows the pool for all twenty")
	assert.Equal(t, wantWrites, writes, "with the Hetzner writes of the one decision before")
	assert.Equal(t, wantReads, reads, "and its Hetzner reads")
}

func TestPool_AQuietPoolSendsHetznerNoWriteAndListsNoServerTypeInAnHourOfReports(t *testing.T) {
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	settleWith(e, "1", "4")

	for i := range 12 {
		e.Now = e.Now.Add(5 * time.Minute)
		e.Progress()
		reads, writes, created := subscribeCalls(t, e)

		assert.Zero(t, writes, "the Hetzner writes of the subscribe after report %d", i)
		assert.Zero(t, created, "the members the subscribe after report %d created", i)
		assert.Zero(t, reads["AvailableServerTypes"], "the server-type listings of the subscribe after report %d", i)
	}
}

func TestPool_GrowsOnTheScheduledReportWhileTheReportWatcherHasNoReadyPodAndReadsUnhealthyNamingTheWatcher(t *testing.T) {
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	settleWith(e, "1", "4")
	members := len(e.ByRole(controlplane.RoleCloudWorker))

	stoppedReport := func() {
		e.Now = e.Now.Add(time.Second)
		stopped := e.Report()
		stopped["watcher"] = map[string]any{"ready": false}
		e.SendReport(stopped)
	}

	e.WaitingPods = []map[string]any{runnerAsking("runner-a", "250m", "512Mi")}
	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	stoppedReport()
	e.EnsureOrWait("the subscribe the scheduled report starts")
	grown := len(e.ByRole(controlplane.RoleCloudWorker))
	e.WaitingPods = nil
	settled, err := e.Settle()
	require.NoError(t, err, "the subscribes that join the new member: %s", settled.StatusDetail)
	stoppedReport()
	obs := e.Observe()

	assert.Equal(t, members+1, grown, "the scheduled report grows the pool for the waiting pod")
	require.NotNil(t, obs.Unhealthy, "the cluster names the stopped watcher: %s", obs.StatusDetail)
	assert.Contains(t, obs.Unhealthy.Cause, "watcher", "the cause names the report's watcher")

	e.Now = e.Now.Add(time.Minute)
	running := e.Report()
	running["watcher"] = map[string]any{"ready": true}
	e.SendReport(running)

	if obs := e.Observe(); obs.Unhealthy != nil {
		assert.False(t, strings.Contains(obs.Unhealthy.Cause, "watcher"), "a watcher with a ready pod clears the cause: %s", obs.Unhealthy.Cause)
	}
}
