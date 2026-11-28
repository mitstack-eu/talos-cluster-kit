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

// twentyWaiting is twenty runner pods that each began waiting at since.
func twentyWaiting(since time.Time) []map[string]any {
	pods := make([]map[string]any, 0, 20)
	for i := range 20 {
		pod := runnerAsking(fmt.Sprintf("runner-%d", i), "250m", "512Mi")
		pod["waitingSince"] = since.UTC().Format(time.RFC3339)
		pods = append(pods, pod)
	}
	return pods
}

// reportWatched sends the report now with the watcher member watcher, or with none when watcher is nil.
func reportWatched(e *robotclustertest.Env, watcher map[string]any) {
	r := e.Report()
	if watcher != nil {
		r["watcher"] = watcher
	}
	e.SendReport(r)
}

// twentyArrive brings e's settled pool a minute on to a report made in the second twenty runner pods began waiting.
func twentyArrive(e *robotclustertest.Env, watcher map[string]any) {
	settleWith(e, "1", "24")
	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	e.WaitingPods = twentyWaiting(e.Now)
	reportWatched(e, watcher)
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
	ready := map[string]any{"ready": true}
	before := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	twentyArrive(before, nil)
	wantReads, wantWrites, wantCreated := subscribeCalls(t, before)
	require.Equal(t, 20, wantCreated, "a report from a cluster with no watcher grows the pool for all twenty in one decision, as before")

	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	twentyArrive(e, ready)
	reads, writes, created := subscribeCalls(t, e)

	assert.Zero(t, created, "a report made in the second the twentieth pod began waiting, while the watcher runs, creates no member")
	assert.Zero(t, writes, "and sends Hetzner no write")
	assert.Zero(t, reads["AvailableServerTypes"], "and lists no server type")

	e.Now = e.Now.Add(2 * time.Second)
	reportWatched(e, ready)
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
		reportWatched(e, map[string]any{"ready": false})
	}

	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	e.WaitingPods = twentyWaiting(e.Now.Add(time.Second))[:1]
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
