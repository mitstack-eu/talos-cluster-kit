package robotcluster_test

// Each step of a gateway's replacement asks the cluster for the node report it waits on, and runs on the five-minute
// reports when nothing answers.

import (
	"slices"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUpgrade_StartsEachGatewayStepWithinAMinuteOnTheReportsItAsksForAndAQuietClusterAsksForNone(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	require.Empty(t, askCommits(e), "the requests of the cluster's build")
	e.GatewayBoots, e.Reporting = 9*time.Minute, robotclustertest.ReportsWhenAsked
	e.RelabelGateways("an-earlier-list")

	turns := e.GatewayTurns()
	readLast := e.Now

	require.Len(t, turns, len(controlplane.Locations), "the gateways replaced")
	assert.Len(t, askCommits(e), 3*len(turns), "one request for each removal begun, gateway gone and successor made")
	for i, turn := range turns {
		serves, next := turn.Created.Add(e.GatewayBoots), readLast
		if i+1 < len(turns) {
			next = turns[i+1].Began
		}
		loc := turn.Old.Location
		assert.LessOrEqual(t, turn.Deleted.Sub(turn.Began), time.Minute, "from the removal's start to the deletion in %s", loc)
		assert.LessOrEqual(t, turn.Created.Sub(turn.Deleted), time.Minute, "from the deletion to the successor in %s", loc)
		assert.True(t, e.ReportedBetween(serves.Add(-time.Second), serves.Add(30*time.Second)), "no report within 30 seconds of the successor in %s first answering at %s", loc, serves)
		assert.False(t, next.Before(serves), "the next step began at %s, before the successor in %s served at %s", next, loc, serves)
		assert.LessOrEqual(t, next.Sub(serves), time.Minute, "from the successor in %s serving to the next step", loc)
	}
	e.Reporting = robotclustertest.ReportsOnSchedule
	e.Settled("validate")
	e.Reporting = robotclustertest.ReportsWhenAsked
	commits, reports := len(e.GitHub.Commits(e.Repo())), len(e.Reports)
	for range 12 {
		e.Now = e.Now.Add(report.Interval)
		e.Progress()
		require.NoError(t, e.Post("subscribe").Err(), "a subscribe of the quiet cluster")
	}
	assert.Len(t, e.GitHub.Commits(e.Repo()), commits, "the commits after a quiet hour")
	assert.Len(t, e.Reports, reports, "the reports asked for in a quiet hour")
}

func TestUpgrade_ReplacesEveryGatewayOnTheFiveMinuteReportsAloneWhenNoRequestIsAnsweredOrOneCannotBeCommitted(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	e.GatewayBoots, e.Reporting = 5*time.Minute, robotclustertest.ReportsOnSchedule
	e.GitHub.RefuseRefUpdates = 1
	e.RelabelGateways("an-earlier-list")

	turns := e.GatewayTurns()

	require.Len(t, turns, len(controlplane.Locations), "the gateways replaced")
	assert.Len(t, askCommits(e), 3*len(turns)-1, "the requests that landed after the first was refused")
	for _, turn := range turns {
		assert.True(t, e.ReportedBetween(turn.Began, turn.Deleted), "the gateway in %s was deleted at %s on no report after its removal began at %s", turn.Old.Location, turn.Deleted, turn.Began)
	}
	e.Settled("validate")
}

func TestUpgrade_AClustersOnlyGatewayServesOnUntilAReportReadsItsSuccessorServingAskedForOrOnSchedule(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		reporting robotclustertest.Reporting
		within    time.Duration
	}{
		{"on the report it asks for", robotclustertest.ReportsWhenAsked, time.Minute},
		{"on the five-minute reports alone", robotclustertest.ReportsOnSchedule, report.Interval + time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, old := settledGateway(t, func(e *robotclustertest.Env) { e.ProbesStandbys = true })
			e.GatewayBoots, e.Reporting = 9*time.Minute, tc.reporting
			e.RelabelGateways("an-earlier-list")

			upgrade, _ := e.DrivenUntil("upgrade", func() bool { return len(e.EventsWith("moved ")) > 0 })

			require.NoError(t, upgrade.Err(), "the upgrade")
			require.Len(t, askCommits(e), 1, "the requests, one as the successor was made")
			gateways := e.ByRole(controlplane.RoleGateway)
			require.Len(t, gateways, 2, "the gateways as the address moved")
			require.Equal(t, old.ID, gateways[0].ID, "the gateway that serves until its successor does")
			serves := gateways[1].Created.Add(e.GatewayBoots)
			assert.True(t, e.ReportedBetween(serves.Add(-time.Second), e.Now), "the address moved at %s on no report since the successor first answered at %s", e.Now, serves)
			assert.LessOrEqual(t, e.Now.Sub(serves), tc.within, "from the successor serving to it taking the address")
			e.Reporting = robotclustertest.ReportsOnSchedule
			obs, err := e.Settle()
			require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
			assert.Equal(t, []int64{gateways[1].ID}, controlplane.IDs(e.ByRole(controlplane.RoleGateway), controlplane.ServerID), "the gateways once the upgrade settled")
		})
	}
}

func TestUpgrade_AsksAgainForALostGatewayWithoutForgettingTheSuccessorItStillAwaitsUntilThatOnesDeadline(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	e.GatewayBoots, e.Reporting = 30*time.Minute, robotclustertest.ReportsWhenAsked
	e.Now = e.Now.Add(e.GatewayBoots)
	e.RelabelGateways("an-earlier-list")
	e.DrivenUntil("upgrade", func() bool { return len(e.EventsWith("created gateway")) > 0 })
	successor := slices.MaxFunc(e.ByRole(controlplane.RoleGateway), func(a, b controlplane.Server) int { return a.Created.Compare(b.Created) })
	lost := slices.DeleteFunc(slices.Clone(controlplane.Locations), func(loc string) bool { return loc == successor.Location })[0]
	first := e.HeldAsk()
	require.NoError(t, e.Cloud.DeleteServer(t.Context(), gatewayIn(e, lost).ID))
	e.Now = e.Now.Add(time.Minute)

	require.NoError(t, e.Post("subscribe").Err(), "the subscribe that finds the gateway in %s gone", lost)

	later, awaited := e.HeldAsk(), controlplane.GatewayAddresses[successor.Location]
	assert.Equal(t, report.Window{From: successor.Created, Until: successor.Created.Add(gateway.Deadline)}, first.Gateways[awaited], "how long the successor is checked")
	assert.Equal(t, first.Gateways, later.Gateways, "the gateways the later request awaits")
	assert.False(t, later.At.Before(e.Now), "the later request takes a report from before its step, at %s", later.At)
}
