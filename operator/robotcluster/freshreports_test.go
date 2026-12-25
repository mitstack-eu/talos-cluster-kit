package robotcluster_test

// Each step of a gateway's replacement asks the cluster for the node report it waits on, and runs on the five-minute
// reports when nothing answers.

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gatewayTurn is when an Update took each step of one gateway's replacement.
type gatewayTurn struct {
	old, successor          controlplane.Server
	began, deleted, created time.Time
}

// gatewayTurns upgrades e from an earlier gateway list until a report read each successor serving, and gives each
// replacement in the order they began.
func gatewayTurns(e *robotclustertest.Env) []gatewayTurn {
	e.T.Helper()
	relabelGateways(e, "an-earlier-list")
	old := e.ByRole(controlplane.RoleGateway)
	turns := map[string]*gatewayTurn{}
	upgrade, last := e.DrivenUntil("upgrade", func() bool {
		now := e.ByRole(controlplane.RoleGateway)
		for _, gw := range old {
			held := controlplane.ServersIn(now, gw.Location)
			switch turn := turns[gw.Location]; {
			case turn == nil && len(held) == 1 && held[0].Labels[controlplane.KeyRemovalBegan] != "":
				turns[gw.Location] = &gatewayTurn{old: gw, began: e.Now}
			case turn != nil && turn.deleted.IsZero() && len(held) == 0:
				turn.deleted = e.Now
			case turn != nil && turn.created.IsZero() && len(held) == 1 && held[0].ID != gw.ID:
				turn.successor, turn.created = held[0], held[0].Created
			}
		}
		return len(readServing(e)) == len(old)
	})
	require.NoError(e.T, upgrade.Err(), "the upgrade")
	require.NoError(e.T, last.Err(), "the upgrade's last answer")
	require.Len(e.T, readServing(e), len(old), "the successors read serving: %s", last.Detail)
	inOrder := make([]gatewayTurn, 0, len(turns))
	for _, turn := range turns {
		inOrder = append(inOrder, *turn)
	}
	slices.SortFunc(inOrder, func(a, b gatewayTurn) int { return a.began.Compare(b.began) })
	return inOrder
}

// readServing is each event that tells a node report read a successor serving.
func readServing(e *robotclustertest.Env) []string {
	return slices.DeleteFunc(e.EventsWith("gateway "), func(event string) bool { return !strings.Contains(event, ", serves: ") })
}

func reportedBetween(e *robotclustertest.Env, after, until time.Time) bool {
	return slices.ContainsFunc(e.Reports, func(r observe.NodeReport) bool { return r.ReceivedAt.After(after) && !r.ReceivedAt.After(until) })
}

// settledOnFiveMinuteReports drives e until its upgrade settles on the five-minute reports alone.
func settledOnFiveMinuteReports(e *robotclustertest.Env) {
	e.T.Helper()
	e.Reporting = robotclustertest.ReportsOnSchedule
	_, settled := e.Driven("validate")
	require.NoError(e.T, settled.Err())
	require.False(e.T, settled.Pending, "the upgrade did not settle: %s", settled.Detail)
}

func TestUpgrade_StartsEachGatewayStepWithinAMinuteOnTheReportsItAsksForAndAQuietClusterAsksForNone(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	require.Empty(t, askCommits(e), "the requests of the cluster's build")
	e.GatewayBoots, e.Reporting = 9*time.Minute, robotclustertest.ReportsWhenAsked

	turns := gatewayTurns(e)
	readLast := e.Now

	require.Len(t, turns, len(controlplane.Locations), "the gateways replaced")
	assert.Len(t, askCommits(e), 3*len(turns), "one request for each removal begun, gateway gone and successor made")
	for i, turn := range turns {
		serves, next := turn.created.Add(e.GatewayBoots), readLast
		if i+1 < len(turns) {
			next = turns[i+1].began
		}
		loc := turn.old.Location
		assert.LessOrEqual(t, turn.deleted.Sub(turn.began), time.Minute, "from the removal's start to the deletion in %s", loc)
		assert.LessOrEqual(t, turn.created.Sub(turn.deleted), time.Minute, "from the deletion to the successor in %s", loc)
		assert.True(t, reportedBetween(e, serves.Add(-time.Second), serves.Add(30*time.Second)), "no report within 30 seconds of the successor in %s first answering at %s", loc, serves)
		assert.LessOrEqual(t, next.Sub(serves), time.Minute, "from the successor in %s serving to the next step", loc)
	}
	settledOnFiveMinuteReports(e)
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
	for _, tc := range []struct {
		name               string
		cluster            func(*testing.T) *robotclustertest.Env
		gateways, requests int
	}{
		{"a gateway in each of three locations", func(t *testing.T) *robotclustertest.Env { return subscribedOnHel1(t) }, 3, 3},
		{"one gateway", func(t *testing.T) *robotclustertest.Env { e, _ := settledGateway(t); return e }, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := tc.cluster(t)
			e.GatewayBoots, e.Reporting = 5*time.Minute, robotclustertest.ReportsOnSchedule
			e.GitHub.RefuseRefUpdates = 1

			turns := gatewayTurns(e)

			require.Len(t, turns, tc.gateways, "the gateways replaced")
			assert.Len(t, askCommits(e), tc.gateways*tc.requests-1, "the requests that landed after the first was refused")
			for _, turn := range turns {
				assert.True(t, reportedBetween(e, turn.began, turn.deleted), "the gateway in %s was deleted at %s on no report after its removal began at %s", turn.old.Location, turn.deleted, turn.began)
			}
			settledOnFiveMinuteReports(e)
		})
	}
}

func TestUpgrade_AsksAgainForALostGatewayWithoutForgettingTheSuccessorItStillAwaitsUntilThatOnesDeadline(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	e.GatewayBoots, e.Reporting = 30*time.Minute, robotclustertest.ReportsWhenAsked
	relabelGateways(e, "an-earlier-list")
	e.DrivenUntil("upgrade", func() bool { return len(e.EventsWith("created gateway")) > 0 })
	successor := slices.MaxFunc(e.ByRole(controlplane.RoleGateway), func(a, b controlplane.Server) int { return a.Created.Compare(b.Created) })
	lost := slices.DeleteFunc(slices.Clone(controlplane.Locations), func(loc string) bool { return loc == successor.Location })[0]
	first := heldAsk(e)
	require.NoError(t, e.Cloud.DeleteServer(t.Context(), gatewayIn(e, lost).ID))
	e.Now = e.Now.Add(time.Minute)

	require.NoError(t, e.Post("subscribe").Err(), "the subscribe that finds the gateway in %s gone", lost)

	later, awaited := heldAsk(e), controlplane.GatewayAddresses[successor.Location]
	assert.Equal(t, report.Window{From: successor.Created, Until: successor.Created.Add(gateway.Deadline)}, first.Gateways[awaited], "how long the successor is checked")
	assert.Equal(t, first.Gateways, later.Gateways, "the gateways the later request awaits")
	assert.False(t, later.At.Before(e.Now), "the later request takes a report from before its step, at %s", later.At)
}

// heldAsk is the request the cluster repository's main holds.
func heldAsk(e *robotclustertest.Env) report.Ask {
	e.T.Helper()
	ask, err := report.ReadAsk([]byte(e.GitHub.RepoFiles(e.Repo())[report.AskFile]))
	require.NoError(e.T, err)
	return ask
}
