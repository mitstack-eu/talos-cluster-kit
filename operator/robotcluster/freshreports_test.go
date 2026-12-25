package robotcluster_test

// Each step that judges a node report newer than its own start asks the cluster for one, and runs on the five-minute
// reports when nothing answers.

import (
	"bytes"
	"log"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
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
	assertAsksForNothingInAQuietHour(e)
}

func assertAsksForNothingInAQuietHour(e *robotclustertest.Env) {
	e.T.Helper()
	e.Reporting = robotclustertest.ReportsWhenAsked
	commits, reports := len(e.GitHub.Commits(e.Repo())), len(e.Reports)
	for range 12 {
		e.Now = e.Now.Add(report.Interval)
		e.Progress()
		require.NoError(e.T, e.Post("subscribe").Err(), "a subscribe of the quiet cluster")
	}
	assert.Len(e.T, e.GitHub.Commits(e.Repo()), commits, "the commits after a quiet hour")
	assert.Len(e.T, e.Reports, reports, "the reports asked for in a quiet hour")
}

func TestUpgrade_SettlesWithinAMinuteOfArgoCDApplyingTheReleaseOnTheOneReportTheReleasesOwnCommitAsksFor(t *testing.T) {
	t.Parallel()
	e, _ := builtOnCarriedTools(t)
	e.GatewayBoots, e.Reporting = 9*time.Minute, robotclustertest.ReportsWhenAsked
	from := commitCount(e)
	e.DrivenUntil("upgrade", func() bool { return commitCount(e) > from })
	release, committed := commitsSince(e, from), e.Now
	require.Len(t, release, 1, "the commits that carry the release")
	require.True(t, release[0].Asks, "the release's commit asks for the report that reads it back")
	const applying = "component-kyverno"
	require.Contains(t, e.AwaitedApplications(), applying, "the Applications the request waits on")
	e.AppHealth = map[string]string{applying: "Progressing"}

	_, waiting := e.DrivenUntil("validate", func() bool { return e.Now.Sub(committed) >= 10*time.Minute })
	early, healthy := e.ReportedBetween(committed, e.Now), e.Now
	reports := len(e.Reports)
	e.AppHealth = nil
	e.Settled("validate")

	assert.True(t, waiting.Pending, "the upgrade while Argo CD applies the release: %s", waiting.Detail)
	assert.False(t, early, "a report arrived while an Application read Progressing")
	assert.Len(t, e.Reports, reports+1, "the reports the upgrade settled on")
	assert.LessOrEqual(t, e.Now.Sub(healthy), time.Minute, "from the last Application reading Healthy to the upgrade settled")
	assert.Equal(t, release[0].SHA, e.GitHub.Head(e.Repo()), "main's head, which no request of its own moves on from the release's commit")
	assertAsksForNothingInAQuietHour(e)
}

func TestUpgrade_StartsEachStepOfANodesAndACloudWorkersReplacementThatJudgesANewReportWithinAMinuteOnTheOneItAsksFor(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		replacing func(t *testing.T) *robotclustertest.Env
		old       func(e *robotclustertest.Env) controlplane.Server
		// taken is, for each step that a report since the removal's newest mark allows, whether it was taken.
		taken []func(e *robotclustertest.Env) bool
	}{
		"a control-plane node": {
			replacing: builtWithFsn1OnCpx22,
			old:       func(e *robotclustertest.Env) controlplane.Server { return nodeIn(e, "fsn1") },
			taken: []func(e *robotclustertest.Env) bool{
				func(e *robotclustertest.Env) bool { return nodeIn(e, "fsn1").Status == controlplane.ServerOff },
				func(e *robotclustertest.Env) bool { return len(removalCommits(e)) > 0 },
			},
		},
		"a Cloud worker": {
			replacing: func(t *testing.T) *robotclustertest.Env {
				e, _ := replacingFsn1(t, "cpx32", "fsn1,nbg1", 2)
				return e
			},
			old:   func(e *robotclustertest.Env) controlplane.Server { return cloudWorker(e, "fsn1-1") },
			taken: []func(e *robotclustertest.Env) bool{func(e *robotclustertest.Env) bool { return len(workerJobCommits(e)) > 0 }},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := tc.replacing(t)
			asked := len(askCommits(e))
			e.Reporting = robotclustertest.ReportsWhenAsked
			for i, taken := range tc.taken {
				e.DrivenUntil([]string{"upgrade", "subscribe"}[i], func() bool { return taken(e) })

				require.True(t, taken(e), "step %d of the replacement", i)
				unix, err := strconv.ParseInt(tc.old(e).Labels[controlplane.KeyRemovalBegan], 10, 64)
				require.NoError(t, err, "the removal's mark")
				began := time.Unix(unix, 0).UTC()
				assert.LessOrEqual(t, e.Now.Sub(began), time.Minute, "from the removal's mark to step %d", i)
				assert.True(t, e.ReportedBetween(began, e.Now), "step %d was taken at %s on no report since the removal's mark at %s", i, e.Now, began)
			}
			assert.Len(t, askCommits(e), asked+len(tc.taken), "one request for each step that judges a new report")
			e.Reporting = robotclustertest.ReportsOnSchedule
			e.Settled("validate")
		})
	}
}

// It sets the log's output, which no other test may write to meanwhile, so it runs alone.
func TestUpdate_CommitsTheReleaseWithARequestOfItsOwnAndSaysSoInTheLogWhenTheHeldRequestCannotBeRead(t *testing.T) {
	for name, spoil := range map[string]func(e *robotclustertest.Env){
		"main holds a file that is no request": func(e *robotclustertest.Env) { e.GitHub.Plant(e.Repo(), report.AskFile, "kind: ConfigMap\n") },
		"GitHub fails the read":                func(e *robotclustertest.Env) { e.GitHub.RefuseRead = report.AskFile },
	} {
		t.Run(name, func(t *testing.T) {
			e, other := standingCluster(t), rollout.ComponentFile("cilium")
			e.GitHub.Plant(e.Repo(), other, e.GitHub.RepoFiles(e.Repo())[other]+"\n# an earlier release\n")
			spoil(e)
			reportAMinuteOn(e)
			from := len(e.GitHub.Commits(e.Repo()))
			var logged bytes.Buffer
			writer := log.Writer()
			log.SetOutput(&logged)
			t.Cleanup(func() { log.SetOutput(writer) })

			e.EnsureOrWait("the subscribe that carries the release")

			commits := e.GitHub.Commits(e.Repo())[from:]
			require.Len(t, commits, 1, "the commits of the subscribe")
			assert.Equal(t, []string{other}, commits[0].Written, "the release's file")
			assert.True(t, commits[0].Asks, "the release's commit asks for a node report")
			assert.Contains(t, e.AwaitedApplications(), "component-cilium", "the Applications the request waits on")
			assert.Contains(t, logged.String(), "the request for a node report starts anew", "the log")
		})
	}
}

func TestUpgrade_ReplacesEveryGatewayAndReadsTheReleaseBackOnTheFiveMinuteReportsAloneWhenNoRequestIsAnsweredOrOneCannotBeCommitted(t *testing.T) {
	t.Parallel()
	e, _ := builtOnCarriedTools(t)
	e.GatewayBoots, e.Reporting = 5*time.Minute, robotclustertest.ReportsOnSchedule
	e.GitHub.RefuseRefUpdates = 1
	from := commitCount(e)

	turns := e.GatewayTurns()

	require.Len(t, turns, len(controlplane.Locations), "the gateways replaced")
	assert.Len(t, askCommits(e), 3*len(turns)-1, "the requests that landed after the first was refused")
	for _, turn := range turns {
		assert.True(t, e.ReportedBetween(turn.Began, turn.Deleted), "the gateway in %s was deleted at %s on no report after its removal began at %s", turn.Old.Location, turn.Deleted, turn.Began)
	}
	e.Settled("validate")
	assert.Len(t, commitsSince(e, from), 1, "the commits that carry the release")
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
