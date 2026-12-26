// A run asked for the outage readings switches each location off in turn and back on, and fails on what a visitor or a supporting part lost.
package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/components"
)

func TestCLI_TakesTheOutageFlagsOnlyOneAtATimeAndWithAWorkerInEachLocation(t *testing.T) {
	for name, c := range map[string]struct {
		flags                               []string
		says                                string
		updateReadings, zoneOutage, wayBack bool
	}{
		"the update readings with a worker in each location": {flags: []string{"-every-location", "-update-readings"}, updateReadings: true},
		"the outage check with a worker in each location":    {flags: []string{"-every-location", "-zone-outage-check"}, zoneOutage: true},
		"the way back with a worker in each location":        {flags: []string{"-every-location", "-way-back-check"}, wayBack: true},
		"none of them":                                {},
		"the update readings with one worker":         {flags: []string{"-update-readings"}, says: "take -every-location beside them"},
		"the outage check with one worker":            {flags: []string{"-zone-outage-check"}, says: "take -every-location beside them"},
		"the way back with one worker":                {flags: []string{"-way-back-check"}, says: "take -every-location beside them"},
		"the outage check beside the way back":        {flags: []string{"-every-location", "-zone-outage-check", "-way-back-check"}, says: "a run takes one of them"},
		"the update readings beside the outage check": {flags: []string{"-every-location", "-update-readings", "-zone-outage-check"}, says: "a run takes one of them"},
		"the update readings beside the way back":     {flags: []string{"-every-location", "-update-readings", "-way-back-check"}, says: "a run takes one of them"},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs
			args := append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.flags...)

			code := cli(args, envWithout(), &stderr, func(_ context.Context, in inputs) error {
				got = in
				return nil
			})

			if c.says != "" {
				assert.Equal(t, exitRefused, code, "the exit code of %v", c.flags)
				assert.Contains(t, stderr.String(), c.says, "the refusal of %v", c.flags)
				return
			}
			assert.Equal(t, exitOK, code, "the exit code of %v; stderr: %s", c.flags, stderr.String())
			assert.Equal(t, c.updateReadings, got.updateReadings, "the update readings of %v", c.flags)
			assert.Equal(t, c.zoneOutage, got.zoneOutage, "the outage check of %v", c.flags)
			assert.Equal(t, c.wayBack, got.wayBack, "the way back of %v", c.flags)
		})
	}
}

func TestCommitRunArgs_PassesTheOutageFlags(t *testing.T) {
	update := commitRunArgs(inputs{updateReadings: true})
	forward, back := commitRunArgs(inputs{zoneOutage: true}), commitRunArgs(inputs{wayBack: true})

	assert.Equal(t, "-update-readings", update[len(update)-1], "the last argument of a run with the update readings")
	assert.Equal(t, "-zone-outage-check", forward[len(forward)-1], "the last argument of a run with the outage check")
	assert.Equal(t, "-way-back-check", back[len(back)-1], "the last argument of a run with the way back")
}

func TestBuiltCommits_TellAWholeUpdateFromAnyOtherRun(t *testing.T) {
	const older, newer = "older", "newer"
	for name, c := range map[string]struct {
		record func(dir string)
		whole  bool
	}{
		"no cluster stood":                       {func(string) {}, false},
		"the older commit stands":                {func(dir string) { _ = standsAt(dir, older) }, true},
		"the newer commit stands already":        {func(dir string) { _ = standsAt(dir, newer) }, false},
		"a run stopped within this same Update":  {func(dir string) { _ = standsAt(dir, older); _ = beginUpdate(t.Context(), dir, newer, nil) }, false},
		"a run stopped while it built the first": {func(dir string) { _ = beginUpdate(t.Context(), dir, older, nil) }, false},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			c.record(dir)

			before, err := readJSON[builtCommits](filepath.Join(dir, builtFile))

			require.NoError(t, err)
			assert.Equal(t, c.whole, before.noUpdateTo(newer) == "", "noUpdateTo(%+v) = %q", before, before.noUpdateTo(newer))
		})
	}
}

func TestDescribeReads_NamesEachFailedSpanAndEachSlowAnswerWithItsTimeAndLength(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	read := func(second int, took time.Duration, problem string) timedRead {
		return timedRead{start.Add(time.Duration(second) * time.Second), took, problem}
	}
	reads := []timedRead{read(0, 50*time.Millisecond, ""), read(1, time.Second, "refused"), read(2, time.Second, "timed out"),
		read(3, 2500*time.Millisecond, ""), read(4, 2*time.Second, ""), read(5, 0, "refused")}

	lines, unanswered := describeReads("the page", reads, 2*time.Second)

	assert.Equal(t, 3, unanswered, "the failed reads")
	assert.Equal(t, []string{
		"the page: 6 reads, 3 unanswered, the slowest answer after 2.5s",
		"the page went unanswered from 10:00:01.0 UTC until 10:00:03.0 UTC, for 2.0s and 2 reads: refused",
		"the page answered slowly at 10:00:03.0 UTC, after 2.5s",
		"the page went unanswered from 10:00:05.0 UTC and was still silent at the last read, for 0.0s and 1 reads: refused",
	}, lines, "the lines")
}

func TestSilentAtEnd_TellsATargetThatStayedGoneFromOneShortMiss(t *testing.T) {
	answered, missed := timedRead{}, timedRead{problem: "refused"}
	for name, c := range map[string]struct {
		reads  []timedRead
		silent bool
	}{
		"every read answered":                   {[]timedRead{answered, answered, answered}, false},
		"the last read missed":                  {[]timedRead{answered, answered, missed}, false},
		"back at the last read":                 {[]timedRead{missed, missed, missed, answered}, false},
		"the last three missed":                 {[]timedRead{answered, missed, missed, missed}, true},
		"too few reads to say":                  {[]timedRead{answered, answered}, true},
		"never read, so never seen to be there": {nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, c.silent, silentAtEnd(c.reads), "silentAtEnd(%+v)", c.reads)
		})
	}
}

func TestZoneOutage_TakesEachLocationInTurnAndPutsItBack(t *testing.T) {
	w := newOutageWorld(t)
	z := w.check(t)

	err := w.runCheck(t, z)

	require.NoError(t, err, "the check on a cluster that keeps answering; it said:\n%s", w.said())
	assert.Equal(t, []string{
		"disable_public_interface hel1", "enable_public_interface hel1",
		"detach_from_network api", "attach_to_network api 10.0.0.1", "add_target api role=node",
		"poweroff node-fsn1", "poweron node-fsn1", "poweroff node-nbg1", "poweron node-nbg1", "poweroff node-hel1", "poweron node-hel1",
		"disable_public_interface nbg1", "poweroff gateway-nbg1", "poweroff node-nbg1",
		"poweron gateway-nbg1", "poweron node-nbg1", "enable_public_interface nbg1",
		"disable_public_interface hel1", "poweroff gateway-hel1", "poweroff node-hel1",
		"poweron gateway-hel1", "poweron node-hel1", "enable_public_interface hel1",
		"detach_from_network api", "disable_public_interface fsn1", "poweroff gateway-fsn1", "poweroff node-fsn1",
		"move the outbound route to 10.0.0.3",
		"attach_to_network api 10.0.0.1", "add_target api role=node", "poweron gateway-fsn1", "poweron node-fsn1", "enable_public_interface fsn1",
	}, sortedWithin(w.changes()), "one entrance, the API load balancer and each control-plane node out and back, then each location, "+
		"the one that holds the outbound route last, and neither the jump host nor another run's node")
	assert.False(t, w.hasty, "a health check came before the cluster was silent for as long as the platform waits")
	assert.Equal(t, 1, w.repairs, "how often the kit was asked to repair the cluster, which ends once the route has moved")
	assert.Equal(t, []string{"10.0.0.51", "10.0.0.52"}, w.around, "the control-plane nodes the check read the API at, each one outside what was off")
	for _, reading := range []string{
		"the entrance in hel1 kept 203.0.113.13, 2001:db8::13 and the reverse names hel1.example.org while it was off",
		"the entrance in hel1 kept 203.0.113.13, 2001:db8::13 and the reverse names hel1.example.org once it was on again",
		"the outbound route leads through 10.0.0.2, outside nbg1, so it had nothing to move from",
		"outgoing calls from a pod in nbg1 stopped ", "outgoing calls from a pod in hel1 stopped ",
		"the newest node report came at ",
		"a health check found the gateway of the outbound route, 10.0.0.2, gone ",
		"the repair moved the outbound route from 10.0.0.2 to 10.0.0.3 ",
		"outgoing calls from a pod in nbg1 were answered again ", "outgoing calls from a pod in hel1 were answered again ",
		"until outgoing calls were answered again, the page over https through hel1: ",
		"until outgoing calls were answered again, the API from outside: ",
		"the Lease web/leader was active outside fsn1",
		"the one instance of web/solo-5c4 was active outside fsn1",
		"a new pod ran in nbg1", "a new pod ran in hel1",
		"opening a new sealed secret worked while fsn1 was off",
		"making a new volume for a pod in hel1 worked while fsn1 was off",
		"Argo CD syncing one change worked while hel1 was off",
		"issuing a certificate worked while nbg1 was off",
		"while fsn1 was off, the page over https through nbg1: ",
		"while fsn1 was off, the page at its pods' addresses over https through nbg1: ",
		"while fsn1 was off, the API from outside: ",
		"while fsn1 was off, the page from a pod in hel1: 3 reads, 0 unanswered",
		"while fsn1 was off, the outside from a pod in hel1: 3 reads, 0 unanswered",
		"ready pods in each location after the Update, at ",
		"  the Deployment web/front: fsn1 1, nbg1 1, hel1 1",
		"ready pods in each location while nbg1 is off, at ",
		"  the Deployment web/front: fsn1 1, nbg1 0, hel1 1",
		"ready pods in each location after hel1 came back, at ",
		"the check reads the API at the control-plane node node-nbg1 while the API load balancer is off",
		"a new pod ran in fsn1", "after the API load balancer was switched off",
		"every node that stayed on was Ready throughout the outage of the API load balancer: node-fsn1, node-hel1, node-nbg1",
		"every node that stayed on was Ready throughout the outage of the control-plane node node-hel1: node-fsn1, node-nbg1",
		"every node that stayed on was Ready throughout the outage of fsn1: node-hel1, node-nbg1",
		"the longest time without a heartbeat of node-hel1 while the API load balancer was off: ",
		"the longest time without a heartbeat of node-nbg1 while fsn1 was off: ",
		"while the API load balancer was off, the API from a pod in fsn1: 3 reads, 0 unanswered",
		"while the control-plane node node-hel1 was off, the API from outside: ",
		"the gateway 10.0.0.2 passed a pod's call on to Hetzner's API after the Update",
		"the gateway 10.0.0.3 passed a pod's call on to Hetzner's API while fsn1 was off",
		"from the start of the outage of fsn1 until it was over, the outside from a pod in nbg1: 3 reads, 0 unanswered",
		"the cluster runs no Redis with Sentinel",
	} {
		assert.Contains(t, w.said(), reading, "a reading of the check")
	}
	assert.NoFileExists(t, z.offFile(), "nothing is left to switch on")
}

func TestZoneOutage_EndsNoOutageBeforeEachTargetWasReadOftenEnoughToJudge(t *testing.T) {
	w := newOutageWorld(t)
	z := w.check(t)
	z.times.every, z.times.outageAtLeast = 150*time.Millisecond, 0

	require.NoError(t, w.runCheck(t, z), "the check on a cluster that keeps answering, read more slowly than an outage lasts")
}

// sortedWithin puts the changes of one switch-off in the order of their names, since Hetzner lists servers in any order.
func sortedWithin(changes []string) []string {
	for i := 1; i < len(changes); i++ {
		word, _, _ := strings.Cut(changes[i], " ")
		if strings.HasPrefix(changes[i-1], word+" ") && changes[i] < changes[i-1] {
			changes[i-1], changes[i] = changes[i], changes[i-1]
		}
	}
	return changes
}

func TestZoneOutage_FailsOnWhatWentWithALocation(t *testing.T) {
	for name, c := range map[string]struct {
		quirks []string
		fails  []string
		said   []string
	}{
		"the page falls silent while one location is off": {[]string{"the page goes with hel1"},
			[]string{"the page over https through fsn1 was still silent when the outage of hel1 ended"}, nil},
		"a pod elsewhere loses the API": {[]string{"the pods lose the API"},
			[]string{"the API from a pod in nbg1 was still silent when the outage of fsn1 ended"}, nil},
		"the readers in the pods log nothing": {[]string{"the readers log nothing"},
			[]string{"NOT TAKEN: what the pods read before the first loss: no outgoing call was answered from a pod in fsn1",
				"NOT TAKEN: the page from a pod in nbg1 while fsn1 was off"}, nil},
		"no secret is opened": {[]string{"no secret is opened"},
			[]string{"opening a new sealed secret did not work while fsn1 was off"}, nil},
		"no volume is made": {[]string{"the volume's pod fails"},
			[]string{"making a new volume for a pod in hel1 did not work while fsn1 was off: the pod that wrote to the volume ended Failed"}, nil},
		"no certificate is issued": {[]string{"no certificate is issued"},
			[]string{"issuing a certificate did not work while hel1 was off"}, nil},
		"Argo CD syncs nothing though the outside is reached": {[]string{"Argo CD syncs nothing"},
			[]string{"FAILED: Argo CD syncing one change did not work while nbg1 was off"}, nil},
		"no change is committed": {[]string{"no commit lands"},
			[]string{"NOT TAKEN: Argo CD syncing one change while fsn1 was off: committing the change", "NOT TAKEN: Argo CD syncing one change while nbg1 was off"}, nil},
		"a part has two instances in one location after the Update": {[]string{"front piled up"},
			[]string{"the Deployment web/front does not have a ready pod in every location after the Update: fsn1 1, nbg1 2, hel1 0"},
			[]string{"ready pods in each location after hel1 came back"}},
		"a node loses the API with its load balancer": {[]string{"a node goes with the API load balancer"},
			[]string{"node-nbg1 was not Ready at the end of the outage of the API load balancer",
				"node-nbg1 was not Ready at the end of the outage of fsn1"}, nil},
		"no gateway passes a call on": {[]string{"the gateways pass nothing on"},
			[]string{"the gateway 10.0.0.2 did not pass a pod's call on to Hetzner's API after the Update within 0.0s: refused 000",
				"the gateway 10.0.0.4 did not pass a pod's call on to Hetzner's API while nbg1 was off"}, nil},
		"the pods reach no gateway at all": {[]string{"the pods reach no gateway"},
			[]string{"NOT TAKEN: whether the gateway 10.0.0.3 passes a pod's call on to Hetzner's API while fsn1 was off"}, nil},
		"the pods lose the outside for a moment, and a Sentinel names a new writer": {
			[]string{"the pods lose the outside for a moment", "Redis runs Sentinel"}, nil,
			[]string{"until it was over, the outside from a pod in nbg1 went unanswered from ",
				"a Sentinel of cache/redis named 10.96.0.2 the writer "}},
		"the kit refuses the repair": {[]string{"the kit refuses the repair"},
			[]string{"the outbound route still led through 10.0.0.2, a gateway that was off, 2.2s after the newest node report, " +
				"which is the 200ms until a health check and a margin of 2s", "the token was refused"},
			[]string{"a health check found the gateway of the outbound route, 10.0.0.2, gone "}},
		"no health check finds the lost gateway": {[]string{"no health check finds the lost gateway"},
			[]string{"no health check found the gateway of the outbound route, 10.0.0.2, gone", "present: every part stands"}, nil},
		"the pods stay cut off after the repair": {[]string{"the outside stays gone"},
			[]string{"outgoing calls from a pod in nbg1 were not answered again after the outbound route moved",
				"outgoing calls from a pod in hel1 were not answered again after the outbound route moved"},
			[]string{"the repair moved the outbound route from 10.0.0.2 to 10.0.0.3 "}},
		"the kit's first repair call waits": {[]string{"the first repair waits"}, nil,
			[]string{"the repair moved the outbound route from 10.0.0.2 to 10.0.0.3 "}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newOutageWorld(t, c.quirks...)
			z := w.check(t)
			z.times.outageMost, z.times.routeOutageMost = 5*time.Second, 5*time.Second

			err := w.runCheck(t, z)

			for _, want := range c.fails {
				assert.ErrorContains(t, err, want, "the run's end; it said:\n%s", w.said())
			}
			if c.fails == nil {
				assert.NoError(t, err, "the run's end; it said:\n%s", w.said())
			}
			for _, want := range c.said {
				assert.Contains(t, w.said(), want, "a reading")
				assert.NotContains(t, errorText(err), want, "a reading that is no failure")
			}
			assert.Contains(t, w.changes(), "poweron gateway-fsn1", "the check went on to the last location")
		})
	}
}

func TestZoneOutage_AsksForNoRepairOfARouteTheClusterMovedItself(t *testing.T) {
	w := newOutageWorld(t, "the cluster moves its route itself")
	z := w.check(t)

	require.NoError(t, w.runCheck(t, z), "the check; it said:\n%s", w.said())

	assert.Contains(t, w.said(), "the cluster moved the outbound route from 10.0.0.2 to 10.0.0.3 itself, before a health check was due", "the reading")
	assert.Contains(t, w.said(), "outgoing calls from a pod in nbg1 were answered again ", "the reading after the move")
	assert.Zero(t, w.repairs, "how often the kit was asked to repair the cluster")
}

func TestZoneOutage_ProvesTheRouteKeeperOfAClusterThatRunsOneAndRepairsNothingFromOutside(t *testing.T) {
	for name, autoscaled := range map[string]bool{"a run with -route-keeper": false, "a run with -autoscaler, whose cluster runs the keeper too": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newOutageWorld(t, "a route keeper runs")
			z := w.check(t)
			z.in.autoscaler, z.in.routeKeeper = autoscaled, !autoscaled

			require.NoError(t, w.runCheck(t, z), "the check; it said:\n%s", w.said())

			for _, reading := range []string{
				"outgoing calls from a pod in nbg1 stopped ", "outgoing calls from a pod in hel1 stopped ",
				"the route keeper on node-nbg1 moved the outbound route from 10.0.0.2 to 10.0.0.3 ",
				"since gateway 10.0.0.2 does not answer",
				"outgoing calls from a pod in nbg1 were answered again ", "outgoing calls from a pod in hel1 were answered again ",
			} {
				assert.Contains(t, w.said(), reading, "a reading of the check")
			}
			assert.NotContains(t, w.said(), "an earlier fault", "a move of before the outage")
			assert.NotContains(t, w.said(), "health check", "the repair from outside")
			assert.Zero(t, w.repairs, "how often the kit was asked to repair the cluster")
			assert.Contains(t, w.changes(), "poweron gateway-fsn1", "the gateway switched on again")
		})
	}
}

func TestZoneOutage_FailsARouteKeeperThatDoesNotMoveTheRoute(t *testing.T) {
	const unsaid = "FAILED: the outbound route moved to 10.0.0.3 while fsn1 was off, and no route keeper's log says that it moved it"
	const silent = "the route keepers say nothing of a move"
	for name, c := range map[string]struct {
		quirks []string
		fails  string
	}{
		"the route moves, no keeper says it moved it, and the last look at the logs is cut short": {
			[]string{silent, "the route keepers' logs are served once each"}, unsaid},
		"the route stays": {[]string{"the route keeper moves nothing"},
			"FAILED: the route keeper did not move the outbound route off 10.0.0.2 within 3s after fsn1 was switched off"},
		"the route moves and no keeper says it moved it": {[]string{silent}, unsaid},
		"the route moves and no keeper's log is served": {[]string{"the route keepers' logs are not served"},
			"NOT TAKEN: when the route keeper moved the outbound route while fsn1 was off: "},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newOutageWorld(t, append(c.quirks, "a route keeper runs")...)
			z := w.check(t)
			z.times.readLimit = time.Second

			err := w.runCheck(t, z)

			assert.ErrorContains(t, err, c.fails, "the run's end; it said:\n%s", w.said())
			assert.Zero(t, w.repairs, "how often the kit was asked to repair the cluster")
			assert.Contains(t, w.changes(), "poweron gateway-fsn1", "the gateway switched on again")
		})
	}
}

func TestZoneOutage_FailsWhenAnotherServerOfTheProjectChangedDuringTheRun(t *testing.T) {
	for name, c := range map[string]struct {
		change func(w *outageWorld)
		fails  string
	}{
		"nothing changed":                          {func(*outageWorld) {}, ""},
		"a server of the run's own cluster is off": {func(w *outageWorld) { w.servers[2].on = false }, ""},
		"another server is off": {func(w *outageWorld) { w.servers[91].on = false },
			"FAILED: another server of the project changed during the run: another run's node (91) was "},
		"another server is gone": {func(w *outageWorld) { delete(w.servers, 91) },
			"FAILED: another server of the project went during the run: another run's node (91)"},
		"another server came": {func(w *outageWorld) { w.servers[92] = &worldServer{name: "newcomer", location: "nbg1", on: true} },
			"FAILED: another server of the project came during the run: newcomer (92)"},
		"Hetzner no longer lists the servers": {func(w *outageWorld) { w.broken["Hetzner lists no servers"] = true },
			"NOT TAKEN: whether the project's other servers are unchanged: "},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			z := w.check(t)
			require.NoError(t, z.resume(t.Context()), "the run's first act")
			c.change(w)

			err := z.end(t.Context(), nil)

			if c.fails == "" {
				require.NoError(t, err, "the run's end")
				assert.Contains(t, w.said(), "the project's other servers are unchanged since the run began: another run's node (91)", "the reading")
				return
			}
			assert.ErrorContains(t, err, c.fails, "the run's end")
		})
	}
}

func TestZoneOutageResume_RefusesARunThatCannotListTheProjectsOtherServers(t *testing.T) {
	w := newOutageWorld(t, "Hetzner lists no servers")
	z := w.check(t)
	require.NoError(t, writeJSON(z.offFile(), switchedOff{Location: "nbg1", Servers: []int64{2}}))
	w.servers[2].on = false

	err := z.resume(t.Context())

	assert.ErrorContains(t, err, "listing the project's other servers", "the run's first act")
	assert.Equal(t, []string{"poweron node-nbg1"}, w.changes(), "what an earlier run left off is switched on all the same")
}

func TestZoneOutage_CountsTheVisitorsWhoGotNoAnswerWhileTheWayOutWasGone(t *testing.T) {
	w := newOutageWorld(t, "the page needs the outside")
	z := w.check(t)

	require.NoError(t, w.runCheck(t, z), "the check, whose page answers again once the route has moved; it said:\n%s", w.said())

	const reading = "until outgoing calls were answered again, the page over https through nbg1: "
	_, after, found := strings.Cut(w.said(), reading)
	require.True(t, found, "the reading; the check said:\n%s", w.said())
	counted, _, _ := strings.Cut(after, "\n")
	assert.NotContains(t, counted, " 0 unanswered", "the reads of the page while the way out was gone")
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestZoneOutage_DoesNotBlameArgoCDForAnOutboundRouteThatLeadsThroughALostGateway(t *testing.T) {
	w := newOutageWorld(t, "Argo CD syncs nothing", "the one instance stays")
	z := w.check(t)
	z.times.outageMost = 5 * time.Second

	err := w.runCheck(t, z)

	assert.NotContains(t, errorText(err), "while fsn1 was off", "the outage of fsn1, whose gateway held the route")
	assert.ErrorContains(t, err, "Argo CD syncing one change did not work while nbg1 was off", "an outage that left the route alone")
	for _, reading := range []string{
		"not taken: Argo CD syncing one change while fsn1 was off, since the outbound route led through a gateway there",
		"the one instance of web/solo-5c4 did not become active outside fsn1 within the outage",
		"the Lease web/leader did not become active outside fsn1 within the outage",
	} {
		assert.Contains(t, w.said(), reading, "a reading of the outage of fsn1")
	}
}

func TestZoneOutage_TakesNothingFurtherWhileAPartIsNotBack(t *testing.T) {
	for name, c := range map[string]struct{ quirk, fails string }{
		"a control-plane node": {"nbg1 stays off",
			"the cluster did not become whole again after the outage of the control-plane node node-nbg1: the nodes node-nbg1 are not Ready"},
		"the API load balancer, which the check then reads the API through again": {"the API load balancer passes nothing on once it is back",
			"the cluster did not become whole again after the outage of the API load balancer: "},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t, c.quirk)
			z := w.check(t)
			z.times.recoverMost = 500 * time.Millisecond

			err := w.runCheck(t, z)

			assert.ErrorContains(t, err, c.fails, "the failure")
			assert.ErrorContains(t, err, "NOT TAKEN: the outage of the control-plane node node-hel1", "the node after it")
			assert.ErrorContains(t, err, "NOT TAKEN: the outage of hel1", "the last location")
			assert.NotContains(t, w.changes(), "poweroff node-hel1", "the servers switched off")
		})
	}
}

func TestAwaitPresent_SaysWhyTheKitHoldsTheClusterBackEachTimeThatChanges(t *testing.T) {
	unknown := func(why string) contract.Observation {
		return contract.Observation{State: contract.Unknown, StatusDetail: why}
	}
	synctest.Test(t, func(t *testing.T) {
		answers := []func() (contract.Observation, error){
			func() (contract.Observation, error) { return unknown("node-1 is not Ready"), nil },
			func() (contract.Observation, error) { return unknown("node-1 is not Ready"), nil },
			func() (contract.Observation, error) { return contract.Observation{}, errors.New("GitHub answered 502") },
			func() (contract.Observation, error) { return unknown("the gateway does not serve"), nil },
			func() (contract.Observation, error) { return contract.Observation{State: contract.Present}, nil },
		}
		var said []string
		z := &zoneOutage{results: outageResults{say: func(format string, args ...any) { said = append(said, fmt.Sprintf(format, args...)) }}}

		err := z.awaitPresent(t.Context(), func(context.Context) (contract.Observation, error) {
			answer := answers[0]
			answers = answers[1:]
			return answer()
		}, func(context.Context) <-chan time.Time { return nil })

		require.NoError(t, err)
		assert.Equal(t, []string{
			"0.0s after every node was Ready, the kit reads the cluster unknown: node-1 is not Ready",
			"45.0s after every node was Ready, the kit cannot read the cluster: GitHub answered 502",
			"105.0s after every node was Ready, the kit reads the cluster unknown: the gateway does not serve",
			"225.0s after every node was Ready, the kit reads the cluster present",
		}, said)
	})
}

func TestAwaitPresent_AsksTheKitAgainAtEachNodeReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		z := &zoneOutage{results: outageResults{say: t.Logf}}
		began := time.Now()
		var asked []time.Duration

		err := z.awaitPresent(t.Context(), func(context.Context) (contract.Observation, error) {
			asked = append(asked, time.Since(began))
			if len(asked) < 4 {
				return contract.Observation{State: contract.Unknown, StatusDetail: "the gateway does not serve"}, nil
			}
			return contract.Observation{State: contract.Present}, nil
		}, func(context.Context) <-chan time.Time {
			news := make(chan time.Time, 1)
			for _, at := range []time.Duration{4 * time.Second, 40 * time.Second} {
				time.AfterFunc(at, func() { news <- time.Now() })
			}
			return news
		})

		require.NoError(t, err)
		assert.Equal(t, []time.Duration{0, 4 * time.Second, 34 * time.Second, 40 * time.Second}, asked, "when it asked, with a timer of 15, 30 and 60 seconds")
	})
}

func TestAwaitWhole_AsksTheKitAgainAtTheNextReportTheStandInTakes(t *testing.T) {
	s := receivingAMinuteApart()
	ctx, in, token := testLimit(t), s.served(t), s.enrolled(t)
	w := newOutageWorld(t)
	z := w.check(t)
	z.in.platform, z.in.platformToken = in.platform, in.platformToken
	var err error
	z.a, err = z.open(ctx)
	require.NoError(t, err)
	began, asked := time.Now(), 0

	err = z.awaitWhole(ctx, clusterParts{zones: map[string]string{"node-fsn1": "fsn1"}}, func(context.Context) (contract.Observation, error) {
		if asked++; asked == 1 {
			s.take(t, token, `{"madeAt":"2026-12-08T08:59:50Z","gateways":["serving"]}`)
			return contract.Observation{State: contract.Unknown, StatusDetail: "the gateway does not serve"}, nil
		}
		return contract.Observation{State: contract.Present}, nil
	})

	require.NoError(t, err)
	assert.Equal(t, 2, asked, "how often it asked the kit")
	assert.Less(t, time.Since(began), firstAsk, "how long it waited, in place of the timer")
}

func TestZoneOutage_LeavesTheAPILoadBalancerOnWhenNoNodeTakesTheChecksOwnWay(t *testing.T) {
	w := newOutageWorld(t, "no node takes the check's tunnel")

	err := w.runCheck(t, w.check(t))

	assert.ErrorContains(t, err, "NOT TAKEN: the outage of the API load balancer: ", "the load balancer alone")
	assert.ErrorContains(t, err, "NOT TAKEN: the API load balancer off during the outage of fsn1: ", "the load balancer with its location")
	assert.ErrorContains(t, err, "the certificate names another address", "the reason")
	assert.NotContains(t, w.changes(), "detach_from_network api", "what the check switched off")
	assert.Contains(t, w.changes(), "poweroff node-hel1", "what the check went on to")
}

func TestZoneOutage_SwitchesOnAgainWhatHetznerRefusesForAMoment(t *testing.T) {
	w := newOutageWorld(t)
	w.refusals = map[string]int{"enable_public_interface hel1": 2, "attach_to_network api": 1, "add_target api": 1, "poweron node-nbg1": 1}
	z := w.check(t)

	err := w.runCheck(t, z)

	require.NoError(t, err, "the check, whose cluster comes back a moment later; it said:\n%s", w.said())
	assert.NoFileExists(t, z.offFile(), "nothing is left to switch on")
	w.mu.Lock()
	defer w.mu.Unlock()
	assert.True(t, w.entrances[13].on, "the entrance in hel1 is on")
	assert.True(t, w.servers[2].on, "the node in nbg1 is on")
	assert.Equal(t, worldAPIPlace, w.apiAddress, "the API load balancer's address")
	assert.Equal(t, []object{apiTarget(worldAPITargets, true)}, w.apiTargets, "the API load balancer's targets")
}

func TestZoneOutage_StopsAndKeepsTheRecordWhileAnEntranceIsNotOnAgain(t *testing.T) {
	w := newOutageWorld(t)
	w.refusals = map[string]int{"enable_public_interface hel1": -1}
	z := w.check(t)
	z.times.recoverMost = 500 * time.Millisecond

	err := w.runCheck(t, z)

	assert.ErrorContains(t, err, "FAILED: switching the entrance in hel1 on again", "the failure")
	assert.ErrorContains(t, err, "NOT TAKEN: the outage of each location, of each control-plane node and of the API load balancer", "what the check left out")
	assert.Equal(t, []string{"disable_public_interface hel1"}, w.changes(), "what the check switched")
	left, err := readJSON[switchedOff](z.offFile())
	require.NoError(t, err)
	assert.Equal(t, []int64{13}, left.Entrances, "the entrances a later run switches on")
}

func TestSwitchOff_RefusesWhileTheRecordStillHoldsSomething(t *testing.T) {
	w := newOutageWorld(t)
	z := w.check(t)
	require.NoError(t, writeJSON(z.offFile(), switchedOff{Location: "hel1", Entrances: []int64{13}}))

	err := z.switchOff(t.Context(), switchedOff{Location: "fsn1", Servers: []int64{1}, Entrances: []int64{11}})

	assert.ErrorContains(t, err, z.offFile(), "the refusal names the record")
	assert.Empty(t, w.changes(), "what was switched")
	left, err := readJSON[switchedOff](z.offFile())
	require.NoError(t, err)
	assert.Equal(t, []int64{13}, left.Entrances, "the record")
}

func TestZoneOutage_CountsWhatItNeverReadAsNotTaken(t *testing.T) {
	for name, c := range map[string]struct {
		read func(ctx context.Context, z *zoneOutage)
		gone bool
		says string
	}{
		"no list of the parts": {func(ctx context.Context, z *zoneOutage) { z.awaitSettled(ctx) }, true,
			"NOT TAKEN: whether every part had its instances back"},
		"no stream of the parts": {func(ctx context.Context, z *zoneOutage) { z.awaitSettled(ctx) }, false,
			"NOT TAKEN: whether every part had its instances back"},
		"no stream of the active instances": {func(ctx context.Context, z *zoneOutage) {
			o := outage{z: z, location: "fsn1", began: time.Now()}
			o.awaitMoves(ctx, "/api/v1/pods", "the one instance of", []string{"web/solo"}, func(kubeObject) (string, time.Time) { return "", time.Time{} })
		}, false, "NOT TAKEN: whether the one instance of web/solo became active outside fsn1"},
	} {
		t.Run(name, func(t *testing.T) {
			z := newOutageWorld(t, "no watch is served").check(t)
			var err error
			z.a, err = z.open(t.Context())
			require.NoError(t, err)
			if c.gone {
				z.a.base = "http://127.0.0.1:1"
			}
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()

			c.read(ctx, z)

			assert.ErrorContains(t, z.results.err(), c.says, "a reading nobody took")
		})
	}
}

func TestZoneOutage_FailsAnEntranceThatDoesNotKeepItsAddressOrName(t *testing.T) {
	const had = "the entrance in hel1 had 203.0.113.13, 2001:db8::13 and the reverse names hel1.example.org and "
	for name, c := range map[string]struct {
		quirk, renamed, fails string
	}{
		"it comes back under another name": {"", "other.example.org",
			had + "once it was on again reads 203.0.113.13, 2001:db8::13 and the reverse names other.example.org"},
		"it holds no address while it is off": {"an address goes with the public side", "",
			had + "while it was off reads no address, 2001:db8::13 and the reverse names hel1.example.org"},
		"it is gone while it is off": {"an entrance goes with the public side", "", "the entrance in hel1 was gone while it was off"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t, c.quirk)
			w.renamed = c.renamed
			z := w.check(t)
			a, err := z.open(t.Context())
			require.NoError(t, err)
			z.a = z.fresh(a)
			require.NoError(t, z.putPage(t.Context()))

			z.measureEntrance(t.Context())

			assert.ErrorContains(t, z.results.err(), c.fails, "the readings; they said:\n%s", w.said())
		})
	}
}

func TestZoneOutage_TakesNoReadingOnAClusterThatDidNotStand(t *testing.T) {
	w := newOutageWorld(t)
	z := w.check(t)
	a, err := z.open(t.Context())
	require.NoError(t, err)

	z.check(t.Context(), a, false, kitCalls{})

	assert.ErrorContains(t, z.end(t.Context(), nil),
		"NOT TAKEN: the outage of each location, of each control-plane node and of the API load balancer: the cluster did not stand")
	assert.Empty(t, w.changes(), "what the check switched")
}

func TestSwitchOn_ClearsARecordWhosePartsAreAllOnWithoutAskingHetznerToSwitchThemOn(t *testing.T) {
	w := newOutageWorld(t)
	w.refusals = map[string]int{"poweron node-nbg1": -1, "enable_public_interface nbg1": -1, "attach_to_network api": -1}
	z := w.check(t)
	z.times.recoverMost = 500 * time.Millisecond
	require.NoError(t, writeJSON(z.offFile(), switchedOff{Location: "nbg1", Servers: []int64{2, 404}, Entrances: []int64{12, 404},
		API: &networkPlace{Balancer: worldAPI, Network: 4, Address: worldAPIPlace}}))

	err := z.switchOn(t.Context())

	assert.NoError(t, err, "every part is on or gone, and Hetzner refuses to switch one on")
	assert.Empty(t, w.changes(), "what was switched")
	assert.NoFileExists(t, z.offFile(), "nothing is left to switch on")
}

func TestSwitchOn_WaitsForASwitchOffUnderWayBeforeItReadsWhatIsOn(t *testing.T) {
	w := newOutageWorld(t)
	w.goingOff = []int64{2, 12, worldAPI}
	z := w.check(t)
	require.NoError(t, writeJSON(z.offFile(), switchedOff{Location: "nbg1", Servers: []int64{2}, Entrances: []int64{12},
		API: &networkPlace{Balancer: worldAPI, Network: 4, Address: worldAPIPlace}}))

	err := z.switchOn(t.Context())

	require.NoError(t, err)
	assert.Equal(t, []string{"attach_to_network api 10.0.0.1", "poweron node-nbg1", "enable_public_interface nbg1"}, w.changes(), "what was switched on")
	assert.Empty(t, w.goingOff, "the parts whose switch-off the run did not wait for")
}

func TestZoneOutageResume_SwitchesOnWhatAKilledRunLeftOffBeforeAnyReadBegins(t *testing.T) {
	balancer := &networkPlace{Balancer: worldAPI, Network: 4, Address: worldAPIPlace}
	for name, c := range map[string]struct {
		off      switchedOff
		apiPlace string
		want     []string
	}{
		"a location, one server of which Hetzner no longer holds": {switchedOff{Location: "nbg1", Servers: []int64{2, 404}, Entrances: []int64{12}},
			worldAPIPlace, []string{"poweron node-nbg1", "enable_public_interface nbg1"}},
		"the API load balancer":                       {switchedOff{API: balancer}, "", []string{"attach_to_network api 10.0.0.1"}},
		"an API load balancer that never went off it": {switchedOff{API: balancer}, worldAPIPlace, nil},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			w.apiAddress = c.apiPlace
			w.servers[2].on, w.entrances[12].on = false, false
			z := w.check(t)
			require.NoError(t, writeJSON(z.offFile(), c.off))

			err := z.resume(t.Context())

			require.NoError(t, err, "the run's first act")
			assert.Equal(t, c.want, w.changes(), "what the run switched")
			assert.NoFileExists(t, z.offFile(), "nothing is left to switch on")
			assert.Nil(t, z.watched, "the reads, which begin with the Update")
			assert.ErrorContains(t, z.start(t.Context(), builtCommits{}), "no earlier run left a standing cluster to update", "the run's start")
		})
	}
}

func TestZoneOutageResume_GivesTheAPILoadBalancerItsTargetsBackWhereverTheKilledRunStopped(t *testing.T) {
	for name, reach := range map[string]func(t *testing.T, z *zoneOutage, off switchedOff){
		"with the load balancer off its network": func(*testing.T, *zoneOutage, switchedOff) {},
		"with the load balancer back on it and no target yet": func(t *testing.T, z *zoneOutage, off switchedOff) {
			_, err := z.attach(t.Context(), off.API)
			require.NoError(t, err)
		},
		"with both back and the record still there": func(t *testing.T, z *zoneOutage, off switchedOff) {
			require.NoError(t, z.switchOn(t.Context()))
			require.NoError(t, writeJSON(z.offFile(), off))
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			z := w.check(t)
			api, _, err := z.apiPlace(t.Context())
			require.NoError(t, err)
			off := switchedOff{API: api}
			require.NoError(t, z.switchOff(t.Context(), off))
			reach(t, z, off)

			err = z.resume(t.Context())

			require.NoError(t, err, "the next run's first act")
			assert.Equal(t, []string{"detach_from_network api", "attach_to_network api 10.0.0.1", "add_target api role=node"}, w.changes(), "what the two runs changed")
			assert.Equal(t, []object{apiTarget(worldAPITargets, true)}, w.apiTargets, "the API load balancer's targets")
			assert.NoFileExists(t, z.offFile(), "nothing is left to put back")
		})
	}
}

func TestZoneOutageStart_FailsTheRunOnOnePageReadThatFailedDuringTheUpdate(t *testing.T) {
	for name, during := range map[string]struct {
		change func(w *outageWorld)
		fails  bool
	}{
		"nothing goes wrong": {func(*outageWorld) {}, false},
		"one entrance closes for a moment": {func(w *outageWorld) {
			w.entrances[12].on = false
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			z := w.check(t)
			require.NoError(t, z.start(t.Context(), builtCommits{Stands: "older"}))
			w.mu.Lock()
			during.change(w)
			w.mu.Unlock()
			seen := z.watched.awaitCount(t, "the page over http through nbg1", 10)

			err := z.end(t.Context(), nil)

			assert.GreaterOrEqual(t, seen, 10, "the reads of the Update")
			if during.fails {
				assert.ErrorContains(t, err, "reads of the page over http through nbg1 went unanswered during the Update", "the run's end")
				assert.ErrorContains(t, err, "reads of the page at its pods' addresses over http through nbg1 went unanswered during the Update", "the run's end")
			} else {
				assert.NoError(t, err, "the run's end; it said:\n%s", w.said())
			}
			assert.Contains(t, w.said(), "during the Update, the API from outside: ", "the API's reads")
			assert.Contains(t, w.said(), "the Update replaced or restarted 0 nodes () and left 3 as they ran", "the nodes")
		})
	}
}

const stopsBeforeTheKit = "the run stopped before its first call to the kit, since it cannot take the reads during a whole Update: "

func TestZoneOutageStart_ARunWithoutAnUpdateGoesOnOnlyOnAClusterThatStandsAtItsCommit(t *testing.T) {
	commit := strings.Repeat("b", 40)
	stands, stopped := builtCommits{Stands: commit, Began: commit}, builtCommits{Stands: "older", Began: commit}
	outages, readings, wayBack := inputs{zoneOutage: true}, inputs{updateReadings: true}, inputs{wayBack: true}
	for name, c := range map[string]struct {
		asked inputs
		built builtCommits
		says  string
		stops bool
	}{
		"an outage check of a cluster that stands at the commit": {outages, stands,
			"no Update to read, since the cluster already stands at " + commit, false},
		"an outage check after a run that stopped within the Update": {outages, stopped, "an earlier run already began this Update", true},
		"an outage check of a cluster no run left standing":          {outages, builtCommits{}, "no earlier run left a standing cluster", true},
		"a run that reads what new settings do at the same commit": {readings, stands,
			"the cluster already stands at " + commit + ", so what follows is what this run's settings change", false},
		"a run that reads an Update after one that stopped within it": {readings, stopped, "an earlier run already began this Update", true},
		"the way back": {wayBack, stands, "the cluster already stands at " + commit, true},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			z := w.check(t)
			z.in.zoneOutage, z.in.updateReadings, z.in.wayBack = c.asked.zoneOutage, c.asked.updateReadings, c.asked.wayBack

			err := z.start(t.Context(), c.built)

			if c.stops {
				assert.ErrorContains(t, err, stopsBeforeTheKit+c.says, "the run's start")
				return
			}
			assert.NoError(t, z.end(t.Context(), err), "the run's end")
			assert.Contains(t, w.said(), c.says, "what the run said")
		})
	}
}

func TestUpdateReadings_JudgeTheReadsOfTheUpdateAndSwitchNothingOff(t *testing.T) {
	const page = "the page over https through nbg1"
	for name, c := range map[string]struct {
		closed bool
		says   string
	}{
		"the page answers every read":   {false, ""},
		"an entrance leaves one silent": {true, "reads of " + page + " went unanswered during the Update"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			z := w.check(t)
			z.in.zoneOutage, z.in.updateReadings = false, true
			require.NotNil(t, newZoneOutage(z.in, z.hc, t.TempDir()), "the readings of a run with this flag alone")
			require.NoError(t, z.start(t.Context(), builtCommits{Stands: "older"}))
			w.mu.Lock()
			w.entrances[12].on = !c.closed
			w.mu.Unlock()
			seen := z.watched.awaitCount(t, page, 10)
			z.updated(t.Context())

			err := w.runCheck(t, z)

			assert.GreaterOrEqual(t, seen, 10, "the reads of the Update")
			assert.Empty(t, w.changes(), "what the run switched")
			if c.says == "" {
				assert.NoError(t, err, "the run's end; it said:\n%s", w.said())
			} else {
				assert.ErrorContains(t, err, c.says, "the run's end")
			}
			assert.NotContains(t, w.said(), "NOT TAKEN", "a reading the run was not asked for")
		})
	}
}

func TestUpdateReadings_NameEachGapInTheImagePullsFromHarborAndPrintNoLogin(t *testing.T) {
	const account, secret, token = "robot$mitstack-pull-1", "Pu11AccountSecret", "pull-token"
	script, err := os.ReadFile("../../components/harbor/scripts/check.sh")
	require.NoError(t, err)
	require.Contains(t, string(script), `repository="$MITSTACK_CHECK_PROJECT/probe" tag=check`, "the image Harbor's own check pushes each hour")
	require.Contains(t, renderedHarborCheck(t), `"mitstack-check"`, "the project that check pushes to")
	for name, c := range map[string]struct {
		noAccount, silent, gap bool
		stops                  string
	}{
		"Harbor answers every pull":         {},
		"Harbor is away for a while":        {gap: true},
		"the cluster holds no pull account": {noAccount: true, stops: "reading Harbor's pull account"},
		"Harbor answers no pull":            {silent: true, stops: "Harbor served no image: asking the registry for a token was answered 500"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			host, roots := w.nameHarbor(t)
			var away atomic.Bool
			away.Store(c.silent)
			w.registry = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				user, password, _ := r.BasicAuth()
				query := r.URL.Query()
				switch {
				case away.Load():
					http.Error(rw, "no Redis", http.StatusInternalServerError)
				case r.URL.Path == "/service/token" && user == account && password == secret && query.Get("service") == "harbor-registry" &&
					query.Get("scope") == "repository:mitstack-check/probe:pull":
					fmt.Fprintf(rw, `{"token":%q}`, token)
				case r.URL.Path == "/v2/mitstack-check/probe/manifests/check" && r.Header.Get("Authorization") == "Bearer "+token &&
					r.Header.Get("Accept") == "application/vnd.oci.image.manifest.v1+json":
					_, _ = io.WriteString(rw, `{"schemaVersion":2}`)
				default:
					http.Error(rw, "no such login, scope or image", http.StatusUnauthorized)
				}
			})
			if !c.noAccount {
				login := fmt.Sprintf(`{"auths":{%q:{"auth":%q}}}`, host, base64.StdEncoding.EncodeToString([]byte(account+":"+secret)))
				w.store("/api/v1/namespaces/harbor/secrets/"+components.HarborPullSecret, object{"metadata": object{"name": components.HarborPullSecret},
					"data": map[string][]byte{".dockerconfigjson": []byte(login)}})
			}
			z := w.check(t)
			z.publicRoots, z.in.zoneOutage, z.in.updateReadings, z.in.harbor = roots, false, true, true

			err := z.start(t.Context(), builtCommits{Stands: "older"})

			if c.stops != "" {
				require.ErrorContains(t, err, stopsBeforeTheKit, "the run's start")
				assert.ErrorContains(t, err, c.stops, "why it stopped")
			} else {
				require.NoError(t, err, "the run's start")
				z.watched.awaitCount(t, harborPulls, 3)
				if c.gap {
					away.Store(true)
					z.watched.awaitCount(t, harborPulls, 6)
					away.Store(false)
					z.watched.awaitCount(t, harborPulls, 3)
				}
				require.NoError(t, z.end(t.Context(), nil), "a gap in the pulls is a reading, which fails no run")
				assert.Contains(t, w.said(), "during the Update, "+harborPulls+": ", "the pulls the run counted")
				assert.Equal(t, c.gap, strings.Contains(w.said(), "during the Update, "+harborPulls+" went unanswered from "), "a gap, in:\n%s", w.said())
				assert.Equal(t, c.gap, strings.Contains(w.said(), "was answered 500"), "the answer in place of an image, in:\n%s", w.said())
			}
			for _, login := range []string{account, secret, token} {
				assert.NotContains(t, fmt.Sprint(w.said(), err), login, "a login in the run's words")
			}
		})
	}
}

// outgoingLog is a reader's log with a call to the outside every 200 milliseconds from from to to, each unanswered that
// began within gone.
func outgoingLog(from, to time.Time, gone func(time.Time) bool) string {
	var log strings.Builder
	for at := from; !at.After(to); at = at.Add(200 * time.Millisecond) {
		ended := "12 0 404"
		if gone(at) {
			ended = "900 28 timed out 000"
		}
		fmt.Fprintf(&log, "READ %d outbound %s\n", at.UnixMilli(), ended)
	}
	return log.String()
}

func TestUpdateReadings_NameEachGapInTheOutgoingCallsOfAPodInEachLocation(t *testing.T) {
	stamp := func(at time.Time) string { return at.UTC().Format("15:04:05.0") + " UTC" }
	for name, c := range map[string]struct {
		// late is how long after the Update began each reader of nbg1 logged its first call.
		late  time.Duration
		quirk string
		fails string
	}{
		"each reader calls throughout":               {},
		"a second reader covers what the first lost": {quirk: "a second reader runs in nbg1", late: 10 * time.Second},
		"no reader of a location calls throughout": {late: 10 * time.Second,
			fails: "NOT TAKEN: outgoing calls from a pod in nbg1 during the Update: its first call began 10.0s after the Update did"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newOutageWorld(t, c.quirk)
			if c.quirk != "" {
				w.storePod(outageNamespace, "reader-second", "node-nbg1", "DaemonSet", outageReader, object{appLabel: outageReader})
			}
			z := w.check(t)
			z.in.zoneOutage, z.in.updateReadings = false, true
			require.NoError(t, z.start(t.Context(), builtCommits{Stands: "older"}))
			began := z.updateBegan
			first, second := began.Add(5*time.Second).Truncate(200*time.Millisecond), began.Add(20*time.Second).Truncate(200*time.Millisecond)
			w.mu.Lock()
			w.readerLog = func(pod string) string {
				from := began.Truncate(200 * time.Millisecond)
				if c.late > 0 && strings.HasSuffix(pod, "nbg1") {
					from = began.Add(c.late)
				}
				return outgoingLog(from, began.Add(30*time.Second), func(at time.Time) bool {
					return !at.Before(first) && at.Before(first.Add(600*time.Millisecond)) || at.Equal(second)
				})
			}
			w.mu.Unlock()

			err := z.end(t.Context(), nil)

			for _, location := range []string{"fsn1", "hel1", "nbg1"} {
				if location == "nbg1" && c.fails != "" {
					continue
				}
				said := "during the Update, outgoing calls from a pod in " + location
				assert.Contains(t, w.said(), said+" went unanswered from "+stamp(first)+" until "+stamp(first.Add(600*time.Millisecond))+", for 0.6s and 3 reads: ")
				assert.Contains(t, w.said(), said+" went unanswered from "+stamp(second)+" until "+stamp(second.Add(200*time.Millisecond))+", for 0.2s and 1 reads: ")
			}
			for _, what := range []string{"the page over https through nbg1", "the API from outside"} {
				assert.Contains(t, w.said(), "during the Update, "+what+": ", "a reading that needs no reader")
			}
			if c.fails == "" {
				assert.NoError(t, err, "a run whose only silence is that of outgoing calls; it said:\n%s", w.said())
			} else {
				assert.ErrorContains(t, err, c.fails, "the run's end")
			}
		})
	}
}

func TestUpdateReadings_SayWhatEachRouteKeeperLoggedDuringTheUpdate(t *testing.T) {
	for name, c := range map[string]struct {
		quirks []string
		says   []string
		fails  string
	}{
		"no keeper runs": {nil, []string{"no route keeper runs at the end of the Update"}, ""},
		"one finds no route for a moment": {[]string{"a route keeper runs", "a route keeper finds no route for a moment"}, []string{
			"during the Update, the route keeper on node-fsn1 logged nothing, as it does while it finds no fault",
			" UTC the route keeper on node-hel1 said: the network has no default route",
			" UTC the route keeper on node-hel1 said: the default route's gateway 10.0.0.3 answers",
		}, ""},
		"their logs are not served": {[]string{"a route keeper runs", "the route keepers' logs are not served"}, nil,
			"NOT TAKEN: what the route keeper on node-fsn1 did during the Update: "},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newOutageWorld(t, c.quirks...)
			z := w.check(t)
			z.times.readLimit = time.Second
			z.in.zoneOutage, z.in.updateReadings = false, true
			require.NoError(t, z.start(t.Context(), builtCommits{Stands: "older"}))

			err := z.end(t.Context(), nil)

			for _, reading := range c.says {
				assert.Contains(t, w.said(), reading, "a reading")
			}
			assert.NotContains(t, w.said(), "an earlier fault", "what a keeper logged before the Update")
			if c.fails == "" {
				assert.NoError(t, err, "the run's end")
			} else {
				assert.ErrorContains(t, err, c.fails, "the run's end")
			}
		})
	}
}

func TestBeginUpdate_BeginsNoUpdateItCannotReadSoALaterRunMayStillReadItWhole(t *testing.T) {
	for quirk, says := range map[string]string{
		"":                                     "",
		"the readers log nothing":              "no outgoing call was answered from a pod in fsn1",
		"an earlier run's reader never leaves": "this run's reader ran on 2 of 3 nodes",
		"the gateways mirror no image of the readers": "trying and failing to pull image",
		"no pod answers at its own address":           "no answer came from the page at its pods' addresses over http through fsn1 (",
	} {
		t.Run(quirk, func(t *testing.T) {
			w := newOutageWorld(t, quirk)
			z := w.check(t)
			z.times.firstAnswer = time.Second
			require.NoError(t, standsAt(z.dir, "older"))

			err := beginUpdate(t.Context(), z.dir, z.in.commit, z)

			built, read := readJSON[builtCommits](filepath.Join(z.dir, builtFile))
			require.NoError(t, read)
			if says == "" {
				assert.NoError(t, z.end(t.Context(), err), "the run's end")
				assert.Equal(t, builtCommits{Stands: "older", Began: z.in.commit}, built, "the record of a run whose reads began")
				return
			}
			assert.ErrorContains(t, err, stopsBeforeTheKit, "the run's start")
			assert.ErrorContains(t, z.end(t.Context(), err), says, "why it stopped")
			assert.Equal(t, builtCommits{Stands: "older", Began: "older"}, built, "the record of a run that stopped")
		})
	}
}

// awaitCount waits until what was read count times more.
func (w *watch) awaitCount(t *testing.T, what string, count int) int {
	t.Helper()
	from := time.Now()
	for {
		grew := w.grew()
		if n := len(w.of(what, from)); n >= count {
			return n
		}
		select {
		case <-grew:
		case <-time.After(10 * time.Second):
			return len(w.of(what, from))
		}
	}
}

func TestZoneOutageStart_ReadsAnEntranceTheUpdateAddsAndForgivesItsSilenceBeforeItsFirstAnswer(t *testing.T) {
	w := newOutageWorld(t)
	w.entrances[12].on = false
	z := w.check(t)
	require.NoError(t, z.start(t.Context(), builtCommits{Stands: "older"}))
	w.mu.Lock()
	w.entrances[12].on = true
	w.mu.Unlock()

	seen := z.watched.awaitCount(t, "the page over https through nbg1", 5)
	err := z.end(t.Context(), nil)

	assert.GreaterOrEqual(t, seen, 5, "the reads of the added entrance")
	assert.NoError(t, err, "the run's end; it said:\n%s", w.said())
}

func TestWayBack_DeletesTheAddedEntrancesAndReportsWhatTheOlderCommitDoes(t *testing.T) {
	refusal := func(class string) error {
		return fmt.Errorf("the kit's Ensure: %w", &handler.Refused{Class: class, Detail: "the older kit refuses"})
	}
	for name, c := range map[string]struct {
		ended error
		fails bool
		says  string
	}{
		"the older commit refuses the newer cluster": {refusal("ambiguous-cluster"), false, "the older kit refuses"},
		"the older commit refuses something else":    {refusal("bad-parameter"), true, "deleted the web entrances in hel1 and nbg1"},
		"Hetzner fails the older commit":             {errors.New("the kit's Ensure: server error (500)"), true, "deleted the web entrances in hel1 and nbg1"},
		"the older commit builds it":                 {nil, false, "the way back ended with the cluster standing at " + strings.Repeat("b", 40)},
		"the user stopped the command":               {context.Canceled, true, "deleted the web entrances in hel1 and nbg1"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			z := w.check(t)
			z.in.zoneOutage, z.in.wayBack = false, true
			require.NoError(t, z.start(t.Context(), builtCommits{Stands: "newer"}))

			err := z.end(t.Context(), c.ended)

			assert.Equal(t, c.fails, err != nil, "whether the run fails: %v", err)
			assert.ElementsMatch(t, []string{"delete entrance nbg1", "delete entrance hel1"}, w.changes(), "what was deleted")
			assert.Contains(t, w.said(), c.says, "what the run said")
		})
	}
}

func TestWayBack_FailsWhenItCouldNotBegin(t *testing.T) {
	w := newOutageWorld(t)
	z := w.check(t)
	z.in.zoneOutage, z.in.wayBack = false, true
	z.open = func(context.Context) (*access, error) { return nil, errors.New("the API is out of reach") }

	err := z.end(t.Context(), z.start(t.Context(), builtCommits{Stands: "newer"}))

	assert.ErrorContains(t, err, "the API is out of reach", "a way back that never ran is no reading of it")
}

func TestZoneOutage_ARunThatAskedForNoneTakesNone(t *testing.T) {
	z := newZoneOutage(scratchInputs(false), nil, t.TempDir())
	failed := errors.New("the run's own failure")

	resumed := z.resume(t.Context())
	err := z.start(t.Context(), builtCommits{})
	z.updated(t.Context())
	z.check(t.Context(), nil, true, kitCalls{})

	assert.NoError(t, resumed, "its first act")
	assert.NoError(t, err, "its start")
	assert.Equal(t, failed, z.end(t.Context(), failed), "its end")
}

func TestReadPage_TakesOnlyTheChecksOwnPageUnderItsOwnCertificate(t *testing.T) {
	w := newOutageWorld(t)
	z := w.check(t)
	a, err := z.open(t.Context())
	require.NoError(t, err)
	z.a = z.fresh(a)
	entrances, err := z.entrances(t.Context())
	require.NoError(t, err)
	before := z.readPage(t.Context(), entrances[0], entrancePorts[0])
	require.NoError(t, z.putPage(t.Context()))
	other, err := mintPageCertificate(pageHost(z.in), time.Now())
	require.NoError(t, err)

	plain, secure := z.readPage(t.Context(), entrances[0], entrancePorts[0]), z.readPage(t.Context(), entrances[0], entrancePorts[1])
	z.page.roots = other.roots
	untrusted := z.readPage(t.Context(), entrances[0], entrancePorts[1])

	assert.ErrorContains(t, before, "answered 503", "a read before the page is there")
	assert.NoError(t, plain, "a read over http")
	assert.NoError(t, secure, "a read over https")
	var unknown x509.UnknownAuthorityError
	assert.ErrorAs(t, untrusted, &unknown, "a read of a page under another certificate")
}

func TestReadHarbor_PushesThroughAnEntranceThatIsOnAndForgivesADiskThatWentOff(t *testing.T) {
	registry := startFakeRegistry(t, false)
	for name, c := range map[string]struct {
		works, disk bool
		fails       bool
		says        string
	}{
		"Harbor answers":                         {works: true, says: "one push to Harbor and one pull worked through hel1 while fsn1 was off"},
		"Harbor is silent":                       {fails: true, says: "one push to Harbor and one pull did not work while fsn1 was off"},
		"Harbor's disk went off with a location": {disk: true, says: "did not work while fsn1 was off, where Harbor's disks database are"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOutageWorld(t)
			w.entrances[11].on = false
			_, roots := w.nameHarbor(t)
			var check object
			require.NoError(t, json.Unmarshal([]byte(renderedHarborCheck(t)), &check))
			w.store("/apis/batch/v1/namespaces/harbor/cronjobs/"+components.HarborCheckJob, check)
			w.store("/api/v1/namespaces/harbor/secrets/harbor-admin", object{"metadata": object{"name": "harbor-admin"},
				"data": map[string][]byte{"HARBOR_ADMIN_PASSWORD": []byte(testHarborPassword)}})
			if c.disk {
				w.store("/api/v1/persistentvolumes/pvc-1", object{"metadata": object{"name": "pvc-1"}, "spec": object{
					"claimRef": object{"namespace": "harbor", "name": "database"}, "nodeAffinity": object{"values": []any{"node-fsn1"}}}})
			}
			lasts := 30 * time.Second
			w.registry = registry.Config.Handler
			if !c.works {
				lasts, w.registry = time.Second, http.NotFoundHandler()
			}
			z := w.check(t)
			z.publicRoots = roots
			var err error
			z.a, err = z.open(t.Context())
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), lasts)
			defer cancel()
			o := outage{z: z, location: "fsn1", before: clusterParts{zones: map[string]string{"node-fsn1": "fsn1", "node-nbg1": "nbg1"}}}

			o.readHarbor(ctx)

			assert.Equal(t, c.fails, z.results.err() != nil, "whether the run fails: %v", z.results.err())
			assert.Contains(t, w.said(), c.says, "the reading")
		})
	}
}

func TestReaderScript_LogsEachReadAsReaderReadsTakesIt(t *testing.T) {
	z := newOutageWorld(t).check(t)
	stubs := t.TempDir()
	curl := "#!/bin/bash\ncase \"$*\" in *http://page/*) printf ' 200' ;; *readyz*) printf 'timed out' >&2; printf ' 000'; exit 28 ;; *\"--connect-timeout 0.9 --max-time 2\"*) printf ' 404' ;; *) printf ' 000'; exit 2 ;; esac\n"
	require.NoError(t, os.WriteFile(filepath.Join(stubs, "curl"), []byte(curl), 0o700))
	slept := filepath.Join(stubs, "slept")
	require.NoError(t, os.WriteFile(filepath.Join(stubs, "sleep"), []byte("#!/bin/bash\necho \"$1\" >> "+slept+"\nkill $PPID\n"), 0o700))
	cmd := exec.CommandContext(t.Context(), "bash", "-c", z.readerScript())
	cmd.Env = append(os.Environ(), "PATH="+stubs+":"+os.Getenv("PATH"))

	out, _ := cmd.Output()
	reads := readerReads(string(out))

	require.Len(t, reads[fromPodPage], 1, "the reads of the page in:\n%s", out)
	assert.Empty(t, reads[fromPodPage][0].problem, "the page's answer")
	assert.WithinDuration(t, time.Now(), reads[fromPodPage][0].at, time.Minute, "the read's time")
	require.Len(t, reads[fromPodAPI], 1, "the reads of the API in:\n%s", out)
	assert.Equal(t, "28 timed out 000", reads[fromPodAPI][0].problem, "curl's exit and words")
	require.Len(t, reads[fromPodOutbound], 1, "the reads of the outside in:\n%s", out)
	assert.Empty(t, reads[fromPodOutbound][0].problem, "any answer of the outside proves the way there")
	pauses, err := os.ReadFile(slept)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{fmt.Sprint(z.times.every.Seconds()), "0.2"}, strings.Fields(string(pauses)), "the seconds between two reads inside the cluster, and between two outgoing calls")
}

func TestReaderReads_LeavesOutLinesThatAreNoRead(t *testing.T) {
	reads := readerReads("bash: warning\nREAD soon page 3 0 200\nREAD 1 page\nREAD 1766570400000 page 3 0 503\n")

	require.Len(t, reads[fromPodPage], 1, "the reads")
	assert.Equal(t, "0 503", reads[fromPodPage][0].problem, "a page served by nobody")
}

func podOf(namespace, name, node, owner string, ready bool) kubeObject {
	var p kubeObject
	p.Metadata.Namespace, p.Metadata.Name, p.Spec.NodeName = namespace, name, node
	p.Metadata.OwnerReferences = append(p.Metadata.OwnerReferences, struct {
		Kind       string `json:"kind"`
		Name       string `json:"name"`
		Controller bool   `json:"controller"`
	}{"StatefulSet", owner, true})
	if ready {
		p.Status.Conditions = []kubeCondition{{Type: "Ready", Status: "True", LastTransitionTime: time.Now()}}
	}
	return p
}

var threeZones = map[string]string{"a": "fsn1", "b": "nbg1", "c": "hel1"}

func TestSpreadParts_FindsThePartsByTheirNumberAndCountsOnlyReadyPodsThatStay(t *testing.T) {
	set := func(name string, replicas int) kubeObject {
		var s kubeObject
		s.Metadata.Namespace, s.Metadata.Name, s.Spec.Replicas = "db", name, replicas
		return s
	}
	leaving := podOf("db", "store-3", "c", "store", true)
	leaving.Metadata.DeletionTimestamp = "2026-12-24T10:00:00Z"
	pods := []kubeObject{podOf("db", "store-0", "a", "store", true), podOf("db", "store-1", "a", "store", true),
		podOf("db", "store-2", "b", "store", false), leaving, podOf("other", "store-0", "b", "store", true)}

	parts := spreadParts(nil, []kubeObject{set("store", 3), set("pair", 2)}, pods, threeZones)

	require.Len(t, parts, 1, "the parts that ask for three")
	assert.Equal(t, "the StatefulSet db/store", parts[0].name)
	assert.Equal(t, "fsn1 2, nbg1 0, hel1 0", parts[0].counts([]string{"fsn1", "nbg1", "hel1"}))
	assert.False(t, parts[0].oneInEach([]string{"fsn1", "nbg1", "hel1"}), "one in each location")
}

func TestLonePods_NamesOnlyAPartWhoseOneReadyPodRunsInTheLocation(t *testing.T) {
	parts := clusterParts{zones: threeZones, pods: []kubeObject{podOf("n", "one-0", "a", "one", true), podOf("n", "two-0", "a", "two", true),
		podOf("n", "two-1", "b", "two", true), podOf("n", "far-0", "b", "far", true), podOf("n", "off-0", "a", "off", false)}}

	assert.Equal(t, []string{"n/one"}, parts.lonePods("fsn1"))
}

func TestLeaderLeases_LeavesOutHeartbeatsAndLapsedOnesAndFindsEachHoldersZone(t *testing.T) {
	now := time.Now()
	lease := func(namespace, name, holder string, renewed time.Time) kubeObject {
		var l kubeObject
		l.Metadata.Namespace, l.Metadata.Name, l.Spec.HolderIdentity = namespace, name, holder
		l.Spec.RenewTime = renewed.UTC().Format("2006-01-02T15:04:05.000000Z")
		return l
	}
	identity := lease("kube-system", "apiserver-1", "apiserver-1", now)
	identity.Metadata.Labels = map[string]string{"apiserver.kubernetes.io/identity": "kube-apiserver"}
	parts := clusterParts{zones: map[string]string{"node-1": "fsn1", "node-10": "nbg1"}, pods: []kubeObject{podOf("n", "ctl-x", "node-10", "ctl", true)},
		leases: []kubeObject{lease("kube-node-lease", "node-1", "node-1", now), identity, lease("n", "old", "ctl-x_1", now.Add(-time.Hour)),
			lease("n", "empty", "", now), lease("n", "ctl", "ctl-x_1", now)}}

	held := parts.leaderLeases(now)
	pod, _ := parts.holderZone("ctl-x_1")
	node, _ := parts.holderZone("node-10_4f")
	_, known := parts.holderZone("somebody")

	require.Len(t, held, 1, "the Leases of one active instance")
	assert.Equal(t, "ctl", held[0].Metadata.Name)
	assert.Equal(t, "nbg1", pod, "the zone of a holder named after its pod")
	assert.Equal(t, "nbg1", node, "the zone of a holder named after a node whose name begins with another's")
	assert.False(t, known, "a holder that names nothing on the cluster")
}

func TestPageObjects_LieInTheChecksOwnNamespaceAlone(t *testing.T) {
	z := newOutageWorld(t).check(t)

	objects := z.pageObjects("registry.example.org/web@sha256:abc", mirroredTools)

	for _, o := range objects {
		assert.Contains(t, o.path+"/", "/namespaces/"+outageNamespace+"/", "the place of the %v", o.obj["kind"])
	}
}

func TestPageObjects_HaveTheIngressCallThePagesServiceOverANewConnectionForEachRequest(t *testing.T) {
	applied := map[string]map[string]any{}
	for _, o := range newOutageWorld(t).check(t).pageObjects("registry.example.org/web@sha256:abc", mirroredTools) {
		applied[o.path] = o.obj
	}

	service := applied["/api/v1/namespaces/zone-outage-check/services/page"]
	transport := applied["/apis/traefik.io/v1alpha1/namespaces/zone-outage-check/serverstransports/page"]
	require.NotNil(t, transport, "the settings of the ingress's calls to the page")

	assert.Equal(t, map[string]string{"traefik.ingress.kubernetes.io/service.nativelb": "true",
		"traefik.ingress.kubernetes.io/service.serverstransport": "zone-outage-check-page@kubernetescrd"}, service["metadata"].(map[string]any)["annotations"])
	assert.Equal(t, map[string]any{"maxIdleConnsPerHost": -1}, transport["spec"], "a connection kept open would hold the ingress to one pod")
}

func TestPageObjects_ServeTheSamePodsASecondTimeWithoutTheSetting(t *testing.T) {
	applied := map[string]map[string]any{}
	for _, o := range newOutageWorld(t).check(t).pageObjects("registry.example.org/web@sha256:abc", mirroredTools) {
		applied[o.path] = o.obj
	}
	const inCheck = "/namespaces/zone-outage-check/"
	page, byPod := applied["/api/v1"+inCheck+"services/page"], applied["/api/v1"+inCheck+"services/page-by-pod"]
	require.NotNil(t, byPod, "the Service the ingress calls at its pods' addresses")

	files := applied["/api/v1"+inCheck+"configmaps/page"]["data"].(map[string]string)
	rule := applied["/apis/networking.k8s.io/v1"+inCheck+"ingresses/page"]["spec"].(map[string]any)["rules"].([]any)[0].(map[string]any)

	assert.NotContains(t, byPod["metadata"], "annotations", "the second Service")
	assert.Equal(t, page["spec"], byPod["spec"], "the pods behind both Services")
	assert.Equal(t, files["index.html"], files["page-by-pod"], "the text at both addresses")
	assert.Contains(t, rule["http"].(map[string]any)["paths"], map[string]any{"path": "/page-by-pod", "pathType": "Exact",
		"backend": map[string]any{"service": map[string]any{"name": "page-by-pod", "port": map[string]any{"number": 80}}}})
}
