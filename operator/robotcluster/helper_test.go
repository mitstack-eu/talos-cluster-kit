package robotcluster_test

// A helper Cloud server runs each read and write of the dedicated server, reaching only that server and its mailbox, and
// nothing it began stands once its step ends, fails, or the cluster is unsubscribed.

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// untilHelper drives a subscribe until one helper stands with the network recording progress.
func untilHelper(t *testing.T, e *robotclustertest.Env, progress string) {
	t.Helper()
	begun := func() bool {
		return len(e.Helpers()) == 1 && e.Network().Labels[robotcluster.KeyWorkerInstall] == progress
	}
	first, last := e.DrivenUntil("subscribe", begun)
	require.NoError(t, first.Err(), "the subscribe")
	require.True(t, begun(), "the drive ended before a helper stood with the worker's progress %q: %s", progress, last.Detail)
}

func helperFirewalls(e *robotclustertest.Env) []*controlplane.Firewall {
	var out []*controlplane.Firewall
	for _, fw := range e.Cloud.Firewalls {
		if fw.Labels[robotcluster.KeyHelperOf] != "" {
			out = append(out, fw)
		}
	}
	return out
}

// assertNothingLeft checks no helper, helper firewall, open mailbox, rescue boot or rescue key outlived the step, and
// the server holds its worker firewall again.
func assertNothingLeft(t *testing.T, e *robotclustertest.Env, server int64) {
	t.Helper()
	assert.Empty(t, e.Helpers(), "helpers standing")
	assert.Empty(t, helperFirewalls(e), "helper firewalls standing")
	assert.Zero(t, e.Mail.Open(), "mailboxes open")
	assert.False(t, e.Robot.State(server).RescueActive, "the server's rescue boot")
	for _, key := range e.Robot.Keys() {
		assert.NotContains(t, key.Name, "rescue", "a rescue key Robot still holds")
	}
	assert.True(t, robotcluster.HoldsWorkerRules(e.Robot.Firewall(server), robotcluster.WorkerFirewallFor(e.Plane(), server)),
		"the Robot firewall: %+v", e.Robot.Firewall(server))
}

func TestSubscribe_BuildsAndInstallsWithNoEgressAddressInTheOperatorsEnvironment(t *testing.T) {
	t.Setenv("MITSTACK_EGRESS_IPV4", "")
	require.NoError(t, os.Unsetenv("MITSTACK_EGRESS_IPV4"))

	e := subscribedOnHel1(t)

	assert.Equal(t, robotcluster.WorkerWritten, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
	assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
}

func TestSubscribe_TheHelperTakesNoInboundPacketAndReachesOnlyTheServersRescueSSHAndItsMailbox(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	untilHelper(t, e, robotcluster.WorkerReading)

	helper := e.Helpers()[0]
	spec := e.Cloud.SpecFor(t, robotcluster.RoleHelper)
	require.Len(t, spec.FirewallIDs, 1, "the helper's firewalls")
	fw := e.Cloud.Firewalls[spec.FirewallIDs[0]]
	mailbox := netip.MustParseAddrPort(strings.TrimPrefix(e.Mail.URL, "http://"))

	assert.ElementsMatch(t, []netip.AddrPort{netip.MustParseAddrPort("203.0.113.50:22"), mailbox}, fw.Outbound, "the helper's outbound addresses")
	assert.Zero(t, fw.RuleCount-len(fw.Outbound), "the helper firewall's inbound rules")
	assert.Empty(t, spec.NetworkIDs, "the helper's networks, which keep it off the cluster's")
	assert.NotContains(t, spec.Labels, controlplane.KeySubscription, "the helper's labels, which keep it outside the cluster's resources")
	assert.Equal(t, e.Sub, spec.Labels[robotcluster.KeyHelperOf], "the subscription the helper serves")
	var window []robot.Rule
	for _, rule := range e.Robot.Firewall(hel1Server).Input {
		if rule.DstPort == "22" {
			window = append(window, rule)
		}
	}
	require.Len(t, window, 1, "the Robot firewall's port 22 rules: %+v", e.Robot.Firewall(hel1Server))
	assert.Equal(t, helper.PublicIPv4+"/32", window[0].SrcIP, "the one address the server's rescue system admits")
}

func TestSubscribe_AHelperThatFailsToStartLeavesNoHelperMailboxRescueBootOrRescueKeyAndTheServerBehindTheWorkersFirewall(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, func(e *robotclustertest.Env) {
		e.Cloud.FailCreate[robotcluster.RoleHelper] = errors.New("the location is out of capacity")
	})

	_, err := e.Settle()

	require.ErrorContains(t, err, "the location is out of capacity", "the subscribe")
	assert.Empty(t, e.Network().Labels[robotcluster.KeyWorkerHelper], "the helper the network records")
	assert.Empty(t, e.Helpers(), "helpers standing")
	assert.Empty(t, helperFirewalls(e), "helper firewalls standing")
	assert.Zero(t, e.Mail.Open(), "mailboxes open")
	assert.False(t, e.Robot.State(hel1Server).RescueActive, "the server's rescue boot")
	assert.Equal(t, robotcluster.WorkerFirewallFor(e.Plane(), hel1Server).Input, e.Robot.Firewall(hel1Server).Input,
		"the server's inbound rules, the worker's own that Begin wrote before the helper, with no rescue window")
	_, settled := e.Driven("subscribe")
	require.False(t, settled.Pending, "the cluster did not settle once a helper could start: %s", settled.Detail)
	assert.Equal(t, robotcluster.WorkerWritten, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
}

func TestUnsubscribe_WhileAHelperWritesDeletesTheHelperAndItsMailboxAndReturnsTheServersBoot(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	untilWrite(t, e)
	resets := len(e.Robot.FirewallsAtReset(hel1Server))

	require.NoError(t, e.Delete())

	assert.Len(t, e.Robot.FirewallsAtReset(hel1Server), resets+1, "resets of the server by the unsubscribes, which wait on Robot over several calls")
	assert.Empty(t, e.Helpers(), "helpers standing after the unsubscribe")
	assert.Empty(t, helperFirewalls(e), "helper firewalls standing after the unsubscribe")
	assert.Zero(t, e.Mail.Open(), "mailboxes open after the unsubscribe")
	assert.False(t, e.Robot.State(hel1Server).RescueActive, "the server's rescue boot after the unsubscribe")
	assert.Equal(t, "disk", e.Robot.State(hel1Server).Booted, "the system the server runs after the unsubscribe")
	assert.Zero(t, e.Count(hel1Server), "Hetzner resources after the unsubscribe")
}

func TestSubscribe_AHelperPastTheProjectsServerLimitIsRefusedNamingTheLimitAndLeavesTheServerUntouched(t *testing.T) {
	t.Parallel()
	limit := &controlplane.Refusal{Class: "server-limit-reached", Message: "Hetzner refused to create the server: server limit exceeded"}
	e := onHel1Server(t, func(e *robotclustertest.Env) { e.Cloud.FailCreate[robotcluster.RoleHelper] = limit })
	before := e.Robot.State(hel1Server)

	_, err := e.Settle()

	refused := refusedAs(t, err, "server-limit-reached")
	assert.Contains(t, refused.Detail, "server limit exceeded", "the refusal names the limit")
	after := e.Robot.State(hel1Server)
	assert.Empty(t, e.Robot.FirewallsAtReset(hel1Server), "resets of the dedicated server")
	assert.Equal(t, before.Booted, after.Booted, "the system the server runs")
	assert.False(t, after.RescueActive, "the server's rescue boot")
	assert.Empty(t, e.Helpers(), "helpers standing")
	assert.Zero(t, e.Mail.Open(), "mailboxes open")
	for _, key := range e.Robot.Keys() {
		assert.NotContains(t, key.Name, "rescue", "a rescue key Robot still holds")
	}
}

func TestSubscribe_AWriteWhoseHelperOutlivesItsCleanUpIsRecordedWrittenAndTheNextCallDeletesItWithNoFurtherReset(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	untilWrite(t, e)
	e.PlayHelpers()
	e.Cloud.FailDelete = errors.New("Hetzner refused the delete")

	_, err := e.Settle()

	require.Error(t, err, "the call whose helper outlived its clean-up")
	assert.Equal(t, robotcluster.WorkerWritten, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
	resets := len(e.Robot.FirewallsAtReset(hel1Server))
	_, settled := e.Driven("subscribe")
	require.False(t, settled.Pending, "the cluster did not settle once the helper could be deleted: %s", settled.Detail)
	assert.Equal(t, resets, len(e.Robot.FirewallsAtReset(hel1Server)), "resets after the write's own")
	assert.Equal(t, 1, e.Installed(), "the writes")
	assert.Equal(t, "disk", e.Robot.State(hel1Server).Booted, "the system the server runs")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_ARescueSystemRobotNamesNoHostKeyForGetsNoSecretFromTheHelper(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.Robot.HostKeys = nil
	untilWrite(t, e)

	require.NotEmpty(t, e.Helpers(), "the helper of the write")
	for _, h := range e.Helpers() {
		for _, secret := range []string{e.HetznerToken, robotclustertest.GitHubToken, robottest.Password, e.Mail.Token} {
			assert.NotContains(t, e.Cloud.UserData[h.ID], secret, "helper %d's user data, which holds the step it runs", h.ID)
		}
	}
}

func TestPendingLabels_RecordWhetherTheStepAdoptedTheServerAndStillOwesItsReset(t *testing.T) {
	for _, p := range []robot.Pending{
		{Helper: 7, Mailbox: "box-1", Prepared: true, Booted: true},
		{Helper: 7, Mailbox: "box-1", Prepared: true, Booted: false},
		{Helper: 7, Mailbox: "box-1", Prepared: false, Booted: false},
	} {
		labels, err := robotcluster.PendingLabels(p)
		require.NoError(t, err)

		got, ok := robotcluster.PendingStep(labels)
		require.True(t, ok, "the step the labels %v record", labels)
		assert.Equal(t, p, got, "the step read back from %v", labels)
		left, err := robotcluster.LeftPending(labels)
		require.NoError(t, err)
		assert.Equal(t, p, left, "the step left, read back from %v", labels)
	}
}

func TestPendingLabels_RecordAStepThatOpenedNoMailboxSoTheNextCallStillOwesItsClearing(t *testing.T) {
	p := robot.Pending{Prepared: false, Booted: false}

	labels, err := robotcluster.PendingLabels(p)

	require.NoError(t, err, "the labels of a step that opened no mailbox")
	assert.Equal(t, "0", labels[robotcluster.KeyWorkerHelper], "the helper label, which marks the step left")
	assert.NotContains(t, labels, robotcluster.KeyWorkerMailbox, "the mailbox label")
	_, taking := robotcluster.PendingStep(labels)
	assert.False(t, taking, "a step with no helper is no step to take an answer from")
	left, err := robotcluster.LeftPending(labels)
	require.NoError(t, err)
	assert.Equal(t, p, left, "the step left, read back from %v", labels)
}

func TestSubscribe_ABeginWhoseRecordFailsAbandonsItsStepAndTheNextSubscribeLeavesNothing(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	e.Cloud.FailLabelsHolding = map[string]error{robotcluster.KeyWorkerHelper: errors.New("the network update was refused by the test")}

	_, last := e.DrivenUntil("subscribe", func() bool { return len(e.Cloud.FailLabelsHolding) == 0 })
	require.ErrorContains(t, last.Err(), "refused by the test", "the subscribe whose record failed")
	assert.Empty(t, e.Helpers(), "helpers standing after the failed record")
	assert.Equal(t, "disk", e.Robot.State(hel1Server).Booted, "the system the server runs")
	e.Robot.Settle()
	_, err := e.Settle()
	require.NoError(t, err, "the subscribes after Robot applied the firewall the clean-up wrote")

	assert.NotContains(t, e.Network().Labels, robotcluster.KeyWorkerHelper, "the helper the network records")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_AHelperWhoseTypeIsSoldOutInItsLocationStartsOnTheNextTypeHetznerSellsThere(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, func(e *robotclustertest.Env) {
		e.Cloud.SoldOutIn = map[string][]string{"hel1": {"cx23", "cx33"}}
	})

	untilHelper(t, e, robotcluster.WorkerReading)

	assert.Equal(t, "cpx22", e.Helpers()[0].ServerType, "the helper's server type")
}

func TestLeftPending_TakesAStepRecordedBeforeTheseLabelsAsAdoptedAndOwingItsReset(t *testing.T) {
	left, err := robotcluster.LeftPending(map[string]string{robotcluster.KeyWorkerHelper: "7", robotcluster.KeyWorkerMailbox: "box-1"})

	require.NoError(t, err)
	assert.Equal(t, robot.Pending{Helper: 7, Mailbox: "box-1", Prepared: true, Booted: true}, left)
}

func TestLeftPending_RefusesAHelperLabelThatIsNoServerID(t *testing.T) {
	_, err := robotcluster.LeftPending(map[string]string{robotcluster.KeyWorkerHelper: "seven", robotcluster.KeyWorkerMailbox: "box-1"})

	require.ErrorContains(t, err, "seven")
}

func TestSubscribe_DeletesAHelperOfItsSubscriptionALostCallLeftAndKeepsAnotherSubscriptionsHelper(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	ctx := context.Background()
	orphan := func(sub string) int64 {
		labels := map[string]string{controlplane.KeyBlock: e.Config.Block, robotcluster.KeyHelperOf: sub, controlplane.KeyRole: string(robotcluster.RoleHelper)}
		fw, err := e.Cloud.CreateFirewall(ctx, controlplane.FirewallSpec{Name: sub + "-helper", Labels: labels})
		require.NoError(t, err)
		servers, err := e.Cloud.CreateServers(ctx, controlplane.ServerSpec{Name: sub + "-helper", ServerType: "cx23", Location: "hel1",
			Image: robotcluster.HelperImage, FirewallIDs: []int64{fw.ID}, PublicIPv4: true, Labels: labels})
		require.NoError(t, err)
		return servers[0].ID
	}
	own, other := orphan(e.Sub), orphan("sub_ffffffffffff")

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.NotContains(t, e.Cloud.Servers, own, "the helper a lost call of this subscription left")
	assert.Contains(t, e.Cloud.Servers, other, "another subscription's helper")
	assert.Len(t, helperFirewalls(e), 1, "helper firewalls, another subscription's alone")
}

func TestSubscribe_AReadWhoseHelperNeverAnsweredBeginsAgainAndTheNextAnswerIsTaken(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	untilHelper(t, e, robotcluster.WorkerReading)
	first := e.Helpers()[0].ID
	e.HelperSilent = true
	e.PlayHelpers()
	e.HelperSilent = false
	e.Mail.Advance(16 * time.Minute)
	e.Robot.Settle()

	again := e.Post("subscribe")

	require.NoError(t, again.Err(), "the subscribe once the read's mailbox expired")
	assert.NotContains(t, e.Cloud.Servers, first, "the silent read's helper")
	assert.Equal(t, "1", e.Network().Labels[robotcluster.KeyWorkerEmpty], "the reads that went unanswered")
	_, settled := e.Driven("subscribe")
	require.False(t, settled.Pending, "the cluster did not settle after the read began again: %s", settled.Detail)
	assert.Equal(t, 1, e.Reads(), "the reads answered")
	assert.NotContains(t, e.Network().Labels, robotcluster.KeyWorkerEmpty, "the unanswered reads, once one was answered")
}

func TestSubscribe_ThreeReadsWhoseHelpersNeverAnsweredRecordTheInstallFailedAndLeaveNothingStanding(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	untilHelper(t, e, robotcluster.WorkerReading)
	e.HelperSilent = true

	for i := range 3 {
		if len(e.Helpers()) == 0 {
			e.Robot.Settle()
			e.Post("subscribe")
		}
		require.Len(t, e.Helpers(), 1, "helpers standing for silent read %d", i+1)
		e.PlayHelpers()
		e.Mail.Advance(16 * time.Minute)
		e.Robot.Settle()
		e.Post("subscribe")
	}

	assert.Equal(t, robotcluster.WorkerFailed, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress after three silent reads")
	refusedAs(t, e.Ensure(), "worker-install-failed")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_AWriteWhoseImageServerGaveNoAnswerReadsAgainAndWritesFromTheSameImageServer(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	untilWrite(t, e)
	e.ImageServerSilent = true
	e.PlayHelpers()
	e.ImageServerSilent = false

	_, settled := e.Driven("subscribe")

	require.False(t, settled.Pending, "the cluster did not settle after the image server's silence: %s", settled.Detail)
	assert.Equal(t, robotcluster.WorkerWritten, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
	assert.Equal(t, 2, e.Installed(), "the writes, the silent one and the one that wrote")
	assert.Len(t, e.ImageServerRuns(), 1, "the image server Job runs, the first image server serving the second write")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_AWriteThatFindsTheServersCardChangedIsRefusedAndDeletesTheImageServer(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	untilWrite(t, e)
	e.WorkerCard = "02:00:00:00:00:99"
	e.PlayHelpers()

	_, err := e.Settle()

	refusedAs(t, err, "worker-card-changed")
	assert.Equal(t, robotcluster.WorkerFailed, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
	assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "the image server a refused write leaves")
	assertNothingLeft(t, e, hel1Server)

	_, again := e.Settle()

	refusedAs(t, again, "worker-card-changed")
}

// It sets the log's output, which no other test may write to meanwhile, so it runs alone.
func TestSubscribe_AServerWhoseRescueSystemBootedByLegacyBIOSIsRefusedBeforeAnyImageAndTheLogSaysWhy(t *testing.T) {
	var logged bytes.Buffer
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	e := onHel1Server(t, func(e *robotclustertest.Env) { e.LegacyBIOS = true })

	_, err := e.Settle()

	refusedAs(t, err, "worker-install-failed")
	assert.Contains(t, logged.String(), "booted its rescue system by legacy BIOS", "the operator's log")
	assert.Zero(t, e.Installed(), "the writes of a server the image cannot boot")
	assert.Empty(t, e.ImageServerRuns(), "image server Job runs for a server the image cannot boot")
	assertNothingLeft(t, e, hel1Server)
}

// assertLeftRecorded checks the network records helper as left by a clean-up whose own reset already landed.
func assertLeftRecorded(t *testing.T, e *robotclustertest.Env, helper int64) {
	t.Helper()
	labels := e.Network().Labels
	assert.Equal(t, strconv.FormatInt(helper, 10), labels[robotcluster.KeyWorkerHelper], "the helper the clean-up left")
	assert.Equal(t, "false", labels[robotcluster.KeyWorkerBooted], "whether the step still owes its reset")
	assert.Equal(t, "disk", e.Robot.State(hel1Server).Booted, "the system the server runs once the clean-up reset it")
}

func TestSubscribe_ATakenReadWhoseOutcomeGoesUnrecordedAfterItsCleanUpFailedRecordsTheResetTheCleanUpMade(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	untilHelper(t, e, robotcluster.WorkerReading)
	helper := e.Helpers()[0].ID
	e.PlayHelpers()
	e.Cloud.FailDeleteOf = map[controlplane.Role]error{robotcluster.RoleHelper: errors.New("Hetzner refused the delete")}
	require.Len(t, e.VSwitches(), 1, "the subscription's vSwitches")
	e.Robot.AddVSwitch(robotcluster.RobotName(e.Sub), 4001, false)

	taken := e.Post("subscribe")

	require.ErrorContains(t, taken.Err(), "vSwitches are named", "the call that took the read")
	assertLeftRecorded(t, e, helper)
}

func TestSubscribe_ATakenReadWhoseOutcomeWriteFailsAfterItsCleanUpFailedStillRecordsTheResetTheCleanUpMade(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	untilHelper(t, e, robotcluster.WorkerReading)
	helper := e.Helpers()[0].ID
	e.PlayHelpers()
	e.Cloud.FailDeleteOf = map[controlplane.Role]error{robotcluster.RoleHelper: errors.New("Hetzner refused the delete")}
	e.Cloud.FailLabelsHolding = map[string]error{robotcluster.KeyWorkerMAC: errors.New("the network update was refused by the test")}

	taken := e.Post("subscribe")

	require.ErrorContains(t, taken.Err(), "refused by the test", "the call that took the read")
	assertLeftRecorded(t, e, helper)
}

func TestSubscribe_ABeginWhoseRecordAndCleanUpBothFailRecordsWhatTheCleanUpLeftAndTheNextCallClearsIt(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	e.Cloud.FailLabelsHolding = map[string]error{robotcluster.KeyWorkerHelper: errors.New("the network update was refused by the test")}
	e.Cloud.FailDeleteOf = map[controlplane.Role]error{robotcluster.RoleHelper: errors.New("Hetzner refused the delete")}

	_, last := e.DrivenUntil("subscribe", func() bool { return len(e.Cloud.FailLabelsHolding) == 0 })

	require.ErrorContains(t, last.Err(), "refused by the test", "the subscribe whose record failed")
	require.Len(t, e.Helpers(), 1, "the helper whose delete failed")
	assertLeftRecorded(t, e, e.Helpers()[0].ID)
	_, settled := e.Driven("subscribe")
	require.False(t, settled.Pending, "the cluster did not settle once the helper could be deleted: %s", settled.Detail)
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_AReadOutlivesARestartOfTheOperatorOnTheOneHelperItBeganAndItsRescueKeyOpensNothingAfter(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	untilHelper(t, e, robotcluster.WorkerReading)
	reading := e.Helpers()[0].ID
	e.Restart()

	_, settled := e.Driven("subscribe")

	require.NoError(t, settled.Err(), "the settle check after the restart")
	require.False(t, settled.Pending, "the cluster did not settle after the restart: %s", settled.Detail)
	assert.Equal(t, 1, e.Reads(), "the reads, the one begun before the restart alone")
	assert.NotContains(t, e.Cloud.Servers, reading, "the read's helper")
	assertNothingLeft(t, e, hel1Server)
}

// assertOneWaitEach checks no call waited on more than one Hetzner Cloud action or polled Robot at all, which keeps each
// inside the platform's two-minute verb timeout.
func assertOneWaitEach(t *testing.T, answers []robotclustertest.Answer) {
	t.Helper()
	for _, a := range answers {
		assert.LessOrEqual(t, a.Waits, 1, "the %s answering %q waited on %d Hetzner actions", a.Op, a.Detail, a.Waits)
		assert.Zero(t, a.RobotPolls, "the %s answering %q polled Robot %d times", a.Op, a.Detail, a.RobotPolls)
	}
}

func TestSubscribe_EachCallOfTheWorkersInstallWaitsOnOneHetznerActionAtMostAndLeavesNoImageServer(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)

	settled := e.SettleHooks(nil)

	require.NoError(t, settled.Err(), "the settle")
	require.False(t, settled.Pending, "the cluster did not settle: %s", settled.Detail)
	assertOneWaitEach(t, e.Answers())
	assert.Equal(t, robotcluster.WorkerWritten, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
	assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "image servers once the worker is written")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_AFailedWriteDeletesItsImageServerBeforeItsRefusalWaitingOnOneHetznerActionAtMostPerCall(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	untilWrite(t, e)
	e.WorkerCard = "02:00:00:00:00:99"
	e.PlayHelpers()
	before := len(e.Answers())

	var refused robotclustertest.Answer
	for range 5 {
		if refused = e.Post("subscribe"); refused.Err() != nil {
			break
		}
	}

	require.Error(t, refused.Err(), "the subscribes after the failed write ended in no refusal")
	assert.Contains(t, refused.Detail, "worker-card-changed", "the refusal")
	assertOneWaitEach(t, e.Answers()[before:])
	assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "the image server a refused write leaves")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_AFailedWriteWhoseServerIsThenCancelledStillDeletesItsImageServerBeforeItsRefusal(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	untilWrite(t, e)
	e.InstallFails = errors.New("the rescue system never answered")
	e.PlayHelpers()
	require.NoError(t, e.Ensure(), "the subscribe that takes the failed write's answer")
	require.NotEmpty(t, e.ByRole(robotcluster.RoleImageServer), "the failed write's image server before its server is cancelled")
	e.Robot.EditServer(hel1Server, func(s *robottest.Server, _ *robottest.State) { s.Cancelled = true })

	deleting := e.Ensure()
	refused := e.Ensure()

	require.NoError(t, deleting, "the subscribe after the cancel deletes the failed write's image server")
	assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "the image server a failed write leaves once its server is cancelled")
	refusedAs(t, refused, "worker-install-failed")
}

func TestSubscribe_AStartThatDeletesAHelperALostCallLeftWaitsOnThatDeleteAloneAndStartsInTheNextCall(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	labels := map[string]string{controlplane.KeyBlock: e.Config.Block, robotcluster.KeyHelperOf: e.Sub, controlplane.KeyRole: string(robotcluster.RoleHelper)}
	ctx := context.Background()
	fw, err := e.Cloud.CreateFirewall(ctx, controlplane.FirewallSpec{Name: e.Sub + "-helper", Labels: labels})
	require.NoError(t, err)
	servers, err := e.Cloud.CreateServers(ctx, controlplane.ServerSpec{Name: e.Sub + "-helper", ServerType: "cx23", Location: "hel1",
		Image: robotcluster.HelperImage, FirewallIDs: []int64{fw.ID}, PublicIPv4: true, Labels: labels})
	require.NoError(t, err)

	settled := e.SettleHooks(nil)

	require.NoError(t, settled.Err(), "the settle")
	require.False(t, settled.Pending, "the cluster did not settle: %s", settled.Detail)
	assertOneWaitEach(t, e.Answers())
	assert.NotContains(t, e.Cloud.Servers, servers[0].ID, "the helper a lost call left")
	assertNothingLeft(t, e, hel1Server)
}
