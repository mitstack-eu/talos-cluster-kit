package robotcluster_test

// One call at a time begins or clears a step on the dedicated server, held by a Cloud firewall whose name no second call can take.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWorkerClaim_WhoseOwnersResetRobotStillHoldsAfterFiveMinutesEndsInOneWriteOfTheDiskWithNoUpdate(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	slow := e.OwnerStopsAtItsReset()

	slow.LetGo()
	<-slow.CarriedOut
	assert.Equal(t, "rescue", e.Robot.State(hel1Server).Booted, "the system the late reset boots, behind a firewall that lets no helper in")
	e.AnswerStep(robotclustertest.LoginFailed)
	e.HelperSilent = false
	e.SettlePresent()

	assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
	assert.Empty(t, e.Claims(), "the claims standing")
	assertNothingLeft(t, e, hel1Server)
}

func TestWorkerClaim_WhoseOwnersResetRobotHoldsUntilTheNextWriteFailsThatWriteWhichOnlyAnUpdateStartsAgain(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	slow := e.OwnerStopsAtItsReset()
	owned := e.Helpers()[0].ID
	e.AnswerStep(robotclustertest.LoginFailed)
	e.SubscribeUntil("the subscribes until the next write", func() bool { return e.WriteBegun() && e.Helpers()[0].ID != owned })
	e.HelperSilent = false
	require.Equal(t, "rescue", e.Robot.State(hel1Server).Booted, "the system the second instance writes from")

	e.InstallFails = errors.New("the connection to the rescue system was lost")
	passAMinute(e)
	slow.LetGo()
	<-slow.CarriedOut
	assert.Equal(t, "disk", e.Robot.State(hel1Server).Booted, "the system the late reset boots in the middle of the write")
	_, err := e.Settle()

	assertRefused(t, err, "worker-install-failed")
	assert.Equal(t, 1, e.Installed(), "the writes before an Update")
	e.InstallFails = nil
	require.NoError(t, sendUpdate(e, "job_again"), "the Update that names the server again")
	e.SettlePresent()
	assert.Equal(t, 2, e.Installed(), "the writes after the Update")
	assert.Empty(t, e.Claims(), "the claims standing")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_RecordsTheHelperACutOffCallLeftAndBeginsTheStepAgainWhenThatHelperCouldNotLogIn(t *testing.T) {
	t.Parallel()
	for step, before := range map[string]string{robotcluster.WorkerReading: robotcluster.WorkerReading, robotcluster.WorkerRunning: robotcluster.WorkerRead} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, instantBuild)
			e.SubscribeUntil("the subscribes until the step runs", func() bool {
				return len(e.Helpers()) == 1 && workerLabels(e)[robotcluster.KeyWorkerInstall] == step
			})
			left, sent := e.UnrecordHelper(before), e.Robot.Writes()

			e.EnsureOrWait("the subscribe after the call was cut off")

			assert.Equal(t, step, workerLabels(e)[robotcluster.KeyWorkerInstall], "the step recorded")
			assert.Equal(t, strconv.FormatInt(left.ID, 10), workerLabels(e)[robotcluster.KeyWorkerHelper], "the helper recorded")
			assert.Equal(t, sent, e.Robot.Writes(), "the changes sent to Robot")
			e.Robot.Settle()
			e.AnswerStep(robotclustertest.LoginFailed)
			e.EnsureOrWait("the subscribe that reads the failed login")
			e.SettlePresent()
			assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
			assertNothingLeft(t, e, hel1Server)
		})
	}
}

func TestSubscribe_DeletesAnUnrecordedHelperThatRunsAnotherStepThanTheOneItBegins(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SubscribeUntil("the subscribes until the read runs", func() bool { return len(e.Helpers()) == 1 })
	reads := workerLabels(e)[robotcluster.KeyWorkerMailbox]
	e.UntilWriteIsNext()
	labels := maps.Clone(e.Cloud.Servers[e.LeaveHelper(e.Sub)].Labels)
	labels[robotcluster.KeyWorkerInstall], labels[robotcluster.KeyWorkerMailbox] = robotcluster.WorkerReading, reads
	e.Cloud.Servers[e.Helpers()[0].ID].Labels = labels

	e.EnsureOrWait("the subscribe beside a helper that reads")

	assert.Empty(t, e.Helpers(), "the helpers standing")
	assert.Equal(t, robotcluster.WorkerRead, workerLabels(e)[robotcluster.KeyWorkerInstall], "the step recorded")
}

func TestSubscribe_OfAWrittenWorkerWhoseNetworkLabelsALateRequestPutBackRecordsItWrittenWithNothingSentToRobot(t *testing.T) {
	t.Parallel()
	for name, progress := range map[string]string{
		"reading":                               robotcluster.WorkerReading,
		"read":                                  robotcluster.WorkerRead,
		"running":                               robotcluster.WorkerRunning,
		"read, beside a firewall a helper left": robotcluster.WorkerRead,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, instantBuild)
			e.SubscribeUntil("the subscribes until the labels are written", func() bool { return workerLabels(e)[robotcluster.KeyWorkerInstall] == progress })
			late := maps.Clone(workerLabels(e))
			e.SettlePresent()
			written, sent, reads := workerLabels(e), e.Robot.Writes(), e.Reads()
			require.NoError(t, e.Cloud.SetNetworkLabels(context.Background(), e.Network().ID, late), "the late request")
			if strings.HasSuffix(name, "a helper left") {
				labels := e.Plane().Labels(robotcluster.RoleHelper)
				labels[robotcluster.KeyHelperOf] = e.Sub
				_, err := e.Cloud.CreateFirewall(context.Background(), controlplane.FirewallSpec{Name: robotcluster.RobotName(e.Sub) + "-helper", Labels: labels})
				require.NoError(t, err, "the firewall a helper left")
			}

			e.SettlePresent()

			healed := maps.Clone(workerLabels(e))
			healed[robotcluster.KeyWorkerInstallAt] = written[robotcluster.KeyWorkerInstallAt]
			assert.Equal(t, written, healed, "the network's labels, but for the time of the record")
			assert.Equal(t, sent, e.Robot.Writes(), "the changes sent to Robot")
			assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
			assert.Equal(t, reads, e.Reads(), "the hardware reads")
			assertNothingLeft(t, e, hel1Server)
		})
	}
}

func TestSubscribe_OfAWrittenWorkerShutsTheLoginALateRequestOpensToAHelperThatIsGone(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SubscribeUntil("the subscribes until the write runs", e.WriteBegun)
	late := e.Robot.Firewall(hel1Server)
	letIn := func() bool {
		return slices.ContainsFunc(e.Robot.Firewall(hel1Server).Input, func(r robot.Rule) bool { return r.DstPort == "22" && r.Action == "accept" })
	}
	require.True(t, letIn(), "the login the helper has while it writes: %+v", late.Input)
	e.SettlePresent()
	e.Robot.SetFirewall(hel1Server, late)

	e.SettlePresent()

	assert.False(t, letIn(), "the login once the worker is subscribed again: %+v", e.Robot.Firewall(hel1Server).Input)
	assertNothingLeft(t, e, hel1Server)
}

func TestWorkerClaim_ThatCannotBeReadIsRefusedByNameWithTheServerLeftAlone(t *testing.T) {
	t.Parallel()
	for name, edit := range map[string]func(labels map[string]string){
		"with no time":                 func(l map[string]string) { delete(l, robotclustertest.ClaimedAt) },
		"with a time that is none":     func(l map[string]string) { l[robotclustertest.ClaimedAt] = "yesterday" },
		"with a time still to come":    func(l map[string]string) { l[robotclustertest.ClaimedAt] = "9999999999" },
		"with no call's mark":          func(l map[string]string) { delete(l, controlplane.KeyMadeBy) },
		"with a role it does not know": func(l map[string]string) { l[controlplane.KeyRole] = "something-else" },
		"with no label at all":         func(l map[string]string) { clear(l) },
	} {
		for operation, begun := range map[string]func(e *robotclustertest.Env){
			"a subscribe that writes":             (*robotclustertest.Env).UntilWriteIsNext,
			"an unsubscribe while the write runs": (*robotclustertest.Env).UntilWrite,
			"an unsubscribe that names no server": writingThenUnnamed,
		} {
			t.Run(name+", by "+operation, func(t *testing.T) {
				t.Parallel()
				e := onHel1Server(t, instantBuild, optionalServer)
				begun(e)
				claim := e.ClaimAt(e.Now.Add(-time.Hour), edit)
				before, held := e.Robot.Writes(), e.Count(hel1Server)

				err := e.Ensure
				if strings.HasPrefix(operation, "an unsubscribe") {
					err = e.Delete
				}

				refused := refusedAs(t, err(), "worker-claim-unreadable")
				assert.Contains(t, refused.Detail, strconv.FormatInt(claim, 10), "the refusal names the firewall")
				assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot")
				assert.Equal(t, held, e.Count(hel1Server), "the Hetzner resources standing")
				assert.Equal(t, []int64{claim}, e.Claims(), "the claims standing")
			})
		}
	}
}

func optionalServer(e *robotclustertest.Env) { e.Config.DedicatedServerOptional = true }

// writingThenUnnamed drives e to the write of its dedicated server, which its next request names no more.
func writingThenUnnamed(e *robotclustertest.Env) {
	e.UntilWrite()
	e.Params[robotcluster.ParamRobotServer] = ""
}

func TestWorkerClaim_OfAnotherCallHoldsBackEveryOtherUntilItIsFiveMinutesOld(t *testing.T) {
	t.Parallel()
	unsubscribe := func(e *robotclustertest.Env) error {
		_, err := e.Cluster.Delete(context.Background(), e.Desired())
		return err
	}
	unsubscribed := func(t *testing.T, e *robotclustertest.Env) {
		t.Helper()
		require.NoError(t, e.Delete(), "the unsubscribe sent again")
		assert.Zero(t, e.Count(hel1Server), "Hetzner resources after the unsubscribe")
	}
	settled := func(t *testing.T, e *robotclustertest.Env) {
		t.Helper()
		e.SettlePresent()
		assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
		assertNothingLeft(t, e, hel1Server)
		assert.NotContains(t, strings.Join(e.OwnersKeys(), "\n"), "false", "the owner's keys")
	}
	for name, tc := range map[string]struct {
		begun func(e *robotclustertest.Env)
		call  func(e *robotclustertest.Env) error
		ended func(t *testing.T, e *robotclustertest.Env)
	}{
		"a subscribe that installs":           {(*robotclustertest.Env).UntilInstallIsNext, (*robotclustertest.Env).Ensure, settled},
		"a subscribe that writes":             {(*robotclustertest.Env).UntilWriteIsNext, (*robotclustertest.Env).Ensure, settled},
		"an unsubscribe while the write runs": {(*robotclustertest.Env).UntilWrite, unsubscribe, unsubscribed},
		"an unsubscribe that names no server": {writingThenUnnamed, unsubscribe, unsubscribed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, instantBuild, optionalServer, hostsPlatform(t))
			tc.begun(e)
			e.ClaimAt(e.Now, nil)
			before, files := e.Robot.Writes(), e.GitHub.RepoFiles(e.Repo())

			for _, wait := range []time.Duration{0, controlplane.InstallWait - time.Second} {
				e.Now = e.Now.Add(wait)
				err := tc.call(e)
				require.True(t, robotclustertest.Waiting(err), "the answer beside a claim %s old: %v", wait, err)
				assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot beside a claim %s old", wait)
				assert.Equal(t, files, e.GitHub.RepoFiles(e.Repo()), "the repository's files beside a claim %s old", wait)
				assert.Len(t, e.Claims(), 1, "the claims standing after %s", wait)
			}
			e.Now = e.Now.Add(time.Second)
			tc.ended(t, e)

			assert.Empty(t, e.Claims(), "the claims standing")
		})
	}
}

func TestWorkerClaim_WhoseAnswerWasLostIsItsOwnCallsAndTheWriteGoesOnAtOnce(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.UntilWriteIsNext()
	asked := 0
	e.Watch(robotclustertest.Watched{AfterClaim: func() error {
		asked++
		return &url.Error{Op: "Post", URL: "https://api.hetzner.cloud/v1/firewalls", Err: io.ErrUnexpectedEOF}
	}})

	e.EnsureOrWait("the subscribe whose claim's answer was lost")

	assert.Equal(t, 1, asked, "the claims the call made")
	assert.True(t, e.WriteBegun(), "whether the write has begun")
	assert.Empty(t, e.Claims(), "the claims standing")
}

func TestWorkerClaim_TakenAfterAnotherCallWentOnWithTheInstallIsGivenBackWithNothingChanged(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.UntilWriteIsNext()
	claimed := 0
	e.Watch(robotclustertest.Watched{BeforeClaim: func() {
		claimed++
		e.RecordWorker(map[string]string{robotcluster.KeyWorkerInstall: robotcluster.WorkerLost})
	}})
	before := e.Robot.Writes()

	err := e.Ensure()

	require.True(t, robotclustertest.Waiting(err), "the answer: %v", err)
	assert.Equal(t, 1, claimed, "the claims the call made")
	assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot")
	assert.Empty(t, e.Helpers(), "the helpers standing")
	assert.Equal(t, robotcluster.WorkerLost, workerLabels(e)[robotcluster.KeyWorkerInstall], "the progress the other call recorded")
	assert.Empty(t, e.Claims(), "the claims standing")
}

func TestSubscribe_ThatTakesAHelpersAnswerKeepsASecondCallFromTakingItToo(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SubscribeUntil("the subscribes until the write runs", e.WriteBegun)
	passAMinute(e)
	e.PlayHelpers()
	second, d := e.InstanceSending(robotclustertest.Providers), e.Desired()
	var answer error
	var sent int
	e.Watch(robotclustertest.Watched{BeforeDelete: sync.OnceFunc(func() {
		before := len(e.Robot.Writes())
		_, _, answer = second.EnsureResourcesOwning(context.Background(), d)
		sent = len(e.Robot.Writes()) - before
	})})

	e.EnsureOrWait("the subscribe that takes the write's answer")

	require.True(t, robotclustertest.Waiting(answer), "the second call's answer: %v", answer)
	assert.Zero(t, sent, "the changes the second call sent to Robot")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the write's record")
	assert.Empty(t, e.Claims(), "the claims standing")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_ThatFindsItsServerTakenDeletesTheHelperACutOffCallLeftAndRefuses(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SubscribeUntil("the subscribes until the read runs", func() bool { return len(e.Helpers()) == 1 })
	e.UnrecordHelper(robotcluster.WorkerReading)
	e.Robot.EditServer(hel1Server, func(_ *robottest.Server, st *robottest.State) { st.Name = "mitstack-sub-another" })
	before := e.Robot.Writes()

	err := e.Ensure()

	assertRefused(t, err, "server-taken")
	assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot")
	assert.Empty(t, e.Helpers(), "the helpers standing")
	assert.Empty(t, helperFirewalls(e), "the helper firewalls standing")
}

func TestSubscribe_TakesAHelpersAnswerWhileTheNodeReportsCannotBeRead(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SubscribeUntil("the subscribes until the write runs", e.WriteBegun)
	passAMinute(e)
	e.PlayHelpers()
	e.Config.NodeReports = func(context.Context, contract.Desired, string) ([]observe.NodeReport, error) {
		return nil, errors.New("the platform answered 503")
	}
	e.Restart()

	_ = e.Ensure()

	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the write's record")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_ThatBeginsAStepOnTheServerEndsWithinAVerbHoweverLongItsCallerWaits(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.UntilWriteIsNext()
	var left time.Duration
	e.Watch(robotclustertest.Watched{BeforeHelper: func(ctx context.Context) {
		if at, ok := ctx.Deadline(); ok {
			left = time.Until(at)
		}
	}})

	e.EnsureOrWait("the subscribe that writes")

	assert.Positive(t, left, "the time left when the helper is ordered, zero without a limit")
	assert.LessOrEqual(t, left, contract.VerbTimeout, "the time left when the helper is ordered")
}

func TestWorkerClaim_BesideAWrittenServerStandsWhileItsCallMayRunAndIsThenDeletedByTheNextSubscribeWithNothingSentToRobot(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SettlePresent()
	left := e.ClaimAt(e.Now, nil)
	before := e.Robot.Writes()

	require.NoError(t, e.Ensure(), "the subscribe beside another call's claim")
	assert.Equal(t, contract.Present, e.Observe().State, "the observe beside another call's claim")
	assert.Equal(t, []int64{left}, e.Claims(), "the claims standing while the call may run")
	e.Now = e.Now.Add(controlplane.InstallWait)
	assert.Contains(t, e.Observe().StatusDetail, fmt.Sprintf("the next subscribe takes the step to delete firewall %d, ", left), "the observe beside a claim left over")
	e.SettlePresent()

	assert.Empty(t, e.Claims(), "the claims standing")
	assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot")
	assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
}

func TestWorkerClaim_OfARunningSubscribeOutlastsOneThatNamesNoServerAndHoldsOnlyTheCloudToken(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	goOn, _ := e.SubscribeHeld(2)
	claims := e.Claims()
	require.Len(t, claims, 1, "the claim of the running subscribe")
	e.Params[robotcluster.ParamRobotServer], e.NoRobotLogin = "", true

	e.EnsureOrWait("the subscribe that names no server")

	assert.Equal(t, claims, e.Claims(), "the claims standing while the first subscribe runs")
	goOn()
	assert.Empty(t, e.Claims(), "the claims standing once it ended")
}

func TestWorkerClaim_IsGivenBackWhenItsCallsTimeEndsWithNoRequestToAProviderUnanswered(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		ending func(end func()) robotclustertest.Watched
		begun  bool
	}{
		"once the write is recorded": {func(end func()) robotclustertest.Watched {
			return robotclustertest.Watched{AfterLabels: end}
		}, true},
		"before the write begins": {func(end func()) robotclustertest.Watched {
			return robotclustertest.Watched{AfterClaim: func() error { end(); return nil }}
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, instantBuild)
			e.UntilWriteIsNext()
			ctx, end := context.WithCancel(t.Context())
			defer end()
			e.Watch(tc.ending(end))

			_, _, err := e.InstanceSending(robotclustertest.Providers).EnsureResourcesOwning(ctx, e.Desired())

			require.ErrorIs(t, ctx.Err(), context.Canceled, "precondition: the call's time, whose answer was %v", err)
			assert.Equal(t, tc.begun, e.WriteBegun(), "whether the write has begun")
			assert.Empty(t, e.Claims(), "the claims standing")
		})
	}
}

func TestUpgrade_OfARunningClusterWhoseServerIsWrittenMakesNoClaimAndAsksRobotOnlyWhatItAskedBefore(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SettlePresent()
	// An unreadable claim stands in the way, so an Update that made one of its own would be refused.
	taken := e.ClaimAt(e.Now, func(l map[string]string) { clear(l) })
	before := len(e.Robot.Requests())

	require.NoError(t, sendUpdate(e, "job_next"), "the Update")

	var asked []string
	for _, r := range e.Robot.Requests()[before:] {
		asked = append(asked, r.Method+" "+r.Path)
	}
	assert.Equal(t, []string{"GET /server/2100001", "GET /vswitch", "GET /vswitch/12345", "GET /firewall/2100001", "GET /server/2100001", "GET /vswitch"},
		asked, "the requests the Update sends to Robot")
	e.SettlePresent()
	assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
	assert.Equal(t, []int64{taken}, e.Claims(), "the firewalls under the claim's name")
}
