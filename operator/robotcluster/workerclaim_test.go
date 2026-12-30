package robotcluster_test

// One call at a time begins or clears a step on the dedicated server, held by a Cloud firewall whose name no second call can take.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

const (
	workerClaim controlplane.Role = "worker-claim"
	claimedAt                     = "mitstack.dev/claimed-at"
)

// claimAt stands a claim another call made at the time at, with its labels changed by edit when edit is not nil.
func claimAt(t *testing.T, e *robotclustertest.Env, at time.Time, edit func(labels map[string]string)) int64 {
	t.Helper()
	labels := e.Plane().Labels(workerClaim)
	labels[controlplane.KeyMadeBy], labels[claimedAt] = "another-call", strconv.FormatInt(at.Unix(), 10)
	if edit != nil {
		edit(labels)
	}
	fw, err := e.Cloud.CreateFirewall(context.Background(), controlplane.FirewallSpec{Name: e.Plane().Name(workerClaim), Labels: labels})
	require.NoError(t, err, "the claim of another call")
	return fw.ID
}

func claims(e *robotclustertest.Env) []int64 {
	var ids []int64
	for id, fw := range e.Cloud.Firewalls {
		if fw.Name == e.Plane().Name(workerClaim) {
			ids = append(ids, id)
		}
	}
	return ids
}

// untilWriteIsNext subscribes until the next call begins the write of the dedicated server.
func untilWriteIsNext(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	for range 240 {
		if len(e.ByRole(robotcluster.RoleImageServer)) > 0 {
			return
		}
		e.EnsureOrWait("a subscribe before the image server stands")
		passAMinute(e)
	}
	t.Fatalf("no image server stands after 240 subscribes: %v", e.EventsSoFar())
}

func writeBegun(e *robotclustertest.Env) bool {
	return len(e.Helpers()) == 1 && workerLabels(e)[robotcluster.KeyWorkerInstall] == robotcluster.WorkerRunning
}

// heldReset carries out the first reset its instance sends only once letGo runs, however long ago that instance stopped waiting.
type heldReset struct {
	reached, goOn, carriedOut chan struct{}
	letGo                     func()
	first                     sync.Once
	sent                      atomic.Int64
}

func (h *heldReset) RoundTrip(r *http.Request) (*http.Response, error) {
	// net/http sends no request of a call that has ended.
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	h.sent.Add(1)
	held := false
	if strings.HasPrefix(r.URL.Path, "/reset/") {
		h.first.Do(func() { held = true })
	}
	if !held {
		return robotclustertest.Providers.RoundTrip(r)
	}
	defer close(h.carriedOut)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	late := r.Clone(context.WithoutCancel(r.Context()))
	late.Body = io.NopCloser(bytes.NewReader(body))
	close(h.reached)
	<-h.goOn
	return robotclustertest.Providers.RoundTrip(late)
}

const loginFailed = "exit 255\nssh: connect to host 203.0.113.50 port 22: Connection timed out\n"

// answerStep deposits answer as the helper of the step the network records.
func answerStep(t *testing.T, e *robotclustertest.Env, answer string) {
	t.Helper()
	require.NoError(t, e.Mail.Deposit(workerLabels(e)[robotcluster.KeyWorkerMailbox], []byte(answer)), "the helper's deposit")
}

// ownerStopsAtItsReset is a write whose owner's call ended while Robot still holds its reset, which a second instance
// goes on with once the owner's claim is old; no helper logs in while HelperSilent stands.
func ownerStopsAtItsReset(t *testing.T) (*robotclustertest.Env, *heldReset) {
	t.Helper()
	e := onHel1Server(t, instantBuild)
	untilWriteIsNext(t, e)
	slow := &heldReset{reached: make(chan struct{}), goOn: make(chan struct{}), carriedOut: make(chan struct{})}
	owner, d := e.InstanceSending(robotclustertest.Changes(slow)), e.Desired()
	slow.letGo = sync.OnceFunc(func() { close(slow.goOn) })
	t.Cleanup(slow.letGo)
	ctx, end := context.WithCancel(context.Background())
	defer end()
	ended := make(chan error, 1)
	go func() {
		_, _, err := owner.EnsureResourcesOwning(ctx, d)
		ended <- err
	}()
	select {
	case <-slow.reached:
	case err := <-ended:
		t.Fatalf("the owner's call ended before it reset the server: %v", err)
	}
	sent := slow.sent.Load()

	e.Now = e.Now.Add(contract.VerbTimeout)
	end()
	assert.ErrorIs(t, <-ended, context.Canceled, "the owner's call")
	// The owner's helper reaches no rescue system, since its reset has not come.
	e.HelperSilent = true
	owned, begun := e.Helpers(), e.Now
	require.Len(t, owned, 1, "the owner's helper")
	subscribeUntil(t, e, "the subscribes of a second instance until the write is recorded", func() bool { return writeBegun(e) })
	assert.GreaterOrEqual(t, e.Now.Sub(begun), controlplane.InstallWait-contract.VerbTimeout, "the wait for the owner's claim")
	assert.Equal(t, owned[0].ID, e.Helpers()[0].ID, "the helper the second instance records")
	assert.Equal(t, sent, slow.sent.Load(), "the changes the owner sent, none of them after its call ended")
	return e, slow
}

func TestWorkerClaim_WhoseOwnersResetRobotStillHoldsAfterFiveMinutesEndsInOneWriteOfTheDiskWithNoUpdate(t *testing.T) {
	t.Parallel()
	e, slow := ownerStopsAtItsReset(t)

	slow.letGo()
	<-slow.carriedOut
	assert.Equal(t, "rescue", e.Robot.State(hel1Server).Booted, "the system the late reset boots, behind a firewall that lets no helper in")
	answerStep(t, e, loginFailed)
	e.HelperSilent = false
	e.SettlePresent()

	assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
	assert.Empty(t, claims(e), "the claims standing")
	assertNothingLeft(t, e, hel1Server)
}

func TestWorkerClaim_WhoseOwnersResetRobotHoldsUntilTheNextWriteFailsThatWriteWhichOnlyAnUpdateStartsAgain(t *testing.T) {
	t.Parallel()
	e, slow := ownerStopsAtItsReset(t)
	owned := e.Helpers()[0].ID
	answerStep(t, e, loginFailed)
	subscribeUntil(t, e, "the subscribes until the next write", func() bool { return writeBegun(e) && e.Helpers()[0].ID != owned })
	e.HelperSilent = false
	require.Equal(t, "rescue", e.Robot.State(hel1Server).Booted, "the system the second instance writes from")

	e.InstallFails = errors.New("the connection to the rescue system was lost")
	passAMinute(e)
	slow.letGo()
	<-slow.carriedOut
	assert.Equal(t, "disk", e.Robot.State(hel1Server).Booted, "the system the late reset boots in the middle of the write")
	_, err := e.Settle()

	assertRefused(t, err, "worker-install-failed")
	assert.Equal(t, 1, e.Installed(), "the writes before an Update")
	e.InstallFails = nil
	require.NoError(t, sendUpdate(e, "job_again"), "the Update that names the server again")
	e.SettlePresent()
	assert.Equal(t, 2, e.Installed(), "the writes after the Update")
	assert.Empty(t, claims(e), "the claims standing")
	assertNothingLeft(t, e, hel1Server)
}

// unrecordHelper takes the running step's helper out of the network's labels, as a call cut off before it recorded one leaves them.
func unrecordHelper(t *testing.T, e *robotclustertest.Env, progress string) controlplane.Server {
	t.Helper()
	recordWorker(t, e, map[string]string{robotcluster.KeyWorkerHelper: "", robotcluster.KeyWorkerMailbox: "",
		robotcluster.KeyWorkerPrepared: "", robotcluster.KeyWorkerBooted: "", robotcluster.KeyWorkerInstall: progress})
	return e.Helpers()[0]
}

func TestSubscribe_RecordsTheHelperACutOffCallLeftAndBeginsTheStepAgainWhenThatHelperCouldNotLogIn(t *testing.T) {
	t.Parallel()
	for step, before := range map[string]string{robotcluster.WorkerReading: robotcluster.WorkerReading, robotcluster.WorkerRunning: robotcluster.WorkerRead} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, instantBuild)
			subscribeUntil(t, e, "the subscribes until the step runs", func() bool {
				return len(e.Helpers()) == 1 && workerLabels(e)[robotcluster.KeyWorkerInstall] == step
			})
			left, sent := unrecordHelper(t, e, before), e.Robot.Writes()

			e.EnsureOrWait("the subscribe after the call was cut off")

			assert.Equal(t, step, workerLabels(e)[robotcluster.KeyWorkerInstall], "the step recorded")
			assert.Equal(t, strconv.FormatInt(left.ID, 10), workerLabels(e)[robotcluster.KeyWorkerHelper], "the helper recorded")
			assert.Equal(t, sent, e.Robot.Writes(), "the changes sent to Robot")
			e.Robot.Settle()
			answerStep(t, e, loginFailed)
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
	subscribeUntil(t, e, "the subscribes until the read runs", func() bool { return len(e.Helpers()) == 1 })
	reads := workerLabels(e)[robotcluster.KeyWorkerMailbox]
	untilWriteIsNext(t, e)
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
			subscribeUntil(t, e, "the subscribes until the labels are written", func() bool { return workerLabels(e)[robotcluster.KeyWorkerInstall] == progress })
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
	subscribeUntil(t, e, "the subscribes until the write runs", func() bool { return writeBegun(e) })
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
		"with no time":                 func(l map[string]string) { delete(l, claimedAt) },
		"with a time that is none":     func(l map[string]string) { l[claimedAt] = "yesterday" },
		"with a time still to come":    func(l map[string]string) { l[claimedAt] = "9999999999" },
		"with no call's mark":          func(l map[string]string) { delete(l, controlplane.KeyMadeBy) },
		"with a role it does not know": func(l map[string]string) { l[controlplane.KeyRole] = "something-else" },
		"with no label at all":         func(l map[string]string) { clear(l) },
	} {
		for operation, begun := range map[string]func(t *testing.T, e *robotclustertest.Env){
			"a subscribe that writes":             untilWriteIsNext,
			"an unsubscribe while the write runs": untilWrite,
		} {
			t.Run(name+", by "+operation, func(t *testing.T) {
				t.Parallel()
				e := onHel1Server(t, instantBuild)
				begun(t, e)
				claim := claimAt(t, e, e.Now.Add(-time.Hour), edit)
				before, held := e.Robot.Writes(), e.Count(hel1Server)

				err := e.Ensure
				if strings.HasPrefix(operation, "an unsubscribe") {
					err = e.Delete
				}

				refused := refusedAs(t, err(), "worker-claim-unreadable")
				assert.Contains(t, refused.Detail, strconv.FormatInt(claim, 10), "the refusal names the firewall")
				assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot")
				assert.Equal(t, held, e.Count(hel1Server), "the Hetzner resources standing")
				assert.Equal(t, []int64{claim}, claims(e), "the claims standing")
			})
		}
	}
}

func TestWorkerClaim_OfAnotherCallHoldsBackEveryOtherUntilItIsFiveMinutesOld(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		begun func(t *testing.T, e *robotclustertest.Env)
		call  func(e *robotclustertest.Env) error
		ended func(t *testing.T, e *robotclustertest.Env)
	}{
		"a subscribe that writes": {untilWriteIsNext, (*robotclustertest.Env).Ensure, func(t *testing.T, e *robotclustertest.Env) {
			t.Helper()
			e.SettlePresent()
			assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
			assertNothingLeft(t, e, hel1Server)
		}},
		"an unsubscribe while the write runs": {untilWrite, func(e *robotclustertest.Env) error {
			_, err := e.Cluster.Delete(context.Background(), e.Desired())
			return err
		}, func(t *testing.T, e *robotclustertest.Env) {
			t.Helper()
			require.NoError(t, e.Delete(), "the unsubscribe sent again")
			assert.Zero(t, e.Count(hel1Server), "Hetzner resources after the unsubscribe")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, instantBuild)
			tc.begun(t, e)
			claimAt(t, e, e.Now, nil)
			before := e.Robot.Writes()

			for _, wait := range []time.Duration{0, controlplane.InstallWait - time.Second} {
				e.Now = e.Now.Add(wait)
				err := tc.call(e)
				require.True(t, robotclustertest.Waiting(err), "the answer beside a claim %s old: %v", wait, err)
				assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot beside a claim %s old", wait)
				assert.Len(t, claims(e), 1, "the claims standing after %s", wait)
			}
			e.Now = e.Now.Add(time.Second)
			tc.ended(t, e)

			assert.Empty(t, claims(e), "the claims standing")
		})
	}
}

// watched is the Hetzner client of an instance whose claim and helper creates a test interferes with.
type watched struct {
	controlplane.API
	beforeClaim  func()
	afterClaim   func() error
	beforeOrder  func(ctx context.Context)
	beforeDelete func()
}

func (w watched) DeleteServer(ctx context.Context, id int64) error {
	if w.beforeDelete != nil {
		w.beforeDelete()
	}
	return w.API.DeleteServer(ctx, id)
}

func (w watched) CreateFirewall(ctx context.Context, spec controlplane.FirewallSpec) (controlplane.Firewall, error) {
	claiming := spec.Labels[controlplane.KeyRole] == string(workerClaim)
	if claiming && w.beforeClaim != nil {
		w.beforeClaim()
	}
	fw, err := w.API.CreateFirewall(ctx, spec)
	if claiming && w.afterClaim != nil && err == nil {
		if err := w.afterClaim(); err != nil {
			return controlplane.Firewall{}, err
		}
	}
	return fw, err
}

func (w watched) CreateServers(ctx context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	if w.beforeOrder != nil && specs[0].Labels[controlplane.KeyRole] == string(robotcluster.RoleHelper) {
		w.beforeOrder(ctx)
	}
	return w.API.CreateServers(ctx, specs...)
}

// watch restarts e's operator on a Hetzner client that w watches.
func watch(e *robotclustertest.Env, w watched) {
	cloudAPI := e.Config.CloudAPI
	e.Config.CloudAPI = func(token string) controlplane.API {
		w := w
		w.API = cloudAPI(token)
		return w
	}
	e.Restart()
}

func TestWorkerClaim_WhoseAnswerWasLostIsItsOwnCallsAndTheWriteGoesOnAtOnce(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	untilWriteIsNext(t, e)
	asked := 0
	watch(e, watched{afterClaim: func() error {
		asked++
		return &url.Error{Op: "Post", URL: "https://api.hetzner.cloud/v1/firewalls", Err: io.ErrUnexpectedEOF}
	}})

	e.EnsureOrWait("the subscribe whose claim's answer was lost")

	assert.Equal(t, 1, asked, "the claims the call made")
	assert.True(t, writeBegun(e), "whether the write has begun")
	assert.Empty(t, claims(e), "the claims standing")
}

func TestWorkerClaim_TakenAfterAnotherCallWentOnWithTheInstallIsGivenBackWithNothingChanged(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	untilWriteIsNext(t, e)
	claimed := 0
	watch(e, watched{beforeClaim: func() {
		claimed++
		recordWorker(t, e, map[string]string{robotcluster.KeyWorkerInstall: robotcluster.WorkerLost})
	}})
	before := e.Robot.Writes()

	err := e.Ensure()

	require.True(t, robotclustertest.Waiting(err), "the answer: %v", err)
	assert.Equal(t, 1, claimed, "the claims the call made")
	assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot")
	assert.Empty(t, e.Helpers(), "the helpers standing")
	assert.Equal(t, robotcluster.WorkerLost, workerLabels(e)[robotcluster.KeyWorkerInstall], "the progress the other call recorded")
	assert.Empty(t, claims(e), "the claims standing")
}

func TestSubscribe_ThatTakesAHelpersAnswerKeepsASecondCallFromTakingItToo(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	subscribeUntil(t, e, "the subscribes until the write runs", func() bool { return writeBegun(e) })
	passAMinute(e)
	e.PlayHelpers()
	second, d := e.InstanceSending(robotclustertest.Providers), e.Desired()
	var answer error
	var sent int
	watch(e, watched{beforeDelete: sync.OnceFunc(func() {
		before := len(e.Robot.Writes())
		_, _, answer = second.EnsureResourcesOwning(context.Background(), d)
		sent = len(e.Robot.Writes()) - before
	})})

	e.EnsureOrWait("the subscribe that takes the write's answer")

	require.True(t, robotclustertest.Waiting(answer), "the second call's answer: %v", answer)
	assert.Zero(t, sent, "the changes the second call sent to Robot")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the write's record")
	assert.Empty(t, claims(e), "the claims standing")
	assertNothingLeft(t, e, hel1Server)
}

func TestSubscribe_ThatFindsItsServerTakenDeletesTheHelperACutOffCallLeftAndRefuses(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	subscribeUntil(t, e, "the subscribes until the read runs", func() bool { return len(e.Helpers()) == 1 })
	unrecordHelper(t, e, robotcluster.WorkerReading)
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
	subscribeUntil(t, e, "the subscribes until the write runs", func() bool { return writeBegun(e) })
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
	untilWriteIsNext(t, e)
	var left time.Duration
	watch(e, watched{beforeOrder: func(ctx context.Context) {
		if at, ok := ctx.Deadline(); ok {
			left = time.Until(at)
		}
	}})

	e.EnsureOrWait("the subscribe that writes")

	assert.Positive(t, left, "the time left when the helper is ordered, zero without a limit")
	assert.LessOrEqual(t, left, contract.VerbTimeout, "the time left when the helper is ordered")
}

func TestWorkerClaim_LeftBesideAWrittenServerIsNoSecondFirewallAndTheNextSubscribeDeletesItWithNothingSentToRobot(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SettlePresent()
	left := claimAt(t, e, e.Now, nil)
	before := e.Robot.Writes()

	assert.Contains(t, e.Observe().StatusDetail, fmt.Sprintf("the next subscribe takes the step to delete firewall %d, ", left), "the observe beside a claim left over")
	e.SettlePresent()

	assert.Empty(t, claims(e), "the claims standing")
	assert.Equal(t, before, e.Robot.Writes(), "the changes sent to Robot")
	assert.Equal(t, 1, e.Installed(), "the writes of the dedicated server")
}

func TestUpgrade_OfARunningClusterWhoseServerIsWrittenMakesNoClaimAndAsksRobotOnlyWhatItAskedBefore(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, instantBuild)
	e.SettlePresent()
	// An unreadable claim stands in the way, so an Update that made one of its own would be refused.
	taken := claimAt(t, e, e.Now, func(l map[string]string) { clear(l) })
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
	assert.Equal(t, []int64{taken}, claims(e), "the firewalls under the claim's name")
}
