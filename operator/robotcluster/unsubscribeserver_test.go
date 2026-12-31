package robotcluster_test

// An unsubscribe that names no dedicated server releases the one the cluster still holds, or refuses before it deletes anything.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/verify/kittest"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// holdingServer is a running cluster that took a dedicated server by an Update, and whose request names none again.
func holdingServer(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := addingServer(t, opts...)
	e.SettlePresent()
	e.Params[robotcluster.ParamRobotServer] = ""
	return e
}

// beganOnly leaves the network's record as an install does whose first step failed together with its clean-up.
func beganOnly(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	e.RecordWorker(map[string]string{robotcluster.KeyWorkerInstall: ""})
}

func assertReleased(t *testing.T, e *robotclustertest.Env, when string) {
	t.Helper()
	assert.Empty(t, e.Robot.State(dedicatedServer).Name, "%s: the server's Robot name", when)
	assert.Equal(t, []robot.Rule{{Name: "allow all", Action: "accept"}}, e.Robot.Firewall(dedicatedServer).Input,
		"%s: the server's firewall, open as a released server's", when)
	assert.Empty(t, e.VSwitches(), "%s: the vSwitches not cancelled", when)
	assert.Zero(t, e.Cloud.Count(), "%s: the Cloud resources left", when)
	assert.False(t, e.GitHub.Exists(e.Repo()), "%s: the cluster repository", when)
}

func deleteNetworkOutsideMitstack(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	require.NoError(t, e.Cloud.DeleteNetwork(context.Background(), e.Network().ID), "the network's delete outside mitstack")
}

func TestUnsubscribe_NamingNoServerReleasesTheOneTheNetworkRecords(t *testing.T) {
	t.Parallel()
	install := func(_ *testing.T, e *robotclustertest.Env) { e.SettlePresent() }
	for name, steps := range map[string][]ending{
		"after its install":                                 {install},
		"after an install that failed":                      {failRead},
		"after a first step that failed with its clean-up":  {install, beganOnly},
		"after a person took its name and its vSwitch away": {install, releasedByHand},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			for _, step := range steps {
				step(t, e)
			}
			e.Params[robotcluster.ParamRobotServer] = ""

			require.NoError(t, e.Delete(), "the unsubscribe")

			assertReleased(t, e, name)
			require.NoError(t, e.Delete(), "the unsubscribe sent again")
		})
	}
}

// releasedByHand takes the server off the cluster's vSwitch and releases it, as a person would in Robot.
func releasedByHand(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	client, vswitch := e.Robot.Client(), e.VSwitches()[0].ID
	untilApplied(t, func() error { return client.Uncouple(t.Context(), vswitch, dedicatedServer) })
	untilApplied(t, func() error { return client.Release(t.Context(), dedicatedServer, robotcluster.RobotName(e.Sub)) })
}

func TestUnsubscribe_DeletesTheRescueKeyACutOffCallLeftForAServerItsOwnerTookBackSince(t *testing.T) {
	t.Parallel()
	for _, number := range []string{"", fmt.Sprint(dedicatedServer)} {
		e := holdingServer(t)
		_, err := e.Robot.Client().CreateKey(t.Context(), robotcluster.RobotName(e.Sub)+"-rescue", "ssh-ed25519 AAAA")
		require.NoError(t, err, "the rescue key left in Robot")
		e.TakeBack(dedicatedServer)
		e.Params[robotcluster.ParamRobotServer] = number

		require.NoError(t, e.Delete(), "the unsubscribe that names %q", number)

		assert.Empty(t, e.Robot.Keys(), "the rescue keys after the unsubscribe that names %q", number)
	}
}

func TestUnsubscribe_TellsThatTheConnectionsRobotAccountHoldsNotTheServerTheNetworkRecords(t *testing.T) {
	t.Parallel()
	for _, number := range []string{"", fmt.Sprint(dedicatedServer)} {
		e, otherAccount := holdingServer(t), robottest.New(t)
		e.Params[robotcluster.ParamRobotServer] = number
		e.Config.RobotClient = func(string, string) *robot.Client { return otherAccount.Client() }
		e.Restart()

		require.NoError(t, e.Delete(), "the unsubscribe that names %q", number)

		assert.Contains(t, strings.Join(e.EventsSoFar(), "\n"), fmt.Sprintf("holds no dedicated server %d", dedicatedServer), "the progress of the unsubscribe that names %q", number)
	}
}

func untilApplied(t *testing.T, change func() error) {
	t.Helper()
	for range 10 {
		if err := change(); !errors.As(err, new(*robot.Settling)) {
			require.NoError(t, err, "the change in Robot")
			return
		}
	}
	t.Fatal("Robot still applied the change after 10 calls")
}

func TestUnsubscribe_NamingNoServerItCannotReleaseDeletesNothingUntilItCan(t *testing.T) {
	t.Parallel()
	rename := func(e *robotclustertest.Env, name string) { e.NameServer(dedicatedServer, name) }
	for name, tc := range map[string]struct {
		hinder, mend func(t *testing.T, e *robotclustertest.Env)
		names        string
	}{
		"on a connection with no Robot login": {
			func(_ *testing.T, e *robotclustertest.Env) { e.NoRobotLogin = true },
			func(_ *testing.T, e *robotclustertest.Env) { e.NoRobotLogin = false }, "holds no Robot login"},
		"while Robot answers no call": {
			func(_ *testing.T, e *robotclustertest.Env) { e.Robot.SetRateLimited(true) },
			func(_ *testing.T, e *robotclustertest.Env) { e.Robot.SetRateLimited(false) }, "RATE_LIMIT_EXCEEDED"},
		"while the server on the cluster's vSwitch carries another name": {
			func(_ *testing.T, e *robotclustertest.Env) { rename(e, "somebody-elses") },
			func(_ *testing.T, e *robotclustertest.Env) { rename(e, robotcluster.RobotName(e.Sub)) }, `"somebody-elses"`},
		"while the network records an install and not its server": {
			func(_ *testing.T, e *robotclustertest.Env) {
				e.RecordWorker(map[string]string{robotcluster.KeyWorkerServer: ""})
			},
			func(_ *testing.T, e *robotclustertest.Env) {
				e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(dedicatedServer)
			}, "not which server"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := holdingServer(t)
			tc.hinder(t, e)
			before, labels, writes := e.Cloud.Count(), workerLabels(e), len(e.Robot.Writes())

			for range 2 {
				require.ErrorContains(t, e.Delete(), tc.names, "the unsubscribe's answer")
			}

			assert.Equal(t, before, e.Cloud.Count(), "the Cloud resources after the refused unsubscribes")
			assert.Equal(t, labels, workerLabels(e), "the network's record of the server")
			assert.Len(t, e.Robot.Writes(), writes, "the Robot writes")
			assert.True(t, e.GitHub.Exists(e.Repo()), "the cluster repository")
			tc.mend(t, e)
			require.NoError(t, e.Delete(), "the unsubscribe once it can release the server")
			assertReleased(t, e, "once it can")
		})
	}
}

func TestUnsubscribe_NamingNoServerWhoseCloudDeleteFailsIsFinishedByTheNextAlsoOnceTheConnectionLostItsRobotLogin(t *testing.T) {
	t.Parallel()
	e := holdingServer(t)
	e.Cloud.FailDelete = errors.New("the delete was refused by the test")
	require.ErrorContains(t, e.Delete(), "refused by the test", "the unsubscribe")
	require.NotZero(t, e.Cloud.Count(), "precondition: the Cloud resources left")
	e.Cloud.FailDelete, e.NoRobotLogin = nil, true

	require.NoError(t, e.Delete(), "the unsubscribe sent again")

	assertReleased(t, e, "after the second")
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// unsubscribeThrough sends an unsubscribe to instance, and sends it again while one waits on Robot.
func unsubscribeThrough(e *robotclustertest.Env, instance *robotcluster.Cluster) error {
	for {
		_, err := instance.Delete(context.Background(), e.Desired())
		if !robotclustertest.Waiting(err) {
			return err
		}
		e.Now = e.Now.Add(time.Minute)
	}
}

func TestUnsubscribe_NamingNoServerWhoseReleaseRobotFailsLeavesTheClusterWhole(t *testing.T) {
	t.Parallel()
	e := holdingServer(t)
	name := fmt.Sprintf("/server/%d", dedicatedServer)
	unnameable := e.InstanceThrough(transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost && r.URL.Path == name {
			return nil, errors.New("the name write was refused by the test")
		}
		return http.DefaultTransport.RoundTrip(r)
	}))
	targets := func() (ips [][]string) {
		for _, lb := range e.Cloud.LoadBalancers {
			ips = append(ips, slices.Clone(lb.TargetIPs))
		}
		return ips
	}
	before, subnets, targeted := e.Cloud.Count(), maps.Clone(e.Network().VSwitchSubnets), targets()

	require.ErrorContains(t, unsubscribeThrough(e, unnameable), "clearing the name", "the unsubscribe")

	assert.Equal(t, before, e.Cloud.Count(), "the Cloud resources")
	assert.Equal(t, subnets, e.Network().VSwitchSubnets, "the network's vSwitch subnets")
	assert.ElementsMatch(t, targeted, targets(), "the load balancers' targets")
	require.NoError(t, e.Delete(), "the unsubscribe sent again")
	assertReleased(t, e, "after the second")
}

func TestUnsubscribe_DuringAnInstallReleasesTheServerUnlessAPersonTookItBack(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		number    string
		takenBack bool
		as        string
	}{
		"held, named by no number":                     {"", false, ""},
		"taken back, named by no number":               {"", true, robotclustertest.OwnersName},
		"held, named by its number":                    {fmt.Sprint(dedicatedServer), false, ""},
		"taken back, named by its number":              {fmt.Sprint(dedicatedServer), true, robotclustertest.OwnersName},
		"taken back with no name, named by its number": {fmt.Sprint(dedicatedServer), true, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			e.UntilHelper(robotcluster.WorkerRunning)
			require.Equal(t, "rescue", e.Robot.State(dedicatedServer).Booted, "the server's boot during the install")
			e.Params[robotcluster.ParamRobotServer] = tc.number
			if tc.takenBack {
				e.TakeOffVSwitch(dedicatedServer)
				e.RemembersRobot(fmt.Sprintf("/server/%d", dedicatedServer), func(c *robot.Client) error { _, err := c.GetServer(t.Context(), dedicatedServer); return err })
				e.NameServer(dedicatedServer, tc.as)
			}
			writes, before := len(e.Robot.Writes()), e.InRobot(dedicatedServer)

			require.NoError(t, e.Delete(), "the unsubscribe")

			assert.Zero(t, e.Mail.Open(), "the install's mailboxes left open")
			assert.Empty(t, e.Robot.Keys(), "the install's rescue keys left in Robot")
			if !tc.takenBack {
				assertReleased(t, e, name)
				assert.Equal(t, "disk", e.Robot.State(dedicatedServer).Booted, "the released server's boot")
				return
			}
			assert.Equal(t, []string{fmt.Sprintf("DELETE /boot/%d/rescue", dedicatedServer), fmt.Sprintf("POST /firewall/%d", dedicatedServer)}, e.WritesTo(dedicatedServer, writes), "the writes to the server its owner took back")
			assert.NotEqual(t, before.Closed(), before, "precondition: the rule the step let its helper in by")
			assert.Equal(t, before.Closed(), e.InRobot(dedicatedServer), "the server its owner took back")
			assert.Contains(t, strings.Join(e.EventsSoFar(), "\n"), "reset it in Robot", "what the unsubscribe asks of the server's owner")
			assert.Zero(t, e.Count(dedicatedServer), "the resources left, the helper and the vSwitch among them")
		})
	}
}

func TestUnsubscribe_DuringAnInstallOfAServerRenamedOnTheClustersVSwitchLeavesItAloneUntilItsOwnerDecides(t *testing.T) {
	t.Parallel()
	named := func(e *robotclustertest.Env) { e.NameServer(dedicatedServer, robotcluster.RobotName(e.Sub)) }
	for name, tc := range map[string]struct{ step, decide func(e *robotclustertest.Env) }{
		"by naming it the cluster's again":               {(*robotclustertest.Env).UntilWrite, named},
		"by naming it so while no step runs on it":       {(*robotclustertest.Env).UntilWriteIsNext, named},
		"by taking it off the vSwitch while a step runs": {(*robotclustertest.Env).UntilWrite, func(e *robotclustertest.Env) { e.TakeOffVSwitch(dedicatedServer) }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			tc.step(e)
			e.NameServer(dedicatedServer, robotclustertest.OwnersName)
			before, number := e.InRobot(dedicatedServer).Closed(), e.Params[robotcluster.ParamRobotServer]
			e.Params[robotcluster.ParamRobotServer] = ""
			assertRefused(t, e.Delete(), "robot-left-in-place")
			e.Params[robotcluster.ParamRobotServer] = number
			for range 2 {
				err := e.Delete()
				assert.Equal(t, before, e.InRobot(dedicatedServer), "the server its owner renamed")
				assert.Contains(t, refusedAs(t, err, "dedicated-server-renamed").Detail, "name it "+robotcluster.RobotName(e.Sub), "the refusal's way to go on")
			}
			e.AssertStepEnded()
			assert.NotContains(t, strings.Join(e.EventsSoFar(), "\n"), "taken back", "the progress of a server whose owner is unknown")

			tc.decide(e)
			before = e.InRobot(dedicatedServer)
			require.NoError(t, e.Delete(), "the unsubscribe once its owner decided")
			if before.Name == robotclustertest.OwnersName {
				assert.Equal(t, before, e.InRobot(dedicatedServer), "the server its owner kept")
				assert.Contains(t, strings.Join(e.EventsSoFar(), "\n"), "reset it in Robot", "what the unsubscribe asks of the server's owner")
				return
			}
			assertReleased(t, e, name)
		})
	}
}

func TestUnsubscribe_AndSubscribesClearTheRescueBootOfAServerRenamedDuringItsInstallOnceAndItsNameLetsTheInstallGoOn(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	e.UntilWrite()
	e.NameServer(dedicatedServer, robotclustertest.OwnersName)
	writes, resets := len(e.Robot.Writes()), e.InRobot(dedicatedServer).Resets

	for _, send := range []func() error{e.Ensure, e.Ensure, e.Delete} {
		e.Robot.Settle()
		assertRefused(t, send(), "dedicated-server-renamed")
	}

	clears := slices.DeleteFunc(e.WritesTo(dedicatedServer, writes), func(w string) bool { return w != fmt.Sprintf("DELETE /boot/%d/rescue", dedicatedServer) })
	assert.Len(t, clears, 1, "the rescue boots cleared")
	e.NameServer(dedicatedServer, robotcluster.RobotName(e.Sub))
	e.Progress()
	e.SettlePresent()
	assert.Greater(t, e.InRobot(dedicatedServer).Resets, resets, "the resets once the server is the cluster's")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
}

func TestUnsubscribe_NamingItsServerStopsTheHelperThatWritesItWhileRobotGivesNoAnswer(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	e.UntilHelper(robotcluster.WorkerRunning)
	e.Robot.SetRateLimited(true)

	require.Error(t, e.Delete(), "the unsubscribe Robot gives no answer to")

	assert.Empty(t, e.Helpers(), "helpers standing")
	assert.Zero(t, e.Mail.Open(), "mailboxes open")
	assert.NotNil(t, e.Network(), "the network that records the server")

	e.Robot.SetRateLimited(false)
	require.NoError(t, e.Delete(), "the unsubscribe once Robot answers")
	assertReleased(t, e, "once Robot answers")
	assert.Equal(t, "disk", e.Robot.State(dedicatedServer).Booted, "the released server's boot")
	assert.Empty(t, e.Robot.Keys(), "the install's rescue keys left in Robot")
}

// inTimeCloud refuses a server's delete once the call's time ran out, as Hetzner's API does.
type inTimeCloud struct {
	controlplane.API
}

func (c inTimeCloud) DeleteServer(ctx context.Context, id int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.API.DeleteServer(ctx, id)
}

func TestUnsubscribe_NamingItsServerStopsTheHelperThatWritesItAlsoOnceRobotUsedUpTheCallsTime(t *testing.T) {
	t.Parallel()
	e := addingServer(t, func(e *robotclustertest.Env) {
		e.Config.CloudAPI = func(string) controlplane.API { return inTimeCloud{e.Cloud} }
	})
	e.UntilHelper(robotcluster.WorkerRunning)
	ctx, runOut := context.WithCancel(t.Context())
	defer runOut()
	instance := e.InstanceThrough(transportFunc(func(*http.Request) (*http.Response, error) {
		runOut()
		return nil, context.DeadlineExceeded
	}))

	_, err := instance.Delete(ctx, e.Desired())

	require.Error(t, err, "the unsubscribe whose time ran out")
	assert.Empty(t, e.Helpers(), "helpers standing")
	assert.Zero(t, e.Mail.Open(), "mailboxes open")
	assert.NotNil(t, e.Network(), "the network that records the server")
}

// recordingServer is the least of a cluster that holds a server: the network that records it, its vSwitch, its name and
// its firewall, without the install that makes each run of a test long.
func recordingServer(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	e.Robot.AddServer(robottest.Server{Number: dedicatedServer, IP: "203.0.113.60", DC: "FSN1-DC14"})
	ctx, client, name := t.Context(), e.Robot.Client(), robotcluster.RobotName(e.Sub)
	plane := e.Plane()
	plane.API = e.Cloud
	network, err := plane.EnsureNetwork(ctx, controlplane.State{})
	require.NoError(t, err, "the cluster network")
	e.RecordWorker(map[string]string{robotcluster.KeyWorkerServer: fmt.Sprint(dedicatedServer), robotcluster.KeyWorkerInstall: robotcluster.WorkerWritten})
	var vswitch robot.VSwitch
	untilApplied(t, func() error { _, err := client.Adopt(ctx, dedicatedServer, name); return err })
	untilApplied(t, func() (err error) { vswitch, err = client.Couple(ctx, name, dedicatedServer); return err })
	untilApplied(t, func() error {
		return client.WriteFirewall(ctx, dedicatedServer, robotcluster.WorkerFirewallFor(e.Plane(), dedicatedServer))
	})
	require.NoError(t, e.Cloud.AddVSwitchSubnet(ctx, network.ID, vswitch.ID, "10.0.1.0/24"), "the vSwitch's subnet")
	return e
}

func TestUnsubscribe_ReleasesAServerThatAnotherCallsStepLeftOnTheVSwitchWithoutItsName(t *testing.T) {
	t.Parallel()
	for name, number := range map[string]string{"naming no server": "", "naming its server": fmt.Sprint(dedicatedServer)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := recordingServer(t)
			e.Params[robotcluster.ParamRobotServer] = number
			e.Robot.EditServer(dedicatedServer, func(_ *robottest.Server, s *robottest.State) { s.Name = "" })

			require.NoError(t, e.Delete(), "the unsubscribe")

			assertReleased(t, e, name)
		})
	}
}

func TestUnsubscribe_BesideASubscribeThatNamesTheWrittenServerAgainReleasesTheServer(t *testing.T) {
	t.Parallel()
	e := holdingServer(t)
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(dedicatedServer)
	e.Robot.EditServer(dedicatedServer, func(_ *robottest.Server, s *robottest.State) { s.Name = "" })
	unsubscribes, sent := e.InstanceSending(robotclustertest.Providers), 0
	var answer error
	names := e.InstanceThrough(robotclustertest.Changes(transportFunc(func(r *http.Request) (*http.Response, error) {
		for ; sent == 0 || sent < 4 && robotclustertest.Waiting(answer); sent++ {
			_, answer = unsubscribes.Delete(context.Background(), e.Desired())
		}
		return robotclustertest.Providers.RoundTrip(r)
	})))

	_, _, err := names.EnsureResourcesOwning(context.Background(), e.Desired())

	require.Positive(t, sent, "precondition: the unsubscribes beside the subscribe, which answered %v", err)
	if answer != nil {
		require.True(t, robotclustertest.Waiting(answer), "the unsubscribe beside the subscribe: %v", answer)
		require.NoError(t, e.Delete(), "the unsubscribe sent again")
	}
	assertReleased(t, e, "once the subscribe has ended")
}

func TestSubscribe_ThatPlannedARepairOfAServerReleasedBeforeItsClaimLeavesTheServerReleased(t *testing.T) {
	t.Parallel()
	e := holdingServer(t)
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(dedicatedServer)
	open := robot.Firewall{Status: "active", Input: []robot.Rule{{Name: "allow all", Action: "accept"}}}
	e.Robot.SetFirewall(dedicatedServer, open)
	released := false
	e.Watch(robotclustertest.Watched{BeforeClaim: func() { releasedByHand(t, e); released = true }})

	e.EnsureOrWait("the subscribe that planned to write the firewall")

	require.True(t, released, "precondition: the server's release before the claim")
	assert.Empty(t, e.Robot.State(dedicatedServer).Name, "the server's Robot name")
	assert.Equal(t, open.Input, e.Robot.Firewall(dedicatedServer).Input, "the released server's firewall")
	assert.Empty(t, e.Claims(), "the claims standing")
}

func TestUnsubscribe_NamingNoServerStoppedAtAnyRobotCallIsFinishedByAnotherInstance(t *testing.T) {
	t.Parallel()
	for stop := range kittest.StopAtEachCall(http.DefaultTransport) {
		e := recordingServer(t)
		stopped := e.InstanceThrough(stop)
		var first error

		stop.Between(func() { first = unsubscribeThrough(e, stopped) },
			func() { assert.NoError(t, e.Delete(), "%s: the other instance's unsubscribe", stop) })

		if !stop.CutOff() {
			assert.NoError(t, first, "%s: the first instance's unsubscribe", stop)
		}
		require.NoError(t, e.Delete(), "%s: the unsubscribe sent again", stop)
		assertReleased(t, e, stop.String())
	}
}

func TestUnsubscribe_NamingNoServerBesideASubscribeThatEndsBetweenAnyTwoOfItsCallsReleasesTheServer(t *testing.T) {
	releasedBesideASubscribe(t, "")
}

func TestUnsubscribe_NamingItsServerBesideASubscribeThatEndsBetweenAnyTwoOfItsCallsReleasesTheServer(t *testing.T) {
	releasedBesideASubscribe(t, fmt.Sprint(dedicatedServer))
}

func releasedBesideASubscribe(t *testing.T, number string) {
	t.Helper()
	for held := 1; held <= 21; held++ {
		t.Run(fmt.Sprintf("the subscribe held before change %d", held), func(t *testing.T) {
			t.Parallel()
			for at, ran := 1, true; ran; at++ {
				e := addingServer(t)
				goOn, standing := e.SubscribeHeld(held)
				if !standing {
					t.Skip("the subscribe sends fewer changes")
				}
				e.Params[robotcluster.ParamRobotServer] = number

				var err error
				ran, err = e.UnsubscribeRunning(at, goOn)
				goOn()

				when := fmt.Sprintf("the subscribe ended before call %d of the unsubscribe", at)
				if err != nil {
					require.True(t, robotclustertest.Waiting(err), "%s: the unsubscribe's answer: %v", when, err)
					require.NoError(t, e.Delete(), "%s: the unsubscribe sent again", when)
				}
				assertReleased(t, e, when)
				assert.Zero(t, e.Mail.Open(), "%s: the mailboxes left open", when)
				assert.Empty(t, e.Robot.Keys(), "%s: the rescue keys left in Robot", when)
			}
		})
	}
}

func TestRelease_ByAnInstanceThatRemembersNoVSwitchCancelsTheOneAnotherInstanceMadeSince(t *testing.T) {
	t.Parallel()
	number := fmt.Sprint(dedicatedServer)
	for name, tc := range map[string]struct {
		number  string
		release func(e *robotclustertest.Env) error
	}{
		"by an unsubscribe naming no server":  {"", (*robotclustertest.Env).Delete},
		"by an unsubscribe naming its server": {number, (*robotclustertest.Env).Delete},
		"by an Update naming no server": {"", func(e *robotclustertest.Env) error {
			return errors.Join(sendUpdate(e, "job_release"), func() error { _, err := e.Settle(); return err }())
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			e.BeforeVSwitchOrder(func() {
				e.RemembersRobot("/vswitch", func(c *robot.Client) error { _, err := c.ListVSwitches(t.Context()); return err })
			})
			e.SubscribeUntil("the subscribes until the vSwitch stands", func() bool { return len(e.VSwitches()) > 0 })
			e.Params[robotcluster.ParamRobotServer] = tc.number

			require.NoError(t, tc.release(e), "the release")

			assert.Empty(t, e.Robot.State(dedicatedServer).Name, "the server's Robot name")
			assert.Empty(t, e.VSwitches(), "the vSwitches not cancelled")
		})
	}
}

func TestUnsubscribe_NamingNoServerOnceTheNetworkIsGoneIsRefusedWhileTheVSwitchOfTheClusterCarriesOne(t *testing.T) {
	t.Parallel()
	e := holdingServer(t)
	vswitch := e.VSwitches()[0].ID
	deleteNetworkOutsideMitstack(t, e)
	before := e.Cloud.Count()

	for range 2 {
		refused := refusedAs(t, e.Delete(), "robot-left-in-place")
		assert.Contains(t, refused.Detail, fmt.Sprint(dedicatedServer), "the refusal names the server")
		assert.Contains(t, refused.Detail, fmt.Sprint(vswitch), "the refusal names the vSwitch")
	}

	assert.Equal(t, before, e.Cloud.Count(), "the Cloud resources after the refused unsubscribes")
	releasedByHand(t, e)
	require.NoError(t, e.Robot.Client().CancelVSwitch(t.Context(), vswitch), "the vSwitch cancelled by hand")
	require.NoError(t, e.Delete(), "the unsubscribe once both are gone")
	assertReleased(t, e, "once both are gone")
}

func TestUnsubscribe_NamingNoServerOnceTheNetworkIsGoneDeletesNothingWhileRobotCannotSayWhetherAServerIsLeft(t *testing.T) {
	t.Parallel()
	e := holdingServer(t)
	deleteNetworkOutsideMitstack(t, e)
	e.Robot.SetRateLimited(true)
	before := e.Cloud.Count()

	require.ErrorContains(t, e.Delete(), "RATE_LIMIT_EXCEEDED", "the unsubscribe")

	assert.Equal(t, before, e.Cloud.Count(), "the Cloud resources left")
	assert.True(t, e.GitHub.Exists(e.Repo()), "the cluster repository")
	e.Robot.SetRateLimited(false)
	assertRefused(t, e.Delete(), "robot-left-in-place")
}

func TestUnsubscribe_OfAClusterThatNeverHadAServerSucceedsAlsoOnceItsNetworkIsGone(t *testing.T) {
	t.Parallel()
	as := func(password string) http.RoundTripper {
		return transportFunc(func(r *http.Request) (*http.Response, error) {
			r.SetBasicAuth(robottest.User, password)
			return http.DefaultTransport.RoundTrip(r)
		})
	}
	for name, tc := range map[string]struct {
		noLogin bool
		login   http.RoundTripper
	}{
		"with a Robot login":            {login: as(robottest.Password)},
		"with no Robot login":           {noLogin: true, login: as(robottest.Password)},
		"with a login Robot turns down": {login: as("a-wrong-password-0002")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := settledCloudOnly(t)
			e.NoRobotLogin = tc.noLogin
			require.Len(t, e.ByRole(controlplane.RoleNode), 1, "precondition: the control plane")
			deleteNetworkOutsideMitstack(t, e)

			for range 2 {
				require.NoError(t, unsubscribeThrough(e, e.InstanceThrough(tc.login)), "the unsubscribe")
			}

			assert.Zero(t, e.Cloud.Count(), "the Cloud resources left")
			assert.False(t, e.GitHub.Exists(e.Repo()), "the cluster repository")
			assert.Empty(t, e.Robot.Writes(), "the Robot writes")
		})
	}
}
