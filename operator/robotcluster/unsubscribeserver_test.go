package robotcluster_test

// An unsubscribe that names no dedicated server releases the one the cluster still holds, or refuses before it deletes anything.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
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
	recordWorker(t, e, map[string]string{robotcluster.KeyWorkerInstall: ""})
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
	for name, end := range map[string]ending{
		"after its install": func(*testing.T, *robotclustertest.Env) {},
		"after a first step that failed with its clean-up":  beganOnly,
		"after a person took its name and its vSwitch away": releasedByHand,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := holdingServer(t)
			end(t, e)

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
	rename := func(e *robotclustertest.Env, name string) {
		e.Robot.EditServer(dedicatedServer, func(_ *robottest.Server, s *robottest.State) { s.Name = name })
	}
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
			func(t *testing.T, e *robotclustertest.Env) {
				recordWorker(t, e, map[string]string{robotcluster.KeyWorkerServer: ""})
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

func TestUnsubscribe_NamingNoServerWhoseCloudDeleteFailsIsFinishedByTheNext(t *testing.T) {
	t.Parallel()
	e := holdingServer(t)
	e.Cloud.FailDelete = errors.New("the delete was refused by the test")
	require.ErrorContains(t, e.Delete(), "refused by the test", "the unsubscribe")
	require.NotZero(t, e.Cloud.Count(), "precondition: the Cloud resources left")
	e.Cloud.FailDelete = nil

	require.NoError(t, e.Delete(), "the unsubscribe sent again")

	assertReleased(t, e, "after the second")
}

func TestUnsubscribe_NamingNoServerStoppedAtAnyRobotCallIsFinishedByAnotherInstance(t *testing.T) {
	t.Parallel()
	for stop := range kittest.StopAtEachCall(http.DefaultTransport) {
		e := holdingServer(t)
		stopped := e.InstanceThrough(stop)

		stop.Between(func() {
			for range 10 {
				if _, err := stopped.Delete(context.Background(), e.Desired()); !robotclustertest.Waiting(err) {
					return
				}
				e.Now = e.Now.Add(time.Minute)
			}
		}, func() { assert.NoError(t, e.Delete(), "%s: the other instance's unsubscribe", stop) })

		require.NoError(t, e.Delete(), "%s: the unsubscribe sent again", stop)
		assertReleased(t, e, stop.String())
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

func TestUnsubscribe_OfAClusterThatNeverHadAServerSucceedsAlsoOnceItsNetworkIsGone(t *testing.T) {
	t.Parallel()
	for name, hinder := range map[string]func(e *robotclustertest.Env){
		"with a Robot login":       func(*robotclustertest.Env) {},
		"with no Robot login":      noRobotLogin,
		"while Robot answers none": func(e *robotclustertest.Env) { e.Robot.SetRateLimited(true) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := settledCloudOnly(t)
			hinder(e)
			require.Len(t, e.ByRole(controlplane.RoleNode), 1, "precondition: the control plane")
			deleteNetworkOutsideMitstack(t, e)

			for range 2 {
				require.NoError(t, e.Delete(), "the unsubscribe")
			}

			assert.Zero(t, e.Cloud.Count(), "the Cloud resources left")
			assert.False(t, e.GitHub.Exists(e.Repo()), "the cluster repository")
			assert.Empty(t, e.Robot.Writes(), "the Robot writes")
		})
	}
}
