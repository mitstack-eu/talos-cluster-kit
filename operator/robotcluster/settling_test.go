package robotcluster_test

// A call that finds Robot still applying a change it sent asks the platform to call again, and leaves the server
// recorded where a later call, or a release, finds it.

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// firstRobotWrite sends subscribes until one writes to Robot, and answers that subscribe's error.
func firstRobotWrite(t *testing.T, e *robotclustertest.Env) error {
	t.Helper()
	for range 50 {
		err := e.Ensure()
		if len(e.Robot.Writes()) > 0 || err != nil && !robotclustertest.Waiting(err) {
			return err
		}
	}
	t.Fatal("no subscribe wrote to Robot after 50 calls")
	return nil
}

func TestSubscribe_ABeginThatFindsRobotApplyingItsChangeAsksForAnotherSubscribe(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)

	err := firstRobotWrite(t, e)

	var waiting *handler.Waiting
	require.ErrorAs(t, err, &waiting, "the subscribe that first wrote to Robot")
	assert.True(t, waiting.Redrive, "the subscribe asks the platform to call again: %s", waiting.Detail)
	_, settled := e.Driven("subscribe")
	require.False(t, settled.Pending, "the cluster did not settle: %s", settled.Detail)
	assert.Equal(t, robotcluster.WorkerWritten, e.Network().Labels[robotcluster.KeyWorkerInstall], "the worker's progress")
}

func TestSubscribe_RecordsTheServerOnTheNetworkBeforeItsFirstRobotWrite(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)

	err := firstRobotWrite(t, e)

	labels := e.Network().Labels
	require.NotEmpty(t, e.Robot.Writes(), "Robot writes: %v", err)
	assert.Equal(t, fmt.Sprint(hel1Server), labels[robotcluster.KeyWorkerServer], "the server the network records")
	assert.Equal(t, robotcluster.WorkerReading, labels[robotcluster.KeyWorkerInstall], "the worker's progress")
}

func TestSubscribe_WhoseServerRecordFailsSendsRobotNoWrite(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t)
	e.Cloud.FailLabelsHolding = map[string]error{robotcluster.KeyWorkerServer: errors.New("the network update was refused by the test")}

	err := firstRobotWrite(t, e)

	require.ErrorContains(t, err, "refused by the test", "the subscribe whose record failed")
	assert.Empty(t, e.Robot.Writes(), "Robot writes before the server was recorded")
}

func TestDedicatedWorker_AnUnsubscribeNamingNoServerWhileRobotAppliesTheReleaseStillReleasesTheServer(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failRead(t, e)
	require.NotEmpty(t, e.VSwitches(), "the vSwitch the failed install coupled the server to")
	e.Params[robotcluster.ParamRobotServer] = ""

	_, first := e.Cluster.Delete(context.Background(), e.Desired())
	require.True(t, robotclustertest.Waiting(first), "the first unsubscribe waits on Robot applying the release: %v", first)
	assert.Equal(t, fmt.Sprint(dedicatedServer), workerLabels(e)[robotcluster.KeyWorkerServer], "the server the network records while it waits")
	err := e.Delete()

	require.NoError(t, err, "the unsubscribes after")
	assert.Empty(t, e.Robot.State(dedicatedServer).Name, "the server's Robot name")
	assert.Empty(t, e.VSwitches(), "the vSwitch, cancelled")
	assert.Equal(t, []robot.Rule{{Name: "allow all", Action: "accept"}}, e.Robot.Firewall(dedicatedServer).Input,
		"the server's firewall, open as a released server's")
	assert.Zero(t, e.Cloud.Count(), "the Cloud resources left")
}
