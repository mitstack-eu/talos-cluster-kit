package robotcluster_test

// A Robot login is used only for a dedicated server its connection's server list names.

import (
	"context"
	"fmt"
	"testing"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	listedSub    = "sub_1b2c3d4e5f6a"
	listedServer = 2345678
)

func onListedServer(t *testing.T, list string, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, listedSub, append([]robotclustertest.Option{robotclustertest.WithParams(map[string]string{
		robotcluster.ParamRobotServer: fmt.Sprint(listedServer),
	})}, opts...)...)
	e.RobotServers = list
	e.Robot.AddServer(robottest.Server{Number: listedServer, IP: "203.0.113.52", DC: "FSN1-DC14"})
	return e
}

func TestRobotServerList_RefusesAServerItDoesNotNameInEveryVerbWithNoRobotCall(t *testing.T) {
	t.Parallel()
	e := onListedServer(t, "2345679,2345680")

	refused := refusedAs(t, e.Cluster.Ensure(context.Background(), e.Desired()), "robot-server-not-listed")
	assert.Contains(t, refused.Detail, "2345678", "the refusal names the server")
	obs, err := e.Cluster.Observers()[robotcluster.ResourceDedicatedServer].ObserveResource(context.Background(), contract.ResourceRef{Desired: e.Desired()})
	require.NoError(t, err)
	assert.Equal(t, contract.Unknown, obs.State, "the dedicated server's reading: %s", obs.StatusDetail)
	assertRefused(t, e.Delete(), "robot-left-in-place")

	assert.Empty(t, e.Robot.Requests(), "the Robot calls made for a server the list does not name")
}

func TestRobotServerList_AnUpdateThatReleasesAServerItNoLongerNamesIsRefusedNamingWhatToEnterWithNoRobotCall(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failRead(t, e)
	e.Params[robotcluster.ParamRobotServer] = ""
	requests := len(e.Robot.Requests())
	e.RobotServers = "2345679"

	unlisted := sendUpdate(e, "job_unlisted")
	reading := robotReading(t, e, robotcluster.ResourceDedicatedServer)
	e.RobotServers, e.NoRobotLogin = "", true
	noLogin := sendUpdate(e, "job_no_login")

	detail := refusedAs(t, unlisted, "robot-server-not-listed").Detail
	assert.Contains(t, detail, fmt.Sprint(dedicatedServer), "the number to enter")
	assert.Contains(t, detail, "robot_servers", "where to enter it")
	assert.Equal(t, contract.Unknown, reading.State, "the dedicated server: %s", reading.StatusDetail)
	assert.Contains(t, refusedAs(t, noLogin, "missing-robot-access").Detail, fmt.Sprint(dedicatedServer), "the server the login is for")
	assert.Equal(t, robotcluster.WorkerFailed, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
	assert.Len(t, e.Robot.Requests(), requests, "the requests Robot received")
}

func TestPlanReplacements_RefusesADedicatedServerItsLoginMayNotBeUsedForWithNoRobotCall(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, list, class, names string
		required, noLogin        bool
	}{
		{name: "a server outside the list", list: "2345679,2345680", class: "robot-server-not-listed", names: "2345678"},
		{name: "a login with no list where one is required", required: true, class: "missing-robot-server-list", names: "robot_servers"},
		{name: "no Robot login", list: "2345678", noLogin: true, class: "missing-robot-access", names: "Robot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := onListedServer(t, tc.list, func(e *robotclustertest.Env) { e.Config.RobotServerListRequired = tc.required })
			e.NoRobotLogin = tc.noLogin

			_, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())

			assert.Contains(t, refusedAs(t, err, tc.class).Detail, tc.names, "what the refusal names")
			assert.Empty(t, e.Robot.Requests(), "the Robot calls of the plan")
		})
	}
}

func TestPlanReplacements_PlansAServerItsConnectionListsWithNoRobotCall(t *testing.T) {
	t.Parallel()
	e := onListedServer(t, "2345678", func(e *robotclustertest.Env) { e.Config.RobotServerListRequired = true })

	_, err := e.Cluster.PlanReplacements(context.Background(), e.Desired())

	require.NoError(t, err, "the plan of a listed server")
	assert.Empty(t, e.Robot.Requests(), "the Robot calls of the plan")
}

func TestRobotServerList_AdoptsAServerItNames(t *testing.T) {
	t.Parallel()
	e := onListedServer(t, "2345679, 2345678 ")

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, robotcluster.RobotName(listedSub), e.Robot.State(listedServer).Name, "the adopted server's Robot name")
}

func TestRobotServerListRequired_RefusesALoginWithNoServerListWithNoRobotCall(t *testing.T) {
	t.Parallel()
	e := onListedServer(t, "", func(e *robotclustertest.Env) { e.Config.RobotServerListRequired = true })

	refused := refusedAs(t, e.Cluster.Ensure(context.Background(), e.Desired()), "missing-robot-server-list")

	assert.Contains(t, refused.Detail, "robot_servers", "the refusal names the connection field")
	assert.Contains(t, refused.Detail, fmt.Sprint(listedServer), "the refusal names the number to enter")
	assert.Empty(t, e.Robot.Requests(), "the Robot calls made with no server list")
}
