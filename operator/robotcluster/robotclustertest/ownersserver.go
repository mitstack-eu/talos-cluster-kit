package robotclustertest

import (
	"context"
	"net/http"
	"strings"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const OwnersName = "web-1"

// InstallPoints drive a subscribe to each point of server's install where the next call would reset server.
func InstallPoints(server int64) map[string]func(e *Env) {
	return map[string]func(e *Env){
		"while Robot applies the first changes": func(e *Env) { e.untilNamed(server) },
		"while its hardware read runs":          func(e *Env) { e.UntilHelper(robotcluster.WorkerReading) },
		"while its write runs":                  func(e *Env) { e.UntilHelper(robotcluster.WorkerRunning) },
		"before its write begins":               func(e *Env) { e.UntilWriteIsNext() },
		"once its write is lost": func(e *Env) {
			e.UntilWriteIsNext()
			e.RecordWorker(map[string]string{robotcluster.KeyWorkerInstall: robotcluster.WorkerLost})
		},
		"with a clean-up still to do": func(e *Env) {
			e.UntilHelper(robotcluster.WorkerReading)
			e.RecordWorker(map[string]string{robotcluster.KeyWorkerInstall: ""})
		},
	}
}

func (e *Env) untilNamed(server int64) {
	e.DrivenUntil("subscribe", func() bool { return e.InRobot(server).Name == robotcluster.RobotName(e.Sub) })
}

// UntilNamedAsRobotStopsAnswering drives a subscribe until it named server, whose Robot refused every call after that.
func (e *Env) UntilNamedAsRobotStopsAnswering(server int64) {
	e.T.Helper()
	e.Cluster, e.hooks = e.InstanceThrough(limitedOnceNamed{e.Robot}), nil
	e.untilNamed(server)
	require.Equal(e.T, robotcluster.RobotName(e.Sub), e.InRobot(server).Name, "the server's name before Robot stopped answering")
	e.Robot.SetRateLimited(false)
	e.Restart()
}

type limitedOnceNamed struct{ fake *robottest.Fake }

func (l limitedOnceNamed) RoundTrip(r *http.Request) (*http.Response, error) {
	answer, err := http.DefaultTransport.RoundTrip(r)
	if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/server/") {
		l.fake.SetRateLimited(true)
	}
	return answer, err
}

// RobotServer is what Robot holds of a dedicated server, with the resets it was ever sent.
type RobotServer struct {
	robottest.State
	Firewall []robot.Rule
	Resets   int
}

func (e *Env) InRobot(server int64) RobotServer {
	return RobotServer{e.Robot.State(server), e.Robot.Firewall(server).Input, len(e.Robot.FirewallsAtReset(server))}
}

func (e *Env) NameServer(server int64, name string) {
	e.Robot.EditServer(server, func(_ *robottest.Server, s *robottest.State) { s.Name = name })
}

// TakeOffVSwitch takes server off the cluster's vSwitch, as its owner would, once Robot applied it.
func (e *Env) TakeOffVSwitch(server int64) {
	e.T.Helper()
	client, vswitch := e.Robot.Client(), e.VSwitches()[0].ID
	e.Robot.Settle()
	require.ErrorAs(e.T, client.Uncouple(context.Background(), vswitch, server), new(*robot.Settling), "taking the server off its vSwitch")
	e.Robot.Settle()
	require.NoError(e.T, client.Uncouple(context.Background(), vswitch, server), "the server off its vSwitch once Robot applied it")
}

// TakeBack has server's owner take it off the cluster's vSwitch and name it.
func (e *Env) TakeBack(server int64) {
	e.T.Helper()
	e.TakeOffVSwitch(server)
	e.NameServer(server, OwnersName)
}

// AssertStepEnded asserts that no helper, mailbox or rescue key of an install step is left.
func (e *Env) AssertStepEnded() {
	e.T.Helper()
	assert.Empty(e.T, e.Helpers(), "helpers standing")
	assert.Zero(e.T, e.Mail.Open(), "mailboxes open")
	assert.Empty(e.T, e.Robot.Keys(), "the install's rescue keys left in Robot")
}
