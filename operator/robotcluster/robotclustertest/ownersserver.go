package robotclustertest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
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
		"with a clean-up still to do": func(e *Env) { e.UntilCleanUpLeft() },
	}
}

// UntilCleanUpLeft leaves a hardware read's step to clean up, its progress and dropped gone from the network's labels.
func (e *Env) UntilCleanUpLeft(dropped ...string) {
	e.T.Helper()
	e.UntilHelper(robotcluster.WorkerReading)
	for _, key := range append(dropped, robotcluster.KeyWorkerInstall) {
		e.RecordWorker(map[string]string{key: ""})
	}
}

func (e *Env) untilNamed(server int64) {
	e.DrivenUntil("subscribe", func() bool { return e.InRobot(server).Name == robotcluster.RobotName(e.Sub) })
}

// UntilNamedAsRobotStopsAnswering drives a subscribe until it named server, whose Robot refused every call after that.
func (e *Env) UntilNamedAsRobotStopsAnswering(server int64) {
	e.T.Helper()
	e.untilRobotStopsAnsweringAtTheName(server, robotcluster.RobotName(e.Sub))
}

// UntilReleasedButItsVSwitch drives a release of server until it cleared the server's name, whose Robot refused every call after that.
func (e *Env) UntilReleasedButItsVSwitch(server int64) {
	e.T.Helper()
	e.untilRobotStopsAnsweringAtTheName(server, "")
	require.Len(e.T, e.VSwitches(), 1, "the vSwitch the release did not cancel")
}

func (e *Env) untilRobotStopsAnsweringAtTheName(server int64, name string) {
	e.T.Helper()
	e.Cluster, e.hooks = e.InstanceThrough(afterCall(func(r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/server/") {
			e.Robot.SetRateLimited(true)
		}
	})), nil
	e.DrivenUntil("subscribe", func() bool { return e.InRobot(server).Name == name })
	require.Equal(e.T, name, e.InRobot(server).Name, "the server's name before Robot stopped answering")
	e.Robot.SetRateLimited(false)
	e.Restart()
}

// RecordOnlyTheCleanUp sends a subscribe that takes the write's answer, but can neither delete the helper nor record the outcome.
func (e *Env) RecordOnlyTheCleanUp() {
	e.T.Helper()
	e.Cloud.FailDeleteOf = map[controlplane.Role]error{robotcluster.RoleHelper: errors.New("the delete was refused by the test")}
	e.Cloud.FailLabelsHolding = map[string]error{robotcluster.KeyWorkerInstall: errors.New("the network update was refused by the test")}
	require.ErrorContains(e.T, e.Ensure(), "refused by the test", "the subscribe that took the write's answer")
	labels := e.Network().Labels
	require.Equal(e.T, []string{robotcluster.WorkerRunning, "true", "false"}, []string{labels[robotcluster.KeyWorkerInstall],
		labels[robotcluster.KeyWorkerPrepared], labels[robotcluster.KeyWorkerBooted]}, "the install, the clean-up and the reset recorded")
}

// EnsureWhileRobotIsLimited sends a subscribe all of whose Robot calls are refused past the request limit, or only those up to
// its first read of server when the limit ends there.
func (e *Env) EnsureWhileRobotIsLimited(server int64, endsAtTheRead bool) error {
	e.T.Helper()
	e.Robot.SetRateLimited(true)
	defer e.Robot.SetRateLimited(false)
	_, _, err := e.InstanceThrough(afterCall(func(r *http.Request) {
		if endsAtTheRead && r.URL.Path == fmt.Sprintf("/server/%d", server) {
			e.Robot.SetRateLimited(false)
		}
	})).EnsureResourcesOwning(context.Background(), e.Desired())
	return err
}

type afterCall func(r *http.Request)

func (after afterCall) RoundTrip(r *http.Request) (*http.Response, error) {
	answer, err := http.DefaultTransport.RoundTrip(r)
	after(r)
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

func (e *Env) WritesTo(server int64, since int) (sent []string) {
	for _, write := range e.Robot.Writes()[since:] {
		if strings.Contains(write.Path, fmt.Sprint(server)) {
			sent = append(sent, write.Method+" "+write.Path)
		}
	}
	return sent
}

// Closed is s with only what an install step opened in it closed.
func (s RobotServer) Closed() RobotServer {
	s.RescueActive = false
	s.Firewall = slices.DeleteFunc(slices.Clone(s.Firewall), func(r robot.Rule) bool { return r.Name == "rescue ssh" })
	return s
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

func (e *Env) AssertStepEnded() {
	e.T.Helper()
	assert.Empty(e.T, e.Helpers(), "helpers standing")
	assert.Zero(e.T, e.Mail.Open(), "mailboxes open")
	assert.Empty(e.T, e.Robot.Keys(), "the install's rescue keys left in Robot")
}
