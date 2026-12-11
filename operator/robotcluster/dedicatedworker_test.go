package robotcluster_test

// A dedicated server's worker is read, its image server ordered by a Job inside the cluster with the token the cluster
// holds only while the worker awaits it, and written once that server stands, each step started by what a subscribe
// reads.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	dedicatedSub    = "sub_0d0e0d1c2a3b"
	dedicatedServer = 1000001
)

var sealedSecretsFile = rollout.ComponentFile("sealed-secrets")

// newDedicated is a cluster whose worker runs on dedicatedServer, before its first subscribe.
func newDedicated(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, dedicatedSub, append([]robotclustertest.Option{robotclustertest.WithParams(map[string]string{
		robotcluster.ParamRobotServer: fmt.Sprint(dedicatedServer), "serverType": "cx23,cpx22,cpx32",
	})}, opts...)...)
	e.Robot.AddServer(robottest.Server{Number: dedicatedServer, IP: "203.0.113.60", DC: "FSN1-DC14"})
	return e
}

// imageServerJobs are the files main holds of Jobs that order a worker's image server.
func imageServerJobs(e *robotclustertest.Env) []string {
	var jobs []string
	for path := range e.GitHub.RepoFiles(e.Repo()) {
		if workerimage.IsDedicatedPath(path) {
			jobs = append(jobs, path)
		}
	}
	return jobs
}

// untilImageServerJob subscribes a minute apart as the fakes progress, until main holds a Job that orders the image
// server.
func untilImageServerJob(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	for range 240 {
		if err := e.Ensure(); err != nil && !robotclustertest.Waiting(err) {
			t.Fatalf("the subscribe before main held the image server Job: %v", err)
		}
		if len(imageServerJobs(e)) > 0 {
			return
		}
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
	}
	t.Fatalf("main held no image server Job after 240 subscribes: %s", e.Observe().StatusDetail)
}

func workerLabels(e *robotclustertest.Env) map[string]string {
	return e.Cloud.OnlyNetwork(e.T, e.Plane().Selector()).Labels
}

// recordWorker sets the network's worker labels to labels, dropping each key labels maps to "".
func recordWorker(t *testing.T, e *robotclustertest.Env, labels map[string]string) {
	t.Helper()
	network := e.Cloud.OnlyNetwork(t, e.Plane().Selector())
	next := maps.Clone(network.Labels)
	for k, v := range labels {
		if v == "" {
			delete(next, k)
			continue
		}
		next[k] = v
	}
	require.NoError(t, e.Cloud.SetNetworkLabels(context.Background(), network.ID, next))
}

func TestDedicatedWorker_TheClusterHoldsTheSealedTokenWhileTheWorkerAwaitsItsInstallAndNoTokenOnceItIsWritten(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)

	untilImageServerJob(t, e)

	token, held := sealedToken(e)
	require.True(t, held, "the cluster repository holds the token the image server Job orders with")
	assert.Equal(t, e.HetznerToken, token, "the Hetzner connection's own token, its one source")
	assert.Zero(t, e.Installed(), "the installs before the image server stands")

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall])
	files := e.GitHub.RepoFiles(e.Repo())
	assert.NotContains(t, files, tokenFile, "the token leaves the cluster once the worker is written")
	assert.NotContains(t, files, sealedSecretsFile, "the Sealed Secrets controller leaves with the one secret it opened")
	assert.Empty(t, imageServerJobs(e), "the image server Job of the written worker is taken out")
	assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "the image server once the worker is written")
}

func TestDedicatedWorker_AClusterWhoseAutoscalerIsOnKeepsItsTokenOnceTheWorkerIsWritten(t *testing.T) {
	t.Parallel()
	e := newDedicated(t, func(e *robotclustertest.Env) {
		e.Config.Autoscaler = true
		e.Params["cloudPoolServerTypes"], e.Params["cloudPoolLocations"] = "cpx32", "fsn1"
		e.Params["cloudPoolMin"], e.Params["cloudPoolMax"], e.Params["cloudPoolIdleMinutes"] = "1", "4", "15"
	})

	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	e.EnsureOrWait("the subscribe that carries the release")

	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	token, held := sealedToken(e)
	require.True(t, held, "the autoscaler's token stays")
	assert.Equal(t, e.HetznerToken, token)
}

func TestDedicatedWorker_AFailedImageServerJobIsRefusedNamingWhyAndLeavesTheServerUnwritten(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	why := "creating the image server: the project holds no room for a cx23"
	e.WorkerImageRefuses = why

	_, err := e.Settle()

	refused := refusedAs(t, err, "worker-image-server-failed")
	assert.Contains(t, refused.Detail, why, "the refusal names the Job's failure")
	assert.Zero(t, e.Installed(), "the installs of the dedicated server")
	assert.NotEmpty(t, imageServerJobs(e), "the failed Job stays in main, so its failure stays readable")
}

func TestDedicatedWorker_AReadThatFailsRecordsTheInstallFailedAndOrdersNoImageServer(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	e.WorkerReadFails = "the server booted its rescue system by legacy BIOS"

	_, err := e.Settle()

	refusedAs(t, err, "worker-install-failed")
	assert.Equal(t, robotcluster.WorkerFailed, workerLabels(e)[robotcluster.KeyWorkerInstall])
	assert.Equal(t, 1, e.Reads(), "the reads of the dedicated server")
	assert.Zero(t, e.Installed(), "the installs of the dedicated server")
	assert.Empty(t, imageServerJobs(e), "the image server Jobs committed")
}

func TestDedicatedWorker_ACardOtherThanTheOneReadRecordsTheInstallFailedAndDeletesTheImageServer(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	untilImageServerJob(t, e)
	e.WorkerCard = "02:00:5e:10:00:02"

	_, err := e.Settle()

	refusedAs(t, err, "worker-install-failed")
	assert.Equal(t, robotcluster.WorkerFailed, workerLabels(e)[robotcluster.KeyWorkerInstall])
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "the image server built for the other card")
}

func TestDedicatedWorker_AnImageServerStandingWithoutAPinIsDeletedSoTheJobOrdersOneAndTheWorkerIsWritten(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	untilImageServerJob(t, e)
	network := e.Cloud.OnlyNetwork(t, e.Plane().Selector())
	leftover, err := e.Cloud.CreateServers(context.Background(), controlplane.ServerSpec{
		Name: "leftover-image", ServerType: "cx23", Location: "fsn1", Labels: e.Plane().Labels(robotcluster.RoleImageServer), NetworkIDs: []int64{network.ID},
	})
	require.NoError(t, err)

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assert.NotContains(t, slices.Collect(maps.Keys(e.Cloud.Servers)), leftover[0].ID, "the image server that carries no pin")
}

func TestDedicatedWorker_AReadTheOperatorLostIsReadAgainAndTheWorkerWritten(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	untilImageServerJob(t, e)
	recordWorker(t, e, map[string]string{
		robotcluster.KeyWorkerInstall: robotcluster.WorkerReading,
		robotcluster.KeyWorkerMAC:     "", robotcluster.KeyWorkerVLAN: "", robotcluster.KeyWorkerLocation: "",
	})

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, 2, e.Reads(), "the reads of the dedicated server")
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
}

func TestDedicatedWorker_AWriteTheOperatorLostBeforeTheWorkerJoinedOrdersTheImageServerAgainAndWritesTheWorker(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	recordWorker(t, e, map[string]string{robotcluster.KeyWorkerInstall: robotcluster.WorkerRunning})
	e.LoseWrite()

	obs, err = e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, 1, e.Reads(), "the reads of the dedicated server")
	assert.Equal(t, 2, e.Installed(), "the installs of the dedicated server")
	assert.NotContains(t, e.GitHub.RepoFiles(e.Repo()), tokenFile, "the token leaves the cluster again once the worker is written")
}

func TestDedicatedWorker_AWriteWhoseOutcomeTheOperatorLostAfterTheWorkerJoinedIsRecordedWrittenAndNotWrittenAgain(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	recordWorker(t, e, map[string]string{robotcluster.KeyWorkerInstall: robotcluster.WorkerRunning})

	obs, err = e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall])
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server, which a joined worker takes no second of")
	assert.Empty(t, imageServerJobs(e), "the image server Jobs committed")
}

func TestDedicatedWorker_AWriteTheOperatorLostWhileItsWorkerStillBootsIsNotReadOrWrittenAgain(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	recordWorker(t, e, map[string]string{robotcluster.KeyWorkerInstall: robotcluster.WorkerRunning})
	e.WorkerJoinsIn(5 * time.Minute)

	obs, err = e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall])
	assert.Equal(t, 1, e.Reads(), "the reads of the dedicated server, which a worker still booting takes no second of")
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server, which a worker still booting takes no second of")
}

func TestDedicatedWorker_AddingTheServerToARunningCloudPoolWritesItsWorkerAndKeepsEveryCloudServer(t *testing.T) {
	t.Parallel()
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	before := cloudServerIDs(e)

	e.Robot.AddServer(robottest.Server{Number: dedicatedServer, IP: "203.0.113.60", DC: "FSN1-DC14"})
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(dedicatedServer)
	obs, err = e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, "the Robot worker is written")
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assert.Equal(t, robotcluster.RobotName(cloudOnlySub), e.Robot.State(dedicatedServer).Name, "the server's Robot name")
	assert.Subset(t, cloudServerIDs(e), before, "the Cloud servers the pool ran before")
}

func TestDedicatedWorker_TheRunnersRoomCountsTheWrittenWorkerBesideTheCloudPool(t *testing.T) {
	t.Parallel()
	e := newDedicated(t, withRunners(sharedPool), cloudPoolOf("cpx32", 6), func(e *robotclustertest.Env) {
		e.Params["cloudPoolLocations"], e.Params["cloudPoolMin"], e.Params["cloudPoolIdleMinutes"] = "fsn1", "1", "15"
	})
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	e.EnsureOrWait("the subscribe that carries the release")
	cloudAlone := scaleSetMaxima(t, e)

	report := e.Report()
	for _, node := range report["nodes"].([]map[string]any) {
		if node["name"] == e.Plane().Name("worker") {
			node["allocatable"] = map[string]string{"cpu": "23950m", "memory": "60Gi", "pods": "110"}
		}
	}
	e.Now = e.Now.Add(time.Minute)
	e.SendReport(report)
	e.EnsureOrWait("the subscribe that reads the worker's room")

	withWorker := scaleSetMaxima(t, e)
	assert.Equal(t, map[string]int{"mitstack-ci": 6, "mitstack-ci-medium": 6}, cloudAlone, "the scale sets before a report reads the worker's room")
	assert.Greater(t, withWorker["mitstack-ci"], cloudAlone["mitstack-ci"], "the small scale set once the worker's room is read")
	assert.Contains(t, withWorker, "mitstack-ci-large", "the worker holds a large job no cpx32 does")
}

// cloudServerIDs are the IDs of the cluster's nodes, gateways and Cloud workers.
func cloudServerIDs(e *robotclustertest.Env) []int64 {
	var ids []int64
	for _, r := range []controlplane.Role{controlplane.RoleNode, controlplane.RoleGateway, controlplane.RoleCloudWorker} {
		for _, s := range e.ByRole(r) {
			ids = append(ids, s.ID)
		}
	}
	slices.Sort(ids)
	return ids
}
