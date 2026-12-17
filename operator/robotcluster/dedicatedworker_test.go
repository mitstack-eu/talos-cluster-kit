package robotcluster_test

// A dedicated server's worker is read, its image server ordered by a Job inside the cluster with the token the cluster
// holds only while the worker awaits it, and written once that server stands, each step started by what a subscribe
// reads.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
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

// untilImageServerJob subscribes until main holds a Job that orders the image server.
func untilImageServerJob(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	subscribeUntil(t, e, "the subscribes until main holds the image server Job", func() bool { return len(imageServerJobs(e)) > 0 })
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

func TestDedicatedWorker_AReadWorkerIsWrittenWhileASuccessorGatewayHoldsTheGatewayAddressAsAnAlias(t *testing.T) {
	t.Parallel()
	e := addingServer(t, autoscaled)
	subscribeUntil(t, e, "the subscribes until the worker is read with the token on main", func() bool {
		_, held := e.GitHub.RepoFiles(e.Repo())[tokenFile]
		return held && workerLabels(e)[robotcluster.KeyWorkerInstall] == robotcluster.WorkerRead
	})
	require.Empty(t, imageServerJobs(e), "the image server Jobs main holds before the gateway is replaced")
	old := controlplane.ServersIn(e.ByRole(controlplane.RoleGateway), controlplane.GatewayLocation)[0]
	successor := e.BuildSuccessor(old)
	e.MoveGatewayAddress(old, successor)
	require.NoError(t, e.Cloud.DeleteServer(context.Background(), old.ID))

	subscribeUntil(t, e, "the subscribes until main holds the image server Job", func() bool {
		held := len(imageServerJobs(e)) > 0
		require.True(t, held || e.Observe().Redrive, "an observe before main holds the image server Job asks for a subscribe")
		return held
	})
	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall])
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assert.Equal(t, []int64{successor.ID}, controlplane.IDs(e.ByRole(controlplane.RoleGateway), controlplane.ServerID), "the gateways once the worker is written")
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

	refusedAs(t, err, "worker-card-changed")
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

func TestDedicatedWorker_OfRunnersThatIsolateJobsIsWrittenFromAnImageBuiltWithTheCrunExtension(t *testing.T) {
	t.Parallel()
	e := newDedicated(t, withRunners(isolatingPool))

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, "the Robot worker is written")
	assert.Contains(t, strings.Join(imageServerBuild(t, e), " "), " --system-extension-image "+tools.Pin("TALOS_CRUN_EXTENSION")+" ",
		"the image server's build")
}

// settledDedicatedRunners is a runner cluster whose written worker runs beside a Cloud pool of at most six cx43s,
// once its subscribe carries the release and before any node report reads the worker's room.
func settledDedicatedRunners(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := newDedicated(t, withRunners(sharedPool), cloudPoolOf("cx43", 6), func(e *robotclustertest.Env) {
		e.Params["cloudPoolLocations"], e.Params["cloudPoolMin"], e.Params["cloudPoolIdleMinutes"] = "fsn1", "1", "15"
	})
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	e.EnsureOrWait("the subscribe that carries the release")
	return e
}

// reportWorkerRoom sends a node report a minute on that reads the worker offering 23950m CPU and 60Gi.
func reportWorkerRoom(e *robotclustertest.Env) {
	e.T.Helper()
	report := e.Report()
	for _, node := range report["nodes"].([]map[string]any) {
		if node["name"] == e.Plane().Name("worker") {
			node["allocatable"] = map[string]string{"cpu": "23950m", "memory": "60Gi", "pods": "110"}
		}
	}
	e.Now = e.Now.Add(time.Minute)
	e.SendReport(report)
}

func TestDedicatedWorker_TheObserveSaysTheWrittenWorkerAddsNoRunnerRoomUntilANodeReportReadsIt(t *testing.T) {
	t.Parallel()
	e := settledDedicatedRunners(t)
	unreported := e.Plane().Name("worker") + " adds no room until a node report reads it"

	e.ReportNodes()
	unread := e.Observe()
	reportWorkerRoom(e)
	e.EnsureOrWait("the subscribe that reads the worker's room")
	e.Progress()
	reportWorkerRoom(e)
	read := e.Observe()

	require.Equal(t, contract.Present, unread.State, "the observe before a report reads the worker's room: %s", unread.StatusDetail)
	assert.Contains(t, unread.StatusDetail, "runners at once: small 12, medium 12 and large 6, on 6 cx43 holding 2, 2 and 1 each; ", "the maxima before a report reads the worker's room")
	kept := unread.StatusDetail[:min(len(unread.StatusDetail), 300)]
	assert.Contains(t, kept, unreported, "the first 300 bytes, all the platform keeps, name the worker no report has read")
	assert.Contains(t, kept, "are on network", "the first 300 bytes still name the nodes' network the detail opened with before")
	require.Equal(t, contract.Present, read.State, "the observe once a report reads the worker's room: %s", read.StatusDetail)
	assert.NotContains(t, read.StatusDetail, unreported, "the observe once a report reads the worker's room")
}

func TestDedicatedWorker_TheRunnersRoomCountsTheWrittenWorkerBesideTheCloudPool(t *testing.T) {
	t.Parallel()
	e := settledDedicatedRunners(t)
	cloudAlone := scaleSetMaxima(t, e)

	reportWorkerRoom(e)
	e.EnsureOrWait("the subscribe that reads the worker's room")

	withWorker := scaleSetMaxima(t, e)
	assert.Equal(t, map[string]int{"mitstack-ci": 12, "mitstack-ci-medium": 12, "mitstack-ci-large": 6}, cloudAlone,
		"the scale sets before a report reads the worker's room")
	assert.Greater(t, withWorker["mitstack-ci"], cloudAlone["mitstack-ci"], "the small scale set once the worker's room is read")
	assert.Greater(t, withWorker["mitstack-ci-large"], cloudAlone["mitstack-ci-large"], "the large scale set once the worker's room is read")
}

// numberLabel is spelled out, since a network an operator labelled must stay readable to every later release.
const numberLabel = "mitstack.dev/worker-server"

// sendUpdate sends job's one upgrade call, after which the platform's calls arrive as subscribes.
func sendUpdate(e *robotclustertest.Env, job string) error {
	ctx := events.WithEnvelope(context.Background(), events.Envelope{
		SubscriptionID: e.Sub, Operation: robotcluster.OperationUpgrade, IdempotencyKey: fmt.Sprintf("%s:%s:%s:1", e.Sub, robotcluster.OperationUpgrade, job),
	})
	_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
	if robotclustertest.Waiting(err) {
		return nil
	}
	return err
}

// addingServer is a running Cloud pool, changed by opts, just after the Update, job_add, that names dedicatedServer.
func addingServer(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, cloudOnlySub, append([]robotclustertest.Option{cloudOnly}, opts...)...)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe of the Cloud pool: %s", obs.StatusDetail)
	e.Robot.AddServer(robottest.Server{Number: dedicatedServer, IP: "203.0.113.60", DC: "FSN1-DC14"})
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(dedicatedServer)
	require.NoError(t, sendUpdate(e, "job_add"), "the Update that names the server")
	return e
}

// ending brings the install addingServer began to the state a test starts from.
type ending func(t *testing.T, e *robotclustertest.Env)

func failRead(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	e.WorkerReadFails = "the rescue system gave no answer"
	_, err := e.Settle()
	refusedAs(t, err, "worker-install-failed")
	e.WorkerReadFails = ""
}

func failWrite(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	untilImageServerJob(t, e)
	e.WorkerCard = "02:00:5e:10:00:02"
	_, err := e.Settle()
	refusedAs(t, err, "worker-card-changed")
	e.WorkerCard = ""
}

// failImageServer fails the Job that orders the image server, so the read stands and no write began.
func failImageServer(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	e.WorkerImageRefuses = "the project holds no room for a cx23"
	_, err := e.Settle()
	refusedAs(t, err, "worker-image-server-failed")
	e.WorkerImageRefuses = ""
}

// loseWith leaves the record at status with no process that runs it, as an operator that stopped leaves it.
func loseWith(status string) ending {
	return func(t *testing.T, e *robotclustertest.Env) {
		t.Helper()
		untilImageServerJob(t, e)
		recordWorker(t, e, map[string]string{robotcluster.KeyWorkerInstall: status})
	}
}

func robotReading(t *testing.T, e *robotclustertest.Env, resource string) contract.Observation {
	t.Helper()
	obs, err := e.Cluster.Observers()[resource].ObserveResource(context.Background(), contract.ResourceRef{Name: resource, Desired: e.Desired()})
	require.NoError(t, err, "observing %s", resource)
	return obs
}

func TestDedicatedWorker_AnUpdateNamingNoServerReleasesAnUnwrittenOneAndThePoolRunsOnItsCloudWorkers(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]ending{
		"after a hardware read that failed":       failRead,
		"after a write that failed":               failWrite,
		"after an image server Job that failed":   failImageServer,
		"after a hardware read the operator lost": loseWith(robotcluster.WorkerReading),
		"after a write the operator lost":         loseWith(robotcluster.WorkerRunning),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			before := cloudServerIDs(e)
			end(t, e)
			installs := e.Installed()
			e.Params[robotcluster.ParamRobotServer] = ""

			require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server")
			e.Progress()
			obs, err := e.Settle()

			require.NoError(t, err, "the subscribes after the Update: %s", obs.StatusDetail)
			assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
			assert.Empty(t, e.Robot.State(dedicatedServer).Name, "the server's Robot name")
			assert.Equal(t, "allow all", e.Robot.Firewall(dedicatedServer).Input[0].Name, "the server's first inbound rule")
			for _, v := range e.Robot.VSwitches() {
				assert.True(t, v.Cancelled, "vSwitch %d is cancelled", v.ID)
			}
			network := e.Cloud.OnlyNetwork(t, e.Plane().Selector())
			for label := range network.Labels {
				assert.NotContains(t, label, "mitstack.dev/worker-", "the labels left on the cluster network")
			}
			assert.Empty(t, network.VSwitchSubnets, "the network's vSwitch subnets")
			for _, lb := range e.Cloud.LoadBalancers {
				assert.Empty(t, lb.TargetIPs, "load balancer %s's address targets", lb.Name)
			}
			for _, resource := range []string{robotcluster.ResourceDedicatedServer, robotcluster.ResourceVSwitch, robotcluster.ResourceRobotFirewall} {
				assert.Equal(t, contract.Absent, robotReading(t, e, resource).State, resource)
			}
			assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "the image servers left")
			assert.Empty(t, imageServerJobs(e), "the image server Jobs left in main")
			assert.Equal(t, installs, e.Installed(), "the installs after the Update")
			assert.Subset(t, cloudServerIDs(e), before, "the Cloud servers the pool ran before")
		})
	}
}

func TestDedicatedWorker_AFailedWriteIsKeptUntilAReport15MinutesLaterLeavesItsWorkerOut(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failWrite(t, e)
	e.Params[robotcluster.ParamRobotServer] = ""
	require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server")

	for range 10 {
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
		e.EnsureOrWait("a subscribe while a report may still list the worker")
	}

	assert.Equal(t, robotcluster.RobotName(cloudOnlySub), e.Robot.State(dedicatedServer).Name, "the server's Robot name 10 minutes after the Update")
	obs := e.Observe()
	assert.Equal(t, contract.Unknown, obs.State, "the cluster")
	assert.Contains(t, obs.StatusDetail, "node report", "what the release waits on")
}

func TestDedicatedWorker_AnUpdateNamingNoServerKeepsTheOneWhoseWorkerJoinedAlthoughItsWriteReadFailed(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the install: %s", obs.StatusDetail)
	recordWorker(t, e, map[string]string{robotcluster.KeyWorkerInstall: robotcluster.WorkerFailed})
	e.Params[robotcluster.ParamRobotServer] = ""

	require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server")
	e.Progress()
	_, err = e.Settle()

	refusedAs(t, err, "dedicated-server-removed")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
	assert.Equal(t, robotcluster.RobotName(cloudOnlySub), e.Robot.State(dedicatedServer).Name, "the server's Robot name")
}

func TestDedicatedWorker_AFailedInstallWhoseNumberIsEmptyIsKeptByASubscribeAndByARecordThatNamesNoServer(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failRead(t, e)
	e.Params[robotcluster.ParamRobotServer] = ""
	requests := len(e.Robot.Requests())

	subscribed := e.Ensure()
	recordWorker(t, e, map[string]string{numberLabel: ""})
	updated := sendUpdate(e, "job_release")

	assert.Contains(t, refusedAs(t, subscribed, "dedicated-server-removed").Detail, fmt.Sprint(dedicatedServer), "the server the refusal names")
	refusedAs(t, updated, "dedicated-server-removed")
	assert.Equal(t, robotcluster.WorkerFailed, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
	assert.Len(t, e.Robot.Requests(), requests, "the requests Robot received")
}

func TestDedicatedWorker_AFailedInstallReadsTheServerPresentAndUnhealthyWithItsNumberNamedOrEmpty(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	require.Nil(t, robotReading(t, e, robotcluster.ResourceDedicatedServer).Unhealthy, "the server's health before its install failed")
	failRead(t, e)

	for _, number := range []string{fmt.Sprint(dedicatedServer), ""} {
		e.Params[robotcluster.ParamRobotServer] = number

		obs := robotReading(t, e, robotcluster.ResourceDedicatedServer)

		assert.Equal(t, contract.Present, obs.State, "the server with the number %q: %s", number, obs.StatusDetail)
		require.NotNil(t, obs.Unhealthy, "the server's health with the number %q", number)
		assert.Equal(t, "the install in the rescue system failed or did not finish in time", obs.Unhealthy.Cause, "the cause the catalogue lists, word for word")
		assert.Contains(t, obs.Unhealthy.Detail, fmt.Sprint(dedicatedServer), "the server the detail names")
	}
}

func TestDedicatedWorker_AnUpdateNamingTheServerAgainStartsItsInstallOver(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		end      ending
		installs int
	}{
		{"after a hardware read that failed", failRead, 1},
		{"after a write that failed", failWrite, 2},
		{"after an image server Job that failed", failImageServer, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			tc.end(t, e)

			require.NoError(t, sendUpdate(e, "job_again"), "the Update that names the server again")
			e.Progress()
			obs, err := e.Settle()

			require.NoError(t, err, "the subscribes after the Update: %s", obs.StatusDetail)
			assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
			assert.Equal(t, 2, e.Reads(), "the hardware reads")
			assert.Equal(t, tc.installs, e.Installed(), "the installs")
		})
	}
}

func TestDedicatedWorker_AFailedInstallIsNotStartedOverByItsOwnUpdatesRetryNorByASubscribeNorByAKeyWithNoJob(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failRead(t, e)

	retried, subscribed, keyless := sendUpdate(e, "job_add"), e.Ensure(), sendUpdate(e, "")

	refusedAs(t, retried, "worker-install-failed")
	refusedAs(t, subscribed, "worker-install-failed")
	refusedAs(t, keyless, "worker-install-failed")
	assert.Equal(t, 1, e.Reads(), "the hardware reads")
	assert.Equal(t, robotcluster.WorkerFailed, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
}

func TestDedicatedWorker_AnotherServerIsRefusedWhileTheClusterHoldsOneAndTakenOnceAnUpdateReleasedThat(t *testing.T) {
	t.Parallel()
	const otherServer = 1000002
	e := addingServer(t)
	e.Robot.AddServer(robottest.Server{Number: otherServer, IP: "203.0.113.61", DC: "FSN1-DC14"})
	failRead(t, e)
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(otherServer)
	requests := len(e.Robot.Requests())

	refused := sendUpdate(e, "job_other")

	assert.Contains(t, refusedAs(t, refused, "dedicated-server-changed").Detail, fmt.Sprint(dedicatedServer), "the server the refusal names")
	assert.Len(t, e.Robot.Requests(), requests, "the requests Robot received")

	e.Params[robotcluster.ParamRobotServer] = ""
	require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server")
	obs, err := e.Settle()
	require.NoError(t, err, "the release: %s", obs.StatusDetail)
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(otherServer)
	require.NoError(t, sendUpdate(e, "job_other_again"), "the Update that names the other server")
	e.Progress()
	obs, err = e.Settle()

	require.NoError(t, err, "the other server's install: %s", obs.StatusDetail)
	assert.Empty(t, e.Robot.State(dedicatedServer).Name, "the released server's Robot name")
	assert.Equal(t, robotcluster.RobotName(cloudOnlySub), e.Robot.State(otherServer).Name, "the other server's Robot name")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
}

func TestDedicatedWorker_AnUnsubscribeNamingNoServerReleasesTheOneAFailedInstallHolds(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failRead(t, e)
	e.Params[robotcluster.ParamRobotServer] = ""

	err := e.Delete()

	require.NoError(t, err, "the unsubscribe")
	assert.Empty(t, e.Robot.State(dedicatedServer).Name, "the server's Robot name")
	assert.Zero(t, e.Cloud.Count(), "the Cloud resources left")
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
