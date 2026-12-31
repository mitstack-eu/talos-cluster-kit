package robotcluster_test

// A dedicated server's worker is read, its image server ordered by a Job inside the cluster with the token the cluster
// holds only while the worker awaits it, and written once that server stands, each step started by what a subscribe
// reads.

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
	return heldPaths(e, workerimage.IsDedicatedPath)
}

// untilImageServerJob subscribes until main holds a Job that orders the image server.
func untilImageServerJob(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	e.SubscribeUntil("the subscribes until main holds the image server Job", func() bool { return len(imageServerJobs(e)) > 0 })
}

func workerLabels(e *robotclustertest.Env) map[string]string {
	return e.Cloud.OnlyNetwork(e.T, e.Plane().Selector()).Labels
}

func TestDedicatedWorker_TheClusterHoldsTheSealedTokenWhileTheWorkerAwaitsItsInstallAndNoTokenOnceItIsWritten(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)

	untilImageServerJob(t, e)

	assertHoldsTheConnectionsToken(t, e)
	assert.Zero(t, e.Installed(), "the installs before the image server stands")

	e.SettlePresent()

	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall])
	files := e.GitHub.RepoFiles(e.Repo())
	assert.NotContains(t, files, tokenFile, "the token leaves the cluster once the worker is written")
	assert.NotContains(t, files, sealedSecretsFile, "the Sealed Secrets controller leaves with the one secret it opened")
	assert.Empty(t, imageServerJobs(e), "the image server Job of the written worker is taken out")
	assert.Empty(t, e.ByRole(robotcluster.RoleImageServer), "the image server once the worker is written")
}

// withAutoscaledPool adds a Cloud pool in nbg1 the cluster autoscaler scales beside the dedicated worker.
func withAutoscaledPool(e *robotclustertest.Env) {
	e.Config.Autoscaler = true
	withCloudPool("cpx32", "nbg1", 1)(e)
	e.Params["cloudPoolMax"], e.Params["cloudPoolIdleMinutes"] = "4", "15"
}

func TestDedicatedWorker_OnAClusterWhoseAutoscalerIsOnCountsTowardAZoneOnceItIsWrittenAndLeavesTheAutoscalerItsToken(t *testing.T) {
	t.Parallel()
	e := newDedicated(t, withAutoscaledPool)

	untilImageServerJob(t, e)

	require.NotEqual(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall])
	require.Equal(t, "fsn1", workerLabels(e)[robotcluster.KeyWorkerLocation], "the location the hardware read recorded")
	assert.Equal(t, 1, instances(e, "argocd", "argocd-server"), "the instances of Argo CD's server while the pool's steady worker in nbg1 alone can take one")

	settleWithRelease(e)

	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall])
	assert.Equal(t, 2, instances(e, "argocd", "argocd-server"), "the instances of Argo CD's server once the worker runs in fsn1")
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assertHoldsTheConnectionsToken(t, e)
}

func TestDedicatedWorker_AReadWorkerIsWrittenWhileASuccessorGatewayHoldsTheGatewayAddressAsAnAlias(t *testing.T) {
	t.Parallel()
	e := addingServer(t, autoscaled)
	e.SubscribeUntil("the subscribes until the worker is read with the token on main", func() bool {
		_, held := e.GitHub.RepoFiles(e.Repo())[tokenFile]
		return held && workerLabels(e)[robotcluster.KeyWorkerInstall] == robotcluster.WorkerRead
	})
	require.Empty(t, imageServerJobs(e), "the image server Jobs main holds before the gateway is replaced")
	old := controlplane.ServersIn(e.ByRole(controlplane.RoleGateway), controlplane.GatewayLocation)[0]
	successor := e.BuildSuccessor(old)
	e.MoveGatewayAddress(old, successor)
	require.NoError(t, e.Cloud.DeleteServer(context.Background(), old.ID))

	e.SubscribeUntil("the subscribes until main holds the image server Job", func() bool {
		held := len(imageServerJobs(e)) > 0
		require.True(t, held || e.Observe().Redrive, "an observe before main holds the image server Job asks for a subscribe")
		return held
	})
	e.SettlePresent()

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

	failRead(t, e)

	assert.Equal(t, robotcluster.WorkerFailed, workerLabels(e)[robotcluster.KeyWorkerInstall])
	assert.Equal(t, 1, e.Reads(), "the reads of the dedicated server")
	assert.Zero(t, e.Installed(), "the installs of the dedicated server")
	assert.Empty(t, imageServerJobs(e), "the image server Jobs committed")
}

func TestDedicatedWorker_ACardOtherThanTheOneReadRecordsTheInstallFailedAndDeletesTheImageServer(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)

	failWrite(t, e)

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

	e.SettlePresent()

	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assert.NotContains(t, slices.Collect(maps.Keys(e.Cloud.Servers)), leftover[0].ID, "the image server that carries no pin")
}

func TestDedicatedWorker_AReadTheOperatorLostIsReadAgainAndTheWorkerWritten(t *testing.T) {
	t.Parallel()
	e := newDedicated(t)
	untilImageServerJob(t, e)
	e.RecordWorker(map[string]string{
		robotcluster.KeyWorkerInstall: robotcluster.WorkerReading,
		robotcluster.KeyWorkerMAC:     "", robotcluster.KeyWorkerVLAN: "", robotcluster.KeyWorkerLocation: "",
	})

	e.SettlePresent()

	assert.Equal(t, 2, e.Reads(), "the reads of the dedicated server")
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
}

func TestDedicatedWorker_AWriteTheOperatorLostIsWrittenAgainOnlyBeforeItsWorkerJoinedAndIsNotReadAgain(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		lose     func(e *robotclustertest.Env)
		installs int
	}{
		"before the worker joined, the image server is ordered again": {func(e *robotclustertest.Env) { e.LoseWrite() }, 2},
		"after the worker joined, it is recorded written":             {func(*robotclustertest.Env) {}, 1},
		"while its worker still boots":                                {func(e *robotclustertest.Env) { e.WorkerJoinsIn(5 * time.Minute) }, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newDedicated(t)
			e.SubscribeUntil("the subscribes until the read is recorded", func() bool { return workerLabels(e)[robotcluster.KeyWorkerMAC] != "" })
			read := workerLabels(e)
			e.SettlePresent()
			e.RecordWorker(map[string]string{robotcluster.KeyWorkerInstall: robotcluster.WorkerRunning,
				robotcluster.KeyWorkerMAC: read[robotcluster.KeyWorkerMAC], robotcluster.KeyWorkerVLAN: read[robotcluster.KeyWorkerVLAN]})
			tc.lose(e)

			e.SettlePresent()

			assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall])
			assert.Equal(t, 1, e.Reads(), "the reads of the dedicated server")
			assert.Equal(t, tc.installs, e.Installed(), "the installs of the dedicated server")
			assert.NotContains(t, e.GitHub.RepoFiles(e.Repo()), tokenFile, "the token leaves the cluster once the worker is written")
			assert.Empty(t, imageServerJobs(e), "the image server Jobs committed")
		})
	}
}

func TestDedicatedWorker_AddingTheServerToARunningCloudPoolWritesItsWorkerAndKeepsEveryCloudServer(t *testing.T) {
	t.Parallel()
	e := settledCloudOnly(t)
	before, zonesRun := cloudServerActions(e), e.ZonesRun()

	e.Robot.AddServer(robottest.Server{Number: dedicatedServer, IP: "203.0.113.60", DC: "FSN1-DC14"})
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(dedicatedServer)
	obs := e.SettlePresent()

	assert.Contains(t, obs.StatusDetail, "the Robot worker is written")
	assert.Equal(t, 1, e.Installed(), "the installs of the dedicated server")
	assert.Equal(t, robotcluster.RobotName(cloudOnlySub), e.Robot.State(dedicatedServer).Name, "the server's Robot name")
	assert.Subset(t, cloudServerActions(e), before, "the Cloud servers the pool ran before, each with no further action sent")
	assert.Equal(t, zonesRun, e.ZonesRun(), "the zones whose rollout Job ran, which reboots a node to upgrade its Talos")
}

func TestDedicatedWorker_OfRunnersThatIsolateJobsIsWrittenFromAnImageBuiltWithTheCrunExtension(t *testing.T) {
	t.Parallel()
	e := newDedicated(t, withRunners(isolatingPool))

	obs := e.SettlePresent()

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
	return settleWithRelease(e)
}

func reportWorkerRoom(e *robotclustertest.Env) {
	e.T.Helper()
	reportMeasuring(e, e.Plane().Name("worker"), map[string]any{"cpu": "23950m", "memory": "60Gi", "pods": "110"})
}

func TestDedicatedWorker_TheObserveSaysTheWrittenWorkerAddsNoRunnerRoomUntilANodeReportReadsIt(t *testing.T) {
	t.Parallel()
	e := settledDedicatedRunners(t)
	unreported := e.Plane().Name("worker") + " adds no room until a node report reads it"

	e.ReportNodes()
	unread := e.ObservePresent("before a report reads the worker's room")
	reportWorkerRoom(e)
	e.EnsureOrWait("the subscribe that reads the worker's room")
	e.Progress()
	reportWorkerRoom(e)
	read := e.ObservePresent("once a report reads the worker's room")

	assert.Contains(t, unread.StatusDetail, "runners at once: small 12, medium 12 and large 6, on 6 cx43 holding 2, 2 and 1 each; ", "the maxima before a report reads the worker's room")
	kept := unread.StatusDetail[:min(len(unread.StatusDetail), 300)]
	assert.Contains(t, kept, unreported, "the first 300 bytes, all the platform keeps, name the worker no report has read")
	assert.Contains(t, kept, "are on network", "the first 300 bytes still name the nodes' network the detail opened with before")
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
	_, err := reportedByUpdate(e, job)
	return err
}

// reportedByUpdate is sendUpdate that returns the resources the call reports.
func reportedByUpdate(e *robotclustertest.Env, job string) ([]contract.CreatedResource, error) {
	ctx := events.WithEnvelope(context.Background(), events.Envelope{
		SubscriptionID: e.Sub, Operation: robotcluster.OperationUpgrade, IdempotencyKey: fmt.Sprintf("%s:%s:%s:1", e.Sub, robotcluster.OperationUpgrade, job),
	})
	created, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
	if robotclustertest.Waiting(err) {
		return created, nil
	}
	return created, err
}

// addingServer is a running Cloud pool, changed by opts, just after the Update, job_add, that names dedicatedServer.
func addingServer(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, cloudOnlySub, append([]robotclustertest.Option{cloudOnly}, opts...)...)
	e.SettlePresent()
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
	assertRefused(t, err, "worker-install-failed")
	e.WorkerReadFails = ""
}

func failWrite(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	untilImageServerJob(t, e)
	e.WorkerCard = "02:00:5e:10:00:02"
	_, err := e.Settle()
	assertRefused(t, err, "worker-card-changed")
	e.WorkerCard = ""
}

// failImageServer fails the Job that orders the image server, so the read stands and no write began.
func failImageServer(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	e.WorkerImageRefuses = "the project holds no room for a cx23"
	_, err := e.Settle()
	assertRefused(t, err, "worker-image-server-failed")
	e.WorkerImageRefuses = ""
}

// loseWith leaves the record at status with no process that runs it, as an operator that stopped leaves it.
func loseWith(status string) ending {
	return func(t *testing.T, e *robotclustertest.Env) {
		t.Helper()
		untilImageServerJob(t, e)
		e.RecordWorker(map[string]string{robotcluster.KeyWorkerInstall: status})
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
		"after a first step that failed with its clean-up": func(t *testing.T, e *robotclustertest.Env) {
			failRead(t, e)
			beganOnly(t, e)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			before := cloudServerActions(e)
			end(t, e)
			installs := e.Installed()
			e.Robot.AddVSwitch(robotcluster.RobotName(e.Sub), 4001, false)
			e.Params[robotcluster.ParamRobotServer] = ""

			require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server")
			e.Progress()
			e.SettlePresent()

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
			assert.Subset(t, cloudServerActions(e), before, "the Cloud servers the pool ran before, each with no further action sent")
		})
	}
}

func TestDedicatedWorker_AnUpdateNamingNoServerReportsNoRobotResourceWhileTheUnwrittenOneIsReleased(t *testing.T) {
	t.Parallel()
	for name, start := range map[string]func(*testing.T) *robotclustertest.Env{
		"on a cluster that ran before the server was named": func(t *testing.T) *robotclustertest.Env { return addingServer(t) },
		"on a cluster first ordered with the server": func(t *testing.T) *robotclustertest.Env {
			e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
			e.Robot.AddServer(robottest.Server{Number: dedicatedServer, IP: "203.0.113.60", DC: "FSN1-DC14"})
			e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(dedicatedServer)
			return e
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := start(t)
			failRead(t, e)
			e.Params[robotcluster.ParamRobotServer] = ""
			named := 0

			for ; named < 60 && e.Robot.State(dedicatedServer).Name != ""; named++ {
				created, err := reportedByUpdate(e, "job_release")
				require.NoError(t, err, "call %d of the Update that names no server", named)
				for _, c := range created {
					assert.NotContains(t, []string{robotcluster.ResourceDedicatedServer, robotcluster.ResourceVSwitch, robotcluster.ResourceRobotFirewall},
						c.Name, "a resource call %d reports", named)
				}
				e.Now = e.Now.Add(time.Minute)
				e.Progress()
			}

			assert.Positive(t, named, "the calls sent while the server still carried the cluster's name")
			assert.Empty(t, e.Robot.State(dedicatedServer).Name, "the released server's Robot name")
		})
	}
}

func TestDedicatedWorker_AFailedWriteIsKeptUntilAReport15MinutesLaterLeavesItsWorkerOut(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failWrite(t, e)
	e.Params[robotcluster.ParamRobotServer] = ""
	require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server")

	subscribeAMinute(e, 10, "a subscribe while a report may still list the worker")

	assert.Equal(t, robotcluster.RobotName(cloudOnlySub), e.Robot.State(dedicatedServer).Name, "the server's Robot name 10 minutes after the Update")
	obs := e.Observe()
	assert.Equal(t, contract.Unknown, obs.State, "the cluster")
	assert.Contains(t, obs.StatusDetail, "node report", "what the release waits on")
}

func TestDedicatedWorker_AnUpdateNamingNoServerKeepsTheOneWhoseWorkerJoinedWhateverStepItsRecordNames(t *testing.T) {
	t.Parallel()
	for _, recorded := range []string{robotcluster.WorkerFailed, robotcluster.WorkerReading, robotcluster.WorkerRead} {
		t.Run(recorded, func(t *testing.T) {
			t.Parallel()
			e := holdingServer(t)
			e.RecordWorker(map[string]string{robotcluster.KeyWorkerInstall: recorded})

			require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server")
			e.Progress()
			_, err := e.Settle()

			assertRefused(t, err, "dedicated-server-removed")
			assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
			assert.Equal(t, robotcluster.RobotName(cloudOnlySub), e.Robot.State(dedicatedServer).Name, "the server's Robot name")
		})
	}
}

func TestDedicatedWorker_AFailedInstallWhoseNumberIsEmptyIsKeptByASubscribeAndByARecordThatNamesNoServer(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failRead(t, e)
	e.Params[robotcluster.ParamRobotServer] = ""
	requests := len(e.Robot.Requests())

	subscribed := e.Ensure()
	e.RecordWorker(map[string]string{numberLabel: ""})
	updated := sendUpdate(e, "job_release")

	assert.Contains(t, refusedAs(t, subscribed, "dedicated-server-removed").Detail, fmt.Sprint(dedicatedServer), "the server the refusal names")
	assertRefused(t, updated, "dedicated-server-removed")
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
			e.SettlePresent()

			assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
			assert.Equal(t, 2, e.Reads(), "the hardware reads")
			assert.Equal(t, tc.installs, e.Installed(), "the installs")
		})
	}
}

func TestDedicatedWorker_AServerItsOwnerTookBackOrRenamedDuringItsInstallIsLeftAloneUntilItsOwnerDecides(t *testing.T) {
	t.Parallel()
	for name, step := range robotclustertest.InstallPoints(dedicatedServer) {
		for _, tc := range []struct {
			class, asks    string
			change, decide func(e *robotclustertest.Env)
		}{
			{"dedicated-server-taken-back", "restart it and set its firewall in Robot", func(e *robotclustertest.Env) { e.TakeBack(dedicatedServer) }, func(e *robotclustertest.Env) {
				assert.Empty(e.T, e.ByRole(robotcluster.RoleImageServer), "the image servers left")
				require.NoError(e.T, sendUpdate(e, "job_again"), "the Update that names the server again")
				e.Progress()
			}},
			{"dedicated-server-renamed", "name it mitstack-", func(e *robotclustertest.Env) { e.NameServer(dedicatedServer, robotclustertest.OwnersName) }, func(e *robotclustertest.Env) {
				assert.Len(e.T, e.VSwitches(), 1, "the cluster's vSwitch")
				e.NameServer(dedicatedServer, robotcluster.RobotName(e.Sub))
				e.Robot.Settle()
			}},
		} {
			t.Run(tc.class+" "+name, func(t *testing.T) {
				t.Parallel()
				e := addingServer(t)
				step(e)
				tc.change(e)
				before := e.InRobot(dedicatedServer).Closed()

				for range 2 {
					_, err := e.Settle()

					assert.Equal(t, before, e.InRobot(dedicatedServer), "the server its owner changed")
					assert.Contains(t, refusedAs(t, err, tc.class).Detail, tc.asks, "what the refusal asks of its owner")
				}
				e.AssertStepEnded()

				tc.decide(e)
				e.SettlePresent()
				assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
				assert.Equal(t, "disk", e.Robot.State(dedicatedServer).Booted, "the server's boot")
			})
		}
	}
}

func TestDedicatedWorker_AServerAnotherSubscriptionOrItsOwnerNamedDuringItsInstallIsLeftAlone(t *testing.T) {
	t.Parallel()
	for name, until := range map[string]func(e *robotclustertest.Env){
		"mitstack-sub-another":      func(e *robotclustertest.Env) { e.UntilHelper(robotcluster.WorkerRunning) },
		robotclustertest.OwnersName: func(e *robotclustertest.Env) { e.UntilNamedAsRobotStopsAnswering(dedicatedServer) },
	} {
		e := addingServer(t)
		until(e)
		e.NameServer(dedicatedServer, name)
		before := e.InRobot(dedicatedServer)

		_, err := e.Settle()

		assertRefused(t, err, "dedicated-server-taken-back")
		assert.Equal(t, before, e.InRobot(dedicatedServer), "the server named %s", name)
	}
}

func TestDedicatedWorker_AWrittenServerRenamedWithItsHelperStillToDeleteIsNamedAgainWithNoReset(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	e.SettlePresent()
	e.RecordWorker(map[string]string{robotcluster.KeyWorkerHelper: "7", robotcluster.KeyWorkerBooted: "false"})
	e.NameServer(dedicatedServer, robotclustertest.OwnersName)
	resets := e.InRobot(dedicatedServer).Resets

	_, last := e.DrivenUntil("subscribe", func() bool { return e.Robot.State(dedicatedServer).Name == robotcluster.RobotName(e.Sub) })

	require.NoError(t, last.Err(), "the subscribe that names the server")
	assert.Equal(t, resets, e.InRobot(dedicatedServer).Resets, "the resets sent to the server")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
}

func TestDedicatedWorker_AnUpdateNamingNoServerGivesUpAServerItsOwnerTookBackDuringItsWriteAndLeavesItAlone(t *testing.T) {
	t.Parallel()
	for name, step := range map[string]func(e *robotclustertest.Env){
		"during its write": func(e *robotclustertest.Env) { e.UntilHelper(robotcluster.WorkerRunning) },
		"after an Update that starts a failed install over with its clean-up still to do": func(e *robotclustertest.Env) { e.UntilCleanUpLeft(robotcluster.KeyWorkerEmpty) },
	} {
		e := addingServer(t)
		step(e)
		e.TakeBack(dedicatedServer)
		before := e.InRobot(dedicatedServer).Closed()
		e.Params[robotcluster.ParamRobotServer] = ""

		require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server, %s", name)
		e.Progress()
		e.SettlePresent()

		assert.Equal(t, before, e.InRobot(dedicatedServer), "the server its owner took back %s", name)
		assert.Empty(t, workerLabels(e)[numberLabel], "the server the network records")
		assert.Empty(t, e.VSwitches(), "the cluster's vSwitches")
	}
}

func TestDedicatedWorker_AnUpdateOfThePoolAndItsRetriesLeaveAServerItsOwnerTookBackDuringItsInstallAlone(t *testing.T) {
	t.Parallel()
	for name, step := range robotclustertest.InstallPoints(dedicatedServer) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			step(e)
			e.TakeBack(dedicatedServer)
			before := e.InRobot(dedicatedServer).Closed()
			e.Params["cloudPoolMax"] = "5"

			for range 4 {
				if err := sendUpdate(e, "job_other"); err != nil {
					assertRefused(t, err, "dedicated-server-taken-back")
				}
			}
			_, err := e.Settle()

			assertRefused(t, err, "dedicated-server-taken-back")
			assert.Equal(t, before, e.InRobot(dedicatedServer), "the server its owner took back")
		})
	}
}

func TestDedicatedWorker_AServerItsOwnerTookBackWhileItsWritesAnswerIsTakenGetsNoResetAndItsOwnerIsTold(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	e.UntilHelper(robotcluster.WorkerRunning)
	e.Progress()
	resets, taken := e.InRobot(dedicatedServer).Resets, false
	taking := e.InstanceThrough(transportFunc(func(r *http.Request) (*http.Response, error) {
		if !taken && r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/key/") {
			taken = true
			e.TakeBack(dedicatedServer)
		}
		return http.DefaultTransport.RoundTrip(r)
	}))

	_, _, err := taking.EnsureResourcesOwning(context.Background(), e.Desired())

	require.True(t, taken, "precondition: the server taken back during the call")
	assert.ErrorContains(t, err, "reset it in Robot", "what the call asks of the server's owner")
	_, err = e.Settle()
	assertRefused(t, err, "dedicated-server-taken-back")
	assert.Equal(t, resets, e.InRobot(dedicatedServer).Resets, "the resets sent to the server")
}

func TestDedicatedWorker_AServerTakenBackWhileRobotAppliesItsFirewallGetsNoResetAndTheNextCallEndsTheStep(t *testing.T) {
	t.Parallel()
	for op, send := range map[string]func(e *robotclustertest.Env) error{
		"subscribe":   (*robotclustertest.Env).Ensure,
		"unsubscribe": func(e *robotclustertest.Env) error { _, err := e.Cluster.Delete(t.Context(), e.Desired()); return err },
	} {
		e := addingServer(t)
		e.UntilWrite()
		e.TakeBack(dedicatedServer)
		require.NoError(t, e.Robot.Client().SetFirewall(t.Context(), dedicatedServer, e.Robot.Firewall(dedicatedServer)), "a change Robot still applies")
		before := e.InRobot(dedicatedServer)

		assert.True(t, robotclustertest.Waiting(send(e)), "whether the %s waits for Robot", op)
		assert.Equal(t, before, e.InRobot(dedicatedServer), "the server while Robot applies the change")
		_ = send(e)

		assert.Equal(t, before.Closed(), e.InRobot(dedicatedServer), "the server after the next %s", op)
		assert.Contains(t, strings.Join(e.EventsSoFar(), "\n"), "reset it in Robot", "what the %s asks of the server's owner", op)
		e.AssertStepEnded()
		if op == "subscribe" {
			_, err := e.Settle()
			assertRefused(t, err, "dedicated-server-taken-back")
		}
		require.NoError(t, e.Delete(), "the unsubscribe after the %s", op)
		assert.Zero(t, e.Count(dedicatedServer), "the resources left")
	}
}

func TestDedicatedWorker_AHelperOfATakenBackServerWhoseDeleteFailsIsDeletedByALaterCall(t *testing.T) {
	t.Parallel()
	for _, status := range []string{robotcluster.WorkerReading, robotcluster.WorkerFailed} {
		e := addingServer(t)
		e.UntilHelper(robotcluster.WorkerReading)
		helper := fmt.Sprint(e.Helpers()[0].ID)
		e.RecordWorker(map[string]string{robotcluster.KeyWorkerInstall: status})
		e.TakeBack(dedicatedServer)
		e.Cloud.FailDeleteOf = map[controlplane.Role]error{robotcluster.RoleHelper: errors.New("Hetzner refused the delete")}

		err := sendUpdate(e, "job_again")
		if status == robotcluster.WorkerFailed {
			require.NoError(t, err, "the Update's first call, which records that it starts the install over")
			require.True(t, e.Post("validate").Redrive, "whether the platform is asked to send the next call by itself")
			err = e.Ensure()
		}
		require.ErrorContains(t, err, "Hetzner refused the delete", "the clean-up of a %s install", status)

		assert.Equal(t, helper, workerLabels(e)[robotcluster.KeyWorkerHelper], "the helper the network records of a %s install", status)
		e.Cloud.FailDeleteOf = nil
		e.Progress()
		_, _ = e.Settle()
		e.AssertStepEnded()
		assert.Equal(t, status == robotcluster.WorkerFailed, workerLabels(e)[robotcluster.KeyWorkerInstall] == robotcluster.WorkerWritten, "whether that one Update installed the server again after a %s install", status)
	}
}

func TestDedicatedWorker_AnUpdateNamingAServerWhoseReleaseStoppedBeforeItsVSwitchWasCancelledInstallsIt(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	e.UntilWriteIsNext()
	e.Params[robotcluster.ParamRobotServer] = ""
	require.NoError(t, sendUpdate(e, "job_release"), "the Update that names no server")
	e.UntilReleasedButItsVSwitch(dedicatedServer)
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(dedicatedServer)

	require.NoError(t, sendUpdate(e, "job_again"), "the Update that names the server again")
	e.Progress()
	e.SettlePresent()

	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
}

func TestDedicatedWorker_AnUpdateThatWaitedOnAWriteInstallsNothingWhenItIsSentAgainAfterTheServerWasTakenBack(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	e.UntilWrite()
	require.NoError(t, sendUpdate(e, "job_other"), "the Update whose call waits on the write")
	e.TakeBack(dedicatedServer)
	_, err := e.Settle()
	assertRefused(t, err, "dedicated-server-taken-back")
	writes := len(e.Robot.Writes())

	for range 3 {
		assertRefused(t, sendUpdate(e, "job_other"), "dedicated-server-taken-back")
		e.Progress()
	}

	assert.Empty(t, e.WritesTo(dedicatedServer, writes), "the writes to the server its owner took back")
}

func TestDedicatedWorker_AWriteThatEndsWhileRobotIsLimitedIsRecordedWrittenAndResetOnceUnlessItsOwnerTookItBack(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ endsAtTheRead, takenBack, alreadyReset bool }{
		"limited to the call's end": {}, "limited to the call's end, then taken back": {takenBack: true},
		"limited for its first read": {endsAtTheRead: true}, "limited for its first read, then taken back": {endsAtTheRead: true, takenBack: true},
		"limited for its first read once an earlier call reset the server, then taken back": {true, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := addingServer(t)
			e.UntilWrite()
			e.Progress()
			recorded := []string{robotcluster.WorkerWritten, "true", "true"}
			if tc.alreadyReset {
				e.RecordOnlyTheCleanUp()
				recorded = []string{robotcluster.WorkerLost, "true", "false"}
			}
			before := e.InRobot(dedicatedServer)

			err := e.EnsureWhileRobotIsLimited(dedicatedServer, tc.endsAtTheRead)

			assert.ErrorContains(t, err, "request limit", "the call's answer")
			assert.NotContains(t, fmt.Sprint(err), "taken back", "the call's answer about a server it could not read")
			assert.Equal(t, before, e.InRobot(dedicatedServer), "the server while its owner is unknown")
			labels := workerLabels(e)
			assert.Equal(t, recorded, []string{labels[robotcluster.KeyWorkerInstall], labels[robotcluster.KeyWorkerPrepared],
				labels[robotcluster.KeyWorkerBooted]}, "the install, the clean-up and the reset recorded")
			if tc.takenBack {
				e.TakeBack(dedicatedServer)
				_, err := e.Settle()
				assertRefused(t, err, "dedicated-server-taken-back")
				assert.Equal(t, before.Resets, e.InRobot(dedicatedServer).Resets, "the resets sent to the server")
				return
			}
			e.SettlePresent()
			assert.Equal(t, before.Resets+1, e.InRobot(dedicatedServer).Resets, "the resets sent to the server")
			assert.Equal(t, 1, e.Installed(), "the installs")
		})
	}
}

func TestDedicatedWorker_AFailedInstallIsNotStartedOverByItsOwnUpdatesRetryNorByASubscribeNorByAKeyWithNoJob(t *testing.T) {
	t.Parallel()
	e := addingServer(t)
	failRead(t, e)

	retried, subscribed, keyless := sendUpdate(e, "job_add"), e.Ensure(), sendUpdate(e, "")

	assertRefused(t, retried, "worker-install-failed")
	assertRefused(t, subscribed, "worker-install-failed")
	assertRefused(t, keyless, "worker-install-failed")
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
	e.SettlePresent()
	e.Params[robotcluster.ParamRobotServer] = fmt.Sprint(otherServer)
	require.NoError(t, sendUpdate(e, "job_other_again"), "the Update that names the other server")
	e.Progress()
	e.SettlePresent()

	assert.Empty(t, e.Robot.State(dedicatedServer).Name, "the released server's Robot name")
	assert.Equal(t, robotcluster.RobotName(cloudOnlySub), e.Robot.State(otherServer).Name, "the other server's Robot name")
	assert.Equal(t, robotcluster.WorkerWritten, workerLabels(e)[robotcluster.KeyWorkerInstall], "the record of the install")
}

// cloudServerActions are the actions, such as a power off, sent to each of the cluster's nodes, gateways and Cloud workers.
func cloudServerActions(e *robotclustertest.Env) map[int64][]string {
	actions := map[int64][]string{}
	for _, r := range []controlplane.Role{controlplane.RoleNode, controlplane.RoleGateway, controlplane.RoleCloudWorker} {
		for _, s := range e.ByRole(r) {
			actions[s.ID] = e.Cloud.ActionsSent(s.ID)
		}
	}
	return actions
}
