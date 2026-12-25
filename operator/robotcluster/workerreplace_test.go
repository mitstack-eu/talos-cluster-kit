package robotcluster_test

// An upgrade that names a Cloud worker replaces it through its drain, its Node object's removal and its server's
// deletion, and refuses one a guard or a disruption budget holds.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/redundancy"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	drainJob   = "mitstack-drain-fsn1-1"
	drainPath  = "cluster/" + drainJob + ".yaml"
	removePath = "cluster/mitstack-remove-node-fsn1-1.yaml"
)

// wholeReplacement is what a finished replacement of fsn1-1 commits, in order, as workerJobCommits reads it.
var wholeReplacement = []string{"write " + drainPath, "delete " + drainPath, "write " + removePath, "delete " + removePath}

func trackMembers(e *robotclustertest.Env) { e.TrackMembers = true }

func withCloudWorkers(t *testing.T, types, locations string, size int) *robotclustertest.Env {
	t.Helper()
	e := subscribedOnHel1(t, trackMembers)
	withCloudPool(types, locations, size)(e)
	e.SettledUpgrade()
	require.Len(t, cloudWorkers(e), size, "the Cloud pool's workers")
	return e
}

func replacingFsn1(t *testing.T, types, locations string, size int) (*robotclustertest.Env, controlplane.Server) {
	e := withCloudWorkers(t, types, locations, size)
	e.Replace = []string{robotcluster.MemberName("fsn1-1")}
	return e, cloudWorker(e, "fsn1-1")
}

func cloudWorker(e *robotclustertest.Env, key string) controlplane.Server {
	e.T.Helper()
	workers := slices.DeleteFunc(cloudWorkers(e), func(srv controlplane.Server) bool { return srv.Labels[pools.KeyMember] != key })
	require.Len(e.T, workers, 1, "the Cloud workers of key %s", key)
	return workers[0]
}

// workerJobCommits is each write and take-out of a Cloud worker's replacement file, in commit order.
func workerJobCommits(e *robotclustertest.Env) []string { return commitsOf(e, pools.IsRemovalPath) }

func recordsWorkerReplacement(e *robotclustertest.Env) bool {
	return slices.ContainsFunc(slices.Collect(maps.Keys(e.Network().Labels)), func(label string) bool {
		return strings.HasPrefix(label, pools.KeyWorkerReplace)
	})
}

// endedBehind drives op as Driven does and names, by the network label of each replacement opening with prefix, the
// nodes on an earlier machine configuration as that replacement ended.
func endedBehind(e *robotclustertest.Env, op, prefix string) (first, last robotclustertest.Answer, behind map[string][]string) {
	under, behind := map[string]bool{}, map[string][]string{}
	ended := func() bool {
		labels := e.Network().Labels
		for label := range under {
			if _, held := labels[label]; !held {
				delete(under, label)
				behind[label] = slices.Sorted(maps.Keys(e.Earlier))
			}
		}
		for label := range labels {
			if strings.HasPrefix(label, prefix) {
				under[label] = true
			}
		}
		return false
	}
	first, last = e.DrivenUntil(op, ended)
	ended()
	return first, last, behind
}

func TestUpgrade_ReplacesTheCloudWorkerItsRequestNamesThroughItsDrainItsNodeObjectsRemovalAndItsServersDeletionFromTheWorkerImageInItsLocation(t *testing.T) {
	t.Parallel()
	e, old := replacingFsn1(t, "cpx32,cx43", "fsn1,nbg1", 2)
	nbg1, network, image := cloudWorker(e, "nbg1-1"), e.Network(), e.WorkerImage()
	nodes := controlplane.IDs(e.ByRole(controlplane.RoleNode), controlplane.ServerID)
	creates, robotWrites, installs := len(e.Cloud.ServerSpecs), len(e.Robot.Writes()), e.Installed()

	planned := e.PostWith("validate", map[string]any{"replace": []string{robotcluster.MemberName("fsn1-1"), robotcluster.MemberName("hel1-9")}})
	e.SettledUpgrade()

	require.NoError(t, planned.Err(), "the validate the platform sends ahead of the upgrade")
	assert.Equal(t, []string{robotcluster.MemberName("fsn1-1")}, planned.Replaces, "the resources an upgrade naming the Cloud workers fsn1-1 and hel1-9 would replace")
	successor := cloudWorker(e, "fsn1-1")
	assert.NotEqual(t, old.ID, successor.ID, "the Cloud worker fsn1-1 after its replacement")
	assert.Equal(t, old.Name, successor.Name, "the successor's name")
	assert.Equal(t, "fsn1", successor.Location, "the successor's location")
	assert.Equal(t, image, successor.ImageID, "the image the successor booted from, the worker image the install kept")
	assert.Equal(t, "cpx32", successor.ServerType, "the successor's type, the first of the pool's list fsn1 can order")
	assert.Equal(t, hel1Sub, successor.Labels[controlplane.KeySubscription], "the subscription the successor's labels name")
	assert.Equal(t, network.ID, e.Network().ID, "the subscription's network after the replacement")
	assert.NotEmpty(t, successor.PrivateIPs[network.ID], "the successor's address on network %d", network.ID)
	assert.True(t, clusterrepo.CarriesMark(e.GitHub.Topics(e.Repo()), robotclustertest.Block, hel1Sub), "the repository's mark of subscription %s: %v", hel1Sub, e.GitHub.Topics(e.Repo()))
	assert.Equal(t, nbg1.ID, cloudWorker(e, "nbg1-1").ID, "the Cloud worker the request does not name")
	assert.Equal(t, nodes, controlplane.IDs(e.ByRole(controlplane.RoleNode), controlplane.ServerID), "the control-plane nodes")
	assert.Equal(t, wholeReplacement, workerJobCommits(e), "the replacement's commits to the cluster repository")
	for _, c := range e.GitHub.Commits(e.Repo()) {
		if slices.ContainsFunc(slices.Concat(c.Written, c.TakenOut), pools.IsRemovalPath) {
			assert.Contains(t, c.Message, "Cloud worker", "the message of the commit of %v", slices.Concat(c.Written, c.TakenOut))
		}
	}
	assert.Len(t, e.EventsWith("powered off Cloud worker"), 1, "the events of the power-off after the drain: %v", e.EventsSoFar())
	assert.False(t, e.RemovedWhileRunning(), "a Node object was removed while its server ran")
	assert.Len(t, e.EventsWith("took "+removePath+" out of the cluster repository and created the successor of Cloud worker fsn1-1 in fsn1 as cpx32"), 1,
		"the event that names the successor's type: %v", e.EventsSoFar())
	assert.False(t, recordsWorkerReplacement(e), "the network still records the replacement: %v", e.Network().Labels)
	assert.Equal(t, creates+1, len(e.Cloud.ServerSpecs), "servers created up to the upgrade's end")
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes the upgrade made")
	assert.Equal(t, installs, e.Installed(), "worker installs the upgrade started")
}

func TestUpgrade_AReplacedCloudWorkersSuccessorBootedOnAnEarlierMachineConfigurationRunsTheReleasesBeforeItsReplacementEnds(t *testing.T) {
	t.Parallel()
	e, old := replacingFsn1(t, "cpx32,cx43", "fsn1,nbg1", 2)
	e.Boots = earlierRelease

	upgrade, settled, behind := endedBehind(e, "upgrade", pools.KeyWorkerReplace)

	require.NoError(t, upgrade.Err(), "the upgrade")
	require.False(t, settled.Pending, "the upgrade did not settle within the settle budget: %s", settled.Detail)
	assert.NotEqual(t, old.ID, cloudWorker(e, "fsn1-1").ID, "the Cloud worker fsn1-1 after its replacement")
	assert.Equal(t, map[string][]string{pools.KeyWorkerReplace + "fsn1-1": nil}, behind, "the nodes on an earlier machine configuration as the replacement ended")
	assert.Empty(t, e.Earlier, "the nodes on an earlier machine configuration once the upgrade settled")
}

func TestSubscribe_AfterARestartOnceItsWorkerIsDrainedAndOffResumesTheReplacementAtItsNodeObjectsRemovalAndStartsNoInstallMeanwhile(t *testing.T) {
	t.Parallel()
	e, old := replacingFsn1(t, "cpx32", "fsn1,nbg1", 2)
	creates, installs, robotWrites := len(e.Cloud.ServerSpecs), e.Installed(), len(e.Robot.Writes())
	drainedAndOff := func() bool {
		_, held := e.GitHub.RepoFiles(e.Repo())[drainPath]
		return cloudWorker(e, "fsn1-1").Status == controlplane.ServerOff && !held
	}
	upgrade, stopped := e.DrivenUntil("upgrade", drainedAndOff)
	require.NoError(t, upgrade.Err(), "the upgrade")
	require.True(t, drainedAndOff(), "the drive ended before the worker was drained and off: %s", stopped.Detail)

	e.Restart()
	midway := e.Observe()
	e.Settled("subscribe")

	assert.Equal(t, contract.Unknown, midway.State, "the cluster while its Cloud worker fsn1-1 is off")
	assert.Contains(t, midway.StatusDetail, "the Cloud worker fsn1-1 is under the replacement the upgrade asked for at ", "the replacement the observe names after the restart")
	assert.Contains(t, midway.StatusDetail, "whose next step is to write "+removePath+" to the cluster repository", "the stage the observe names after the restart")
	assert.NotEqual(t, old.ID, cloudWorker(e, "fsn1-1").ID, "the Cloud worker fsn1-1 after the replacement")
	assert.Len(t, e.EventsWith("began replacing Cloud worker"), 1, "the events of a beginning: %v", e.EventsSoFar())
	assert.Len(t, e.EventsWith("powered off Cloud worker"), 1, "the events of a power-off: %v", e.EventsSoFar())
	assert.Equal(t, wholeReplacement, workerJobCommits(e), "the replacement's commits, none made twice")
	assert.Equal(t, creates+1, len(e.Cloud.ServerSpecs), "servers created up to the replacement's end, its successor alone")
	assert.Equal(t, installs, e.Installed()+len(e.Helpers()), "worker installs run or begun on a helper while the replacement ran")
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes made while the replacement ran")
}

// lateSuccessor runs meanwhile once, just before Hetzner takes the order of a Cloud worker.
type lateSuccessor struct {
	controlplane.API
	meanwhile func()
}

func (l lateSuccessor) CreateServers(ctx context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	if specs[0].Labels[controlplane.KeyRole] == string(pools.RoleCloudWorker) {
		l.meanwhile()
	}
	return l.API.CreateServers(ctx, specs...)
}

func TestSubscribe_ASuccessorWhoseOrderReachesHetznerAfterANewInstanceWroteItsNodeRemovalAgainKeepsItsNodeObjectAndEndsTheReplacement(t *testing.T) {
	t.Parallel()
	e, old := replacingFsn1(t, "cpx32", "fsn1,nbg1", 2)
	creates, nbg1, cloudAPI := len(e.Cloud.ServerSpecs), cloudWorker(e, "nbg1-1"), e.Config.CloudAPI
	written := func() bool { _, held := e.GitHub.RepoFiles(e.Repo())[removePath]; return held }
	var writtenAgain bool
	e.Config.CloudAPI = func(token string) controlplane.API {
		return lateSuccessor{API: cloudAPI(token), meanwhile: func() {
			e.Config.CloudAPI = cloudAPI
			e.Restart()
			_, last := e.DrivenUntil("subscribe", written)
			writtenAgain = written()
			assert.True(t, writtenAgain, "precondition: the new instance wrote the removal again: %s", last.Detail)
		}}
	}
	e.Restart()

	e.SettledUpgrade()

	require.True(t, writtenAgain, "precondition: the successor's order came after the new instance's removal")
	successor := cloudWorker(e, "fsn1-1")
	assert.NotEqual(t, old.ID, successor.ID, "the Cloud worker fsn1-1 after its replacement")
	assert.Equal(t, creates+1, len(e.Cloud.ServerSpecs), "servers created up to the replacement's end, its successor alone")
	assert.Equal(t, nbg1.ID, cloudWorker(e, "nbg1-1").ID, "the Cloud worker the request does not name")
	assert.False(t, e.RemovedWhileRunning(), "the second removal took the running successor's Node object")
	assert.Equal(t, append(slices.Clone(wholeReplacement), "write "+removePath, "delete "+removePath), workerJobCommits(e), "the commits of both instances")
	assert.False(t, recordsWorkerReplacement(e), "the network still records the replacement: %v", e.Network().Labels)
	assert.Len(t, e.EventsWith("began replacing Cloud worker"), 1, "the events of a beginning: %v", e.EventsSoFar())
}

func TestUpgrade_RefusesToReplaceTheOnlyReadyWorkerThroughBlockKitsGuardNamingItAndKeepsItRunning(t *testing.T) {
	t.Parallel()
	e, old := replacingFsn1(t, "cpx32", "fsn1", 1)
	robotWorker := e.Plane().Name("worker")
	e.NotReady = []string{robotWorker}

	upgrade, refused := e.Driven("upgrade")

	require.NoError(t, upgrade.Err(), "the upgrade's own call")
	require.Error(t, refused.Err(), "the drive's last answer: %s", refused.Detail)
	assert.Contains(t, refused.Detail, "refused:"+redundancy.ClassBelowMinimum+":", "the refusal's class")
	assert.Contains(t, refused.Detail, fmt.Sprintf("removing %q", old.Name), "the refusal names the worker it keeps")
	assert.Contains(t, refused.Detail, `"`+robotWorker+`" read not serving`, "the refusal names the other worker's reading")
	worker := cloudWorker(e, "fsn1-1")
	assert.Equal(t, old.ID, worker.ID, "the Cloud worker fsn1-1 after the refusal")
	assert.Equal(t, controlplane.ServerRunning, worker.Status, "the status of the Cloud worker fsn1-1 after the refusal")
	assert.Empty(t, workerJobCommits(e), "drains or removals committed to the cluster repository")
	assert.False(t, recordsWorkerReplacement(e), "the network still records the refused replacement: %v", e.Network().Labels)
}

func TestUpgrade_ADrainADisruptionBudgetHoldsWaitsNamingTheBudgetWithTheServerKeptAndIsRefusedOnceItsSixthAttemptFails(t *testing.T) {
	t.Parallel()
	e, old := replacingFsn1(t, "cpx32", "fsn1,nbg1", 2)
	e.HeldDrains = []string{"fsn1-1"}
	attemptFailed := func() bool { return e.DrainFailures(drainJob) > 0 }

	upgrade, _ := e.DrivenUntil("upgrade", attemptFailed)
	drain, written := e.GitHub.RepoFiles(e.Repo())[drainPath]
	waiting := e.Observe()
	_, refused := e.Driven("validate")

	require.NoError(t, upgrade.Err(), "the upgrade")
	require.True(t, attemptFailed(), "no attempt of the drain failed")
	require.True(t, written, "the cluster repository holds no %s while its drain waits", drainPath)
	attempts, timeout := robotclustertest.DrainLimits(t, []byte(drain))
	assert.Equal(t, 6, attempts, "the attempts of the drain Job the cluster wrote")
	assert.Equal(t, 10*time.Minute, timeout, "how long each attempt of that drain waits on the budget")
	assert.Equal(t, contract.Unknown, waiting.State, "the cluster while its drain waits")
	assert.Contains(t, waiting.StatusDetail, robotclustertest.DrainHeldLine, "the observe names the budget that holds the drain")
	assert.Contains(t, waiting.StatusDetail, "its server is kept", "the observe says the worker's server is kept")
	assert.Contains(t, refused.Detail, "refused:worker-drain-failed:", "the refusal's class: %s", refused.Detail)
	assert.Contains(t, refused.Detail, robotclustertest.DrainHeldLine, "the refusal names the budget")
	assert.Equal(t, attempts, e.DrainFailures(drainJob), "the drain's failed attempts when the upgrade refused it")
	worker := cloudWorker(e, "fsn1-1")
	assert.Equal(t, old.ID, worker.ID, "the Cloud worker fsn1-1 after the refusal")
	assert.Equal(t, controlplane.ServerRunning, worker.Status, "the status of the Cloud worker fsn1-1 after the refusal")
	assert.Empty(t, e.EventsWith("powered off Cloud worker"), "the events of a power-off")
	assert.Equal(t, []string{"write " + drainPath, "delete " + drainPath}, workerJobCommits(e), "the drain's commits to the cluster repository")
	assert.False(t, recordsWorkerReplacement(e), "the network still records the refused replacement: %v", e.Network().Labels)
}

func TestUpgrade_WhoseFailedDrainsFileCannotBeTakenOutAnswersThatFailureUnrefusedAndWithdrawsOnTheNextCall(t *testing.T) {
	t.Parallel()
	e, _ := replacingFsn1(t, "cpx32", "fsn1,nbg1", 2)
	e.HeldDrains = []string{"fsn1-1"}
	e.DrivenUntil("upgrade", func() bool { return e.DrainFailures(drainJob) > 0 })
	e.GitHub.RefuseRefUpdates = 1

	_, failed := e.Driven("validate")
	_, held := e.GitHub.RepoFiles(e.Repo())[drainPath]
	recorded := recordsWorkerReplacement(e)
	_, refused := e.Driven("validate")

	require.Error(t, failed.Err(), "the answer whose take-out failed")
	assert.NotContains(t, failed.Detail, "refused:", "the answer whose take-out failed")
	assert.Contains(t, failed.Detail, "taking "+drainPath+" out of the cluster repository", "the failure that answer carries")
	assert.True(t, held && recorded, "the drain file %v and the network's record %v after the failed take-out", held, recorded)
	assert.Contains(t, refused.Detail, "refused:worker-drain-failed:", "the answer once the take-out succeeds: %s", refused.Detail)
	assert.Equal(t, []string{"write " + drainPath, "delete " + drainPath}, workerJobCommits(e), "the drain's commits to the cluster repository")
	assert.False(t, recordsWorkerReplacement(e), "the network still records the withdrawn replacement: %v", e.Network().Labels)
}

func TestObserve_NamesTheCloudPoolsBrokenInputsWhileAWorkerReplacementIsUnderWay(t *testing.T) {
	t.Parallel()
	e, _ := replacingFsn1(t, "cpx32", "fsn1,nbg1", 2)
	e.DrivenUntil("upgrade", func() bool { return recordsWorkerReplacement(e) })
	e.Params["cloudPoolMax"] = "1"

	observed := e.Observe()

	require.True(t, recordsWorkerReplacement(e), "the network's record of the replacement")
	assert.Equal(t, contract.Unknown, observed.State, "the cluster: %s", observed.StatusDetail)
	assert.Contains(t, observed.StatusDetail, "the Cloud pool's inputs break a rule", "what the observe names of the replacement it cannot judge")
}

func TestUpgrade_ThatNamesNoReplacementDrainsAndReplacesNoCloudWorkerThoughThePoolsListNowPutsAnotherTypeFirst(t *testing.T) {
	t.Parallel()
	e := withCloudWorkers(t, "cpx32,cx43", "fsn1,nbg1", 2)
	workers := controlplane.IDs(cloudWorkers(e), controlplane.ServerID)
	e.Params["cloudPoolServerTypes"] = "cx43,cpx32"

	dryRun := e.Post("validate")
	e.SettledUpgrade()

	require.NoError(t, dryRun.Err(), "the dry run's validate")
	assert.Empty(t, dryRun.Replaces, "the resources an upgrade naming none would replace")
	assert.Equal(t, workers, controlplane.IDs(cloudWorkers(e), controlplane.ServerID), "the Cloud workers after an upgrade naming none")
	assert.Empty(t, workerJobCommits(e), "drains or removals committed to the cluster repository")
	assert.Empty(t, e.EventsWith("powered off Cloud worker"), "the events of a power-off")
	assert.False(t, recordsWorkerReplacement(e), "the network records a worker replacement: %v", e.Network().Labels)
}
