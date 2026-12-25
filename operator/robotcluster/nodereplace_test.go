package robotcluster_test

// An upgrade that names a control-plane node replaces it through its etcd member's removal from the kept snapshot, one
// at a time, and refuses one while another member reads unhealthy.

import (
	"bytes"
	"fmt"
	"log"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/redundancy"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// builtWithFsn1OnCpx22 is a running cluster on the list cx23,cpx22 whose fsn1 can order no cx23, so its fsn1 node alone
// runs on cpx22, and whose upgrade then names the list cx23,cpx32 and the node in fsn1 to replace.
func builtWithFsn1OnCpx22(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := subscribedOnHel1(t, withParam("serverType", "cx23,cpx22"), trackMembers,
		func(e *robotclustertest.Env) { e.Cloud.SoldOutIn = map[string][]string{"fsn1": {"cx23"}} })
	require.Equal(t, "cpx22", nodeIn(e, "fsn1").ServerType, "the fsn1 node's type before the upgrade")
	e.Params["serverType"] = "cx23,cpx32"
	e.Replace = []string{robotcluster.Located(robotcluster.ResourceNode, "fsn1")}
	return e
}

func nodeIn(e *robotclustertest.Env, loc string) controlplane.Server {
	e.T.Helper()
	nodes := controlplane.ServersIn(e.ByRole(controlplane.RoleNode), loc)
	require.Len(e.T, nodes, 1, "nodes in %s", loc)
	return nodes[0]
}

// removalCommits is each write and take-out of an etcd member's removal, in commit order.
func removalCommits(e *robotclustertest.Env) []string { return e.CommitsOf(etcd.IsRemovalPath) }

func TestUpgrade_ReplacesTheNodeItsRequestNamesFromTheKeptSnapshotAndKeepsTheNetworkTheRepositoryAndTheOtherNodes(t *testing.T) {
	t.Parallel()
	e := builtWithFsn1OnCpx22(t)
	old, network, nbg1, hel1 := nodeIn(e, "fsn1"), e.Network(), nodeIn(e, "nbg1"), nodeIn(e, "hel1")
	creates, robotWrites, installs := len(e.Cloud.ServerSpecs), len(e.Robot.Writes()), e.Installed()

	e.SettledUpgrade()

	successor := nodeIn(e, "fsn1")
	assert.NotEqual(t, old.ID, successor.ID, "the node in fsn1 after its replacement")
	assert.Equal(t, old.Name, successor.Name, "the successor's name")
	assert.Equal(t, nbg1.ImageID, successor.ImageID, "the image the successor booted from, the snapshot the other nodes run")
	assert.Equal(t, "cpx32", successor.ServerType, "the successor's type, the first of the list fsn1 can order while it sells no cx23")
	assert.Len(t, e.EventsWith("created the node in fsn1 as cpx32, since Hetzner can order no cx23 there now"), 1, "the event that names the type taken: %v", e.EventsSoFar())
	assert.Equal(t, network.ID, e.Network().ID, "the subscription's network after the replacement")
	assert.NotEmpty(t, successor.PrivateIPs[network.ID], "the successor's address on network %d", network.ID)
	assert.Equal(t, []int64{nbg1.ID, hel1.ID}, []int64{nodeIn(e, "nbg1").ID, nodeIn(e, "hel1").ID}, "the nodes the request does not name")
	assert.True(t, clusterrepo.CarriesMark(e.GitHub.Topics(e.Repo()), robotclustertest.Block, hel1Sub), "the repository's mark of subscription %s: %v", hel1Sub, e.GitHub.Topics(e.Repo()))
	commits := removalCommits(e)
	require.Len(t, commits, 2, "the removal's commits to the cluster repository: %v", commits)
	assert.Contains(t, commits[0], "write ", "the first removal commit")
	assert.Contains(t, commits[0], old.Name, "the node the removal names")
	assert.Equal(t, "delete "+strings.TrimPrefix(commits[0], "write "), commits[1], "the commit that takes the removal out")
	assert.Equal(t, []int64{old.ID}, e.RemovedStanding(), "the servers that stood while a Job removed their etcd member and Node object")
	assert.Equal(t, 2, e.FewestServing(), "the fewest etcd members any report read healthy")
	assert.Equal(t, creates+1, len(e.Cloud.ServerSpecs), "servers created up to the upgrade's end")
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes the upgrade made")
	assert.Equal(t, installs, e.Installed(), "worker installs the upgrade started")
}

// replacesEveryNode has the next upgrade name each control-plane node, and answers the server each location runs.
func replacesEveryNode(e *robotclustertest.Env) map[string]int64 {
	old := map[string]int64{}
	for _, loc := range controlplane.Locations {
		old[loc] = nodeIn(e, loc).ID
		e.Replace = append(e.Replace, robotcluster.Located(robotcluster.ResourceNode, loc))
	}
	return old
}

func TestUpgrade_ReplacesEveryControlPlaneNodeOneAtATimeWhenItsRequestNamesEach(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, withParam("serverType", "cx23"), trackMembers)
	old := replacesEveryNode(e)
	e.Params["serverType"] = "cpx32"

	e.SettledUpgrade()

	for _, loc := range controlplane.Locations {
		node := nodeIn(e, loc)
		assert.NotEqual(t, old[loc], node.ID, "the node in %s after the upgrade", loc)
		assert.Equal(t, "cpx32", node.ServerType, "the type of the node in %s after the upgrade", loc)
	}
	commits := removalCommits(e)
	require.Len(t, commits, 2*len(controlplane.Locations), "the removals' commits: %v", commits)
	for i := 0; i < len(commits); i += 2 {
		assert.Equal(t, "delete "+strings.TrimPrefix(commits[i], "write "), commits[i+1], "the commit after removal %d was written", i/2)
	}
	assert.Equal(t, 2, e.FewestServing(), "the fewest etcd members any report read healthy")
}

func TestUpgrade_EachReplacedControlPlaneNodesSuccessorBootedOnAnEarlierMachineConfigurationRunsTheReleasesBeforeItsReplacementEnds(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, withParam("serverType", "cx23"), trackMembers)
	replacesEveryNode(e)
	e.Params["serverType"], e.Boots = "cpx32", earlierRelease

	upgrade, settled, behind := endedBehind(e, "upgrade", controlplane.KeyNodeReplace)

	require.NoError(t, upgrade.Err(), "the upgrade")
	require.False(t, settled.Pending, "the upgrade did not settle within the settle budget: %s", settled.Detail)
	require.Len(t, behind, len(controlplane.Locations), "the replacements that ended")
	for label, nodes := range behind {
		assert.Empty(t, nodes, "the nodes on an earlier machine configuration as the replacement %s ended", label)
	}
	assert.Empty(t, e.Earlier, "the nodes on an earlier machine configuration once the upgrade settled")
}

func TestUpgrade_AConfirmedReplacementOfAHostingClustersNodeTakesNoHetznerSnapshotChangesNoRepositoryFileAndKeepsEveryMemberServing(t *testing.T) {
	t.Parallel()
	for name, restart := range map[string]bool{
		"through the upgrade of the engine's reinstall stage and the validate of its observe stage": false,
		"with a restart of the cluster between the settled reinstall and the observe stage":         true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := subscribedOnHel1(t, hostsPlatform(t), trackMembers)
			old, files, snapshots, creates := nodeIn(e, "fsn1"), e.GitHub.RepoFiles(e.Repo()), slices.Sorted(maps.Keys(e.Cloud.Snapshots)), len(e.Cloud.ServerSpecs)
			require.Contains(t, files, robotcluster.SealedSecretsCertFile, "the cluster repository before the replacement")
			require.Contains(t, files, robotcluster.SealedSecretsKeyFile, "the cluster repository before the replacement")
			e.Replace = []string{robotcluster.Located(robotcluster.ResourceNode, "fsn1")}

			e.SettledUpgrade()
			if restart {
				e.Restart()
			}
			e.ReportNodes()
			observed := e.Post("validate")

			require.NoError(t, observed.Err(), "the observe stage's validate")
			assert.False(t, observed.Pending || observed.Redrive, "the observe stage's validate: %s", observed.Detail)
			fsn1 := robotcluster.Located(robotcluster.ResourceNode, "fsn1")
			require.NotNil(t, observed.Observed(fsn1), "the observe stage's reading of the replaced node")
			assert.Equal(t, contract.Present, observed.Observed(fsn1).State, "the replaced node")
			successor := nodeIn(e, "fsn1")
			assert.NotEqual(t, old.ID, successor.ID, "the node in fsn1 after its replacement")
			assert.Equal(t, nodeIn(e, "nbg1").ImageID, successor.ImageID, "the image the successor booted from, the kept disk image the other nodes run")
			require.Len(t, e.Cloud.ServerSpecs, creates+1, "servers the replacement created")
			assert.Empty(t, e.Cloud.ServerSpecs[creates].UserData, "the successor's user data")
			assert.Equal(t, snapshots, slices.Sorted(maps.Keys(e.Cloud.Snapshots)), "the Hetzner snapshots after the replacement")
			after := e.GitHub.RepoFiles(e.Repo())
			delete(files, report.AskFile)
			delete(after, report.AskFile)
			assert.Equal(t, files, after, "the cluster repository but for the request for a node report, the Sealed Secrets certificate and key among its files")
			members := e.NewestMembers()
			assert.Len(t, members, 2*len(controlplane.Locations), "the etcd and OpenBao members the newest report reads")
			for _, m := range members {
				assert.True(t, m.Reading != nil && m.Reading.Serving, "member %s after the replacement", m.Name)
			}
		})
	}
}

func TestUpgrade_RefusesAReplacementWhileAnotherEtcdMemberReadsUnhealthyThroughBlockKitsGuardNamingThatMember(t *testing.T) {
	t.Parallel()
	e := builtWithFsn1OnCpx22(t)
	old, unhealthy := nodeIn(e, "fsn1"), nodeIn(e, "nbg1")
	e.EtcdDown = unhealthy.Name

	upgrade, refused := e.Driven("upgrade")

	require.NoError(t, upgrade.Err(), "the upgrade's own call")
	require.Error(t, refused.Err(), "the drive's last answer: %s", refused.Detail)
	assert.Contains(t, refused.Detail, "refused:"+redundancy.ClassBelowMinimum+":", "the refusal's class")
	assert.Contains(t, refused.Detail, `"`+unhealthy.Name+`" read not serving`, "the refusal names the unhealthy member")
	node := nodeIn(e, "fsn1")
	assert.Equal(t, old.ID, node.ID, "the node in fsn1 after the refusal")
	assert.Equal(t, controlplane.ServerRunning, node.Status, "the status of the node in fsn1 after the refusal")
	assert.Empty(t, removalCommits(e), "removals committed to the cluster repository")
	e.EtcdDown = ""
	e.ReportNodes()
	after := e.Post("validate")
	assert.False(t, after.Redrive, "the validate after the refusal asks for a subscribe, though the replacement is withdrawn: %s", after.Detail)
}

func TestSubscribe_AfterARestartOnceItsEtcdMemberIsRemovedResumesTheReplacementAtTheSuccessorAndStartsNoInstallMeanwhile(t *testing.T) {
	t.Parallel()
	e := builtWithFsn1OnCpx22(t)
	old := nodeIn(e, "fsn1")
	creates, installs, robotWrites := len(e.Cloud.ServerSpecs), e.Installed(), len(e.Robot.Writes())
	removed := func() bool { return len(controlplane.ServersIn(e.ByRole(controlplane.RoleNode), "fsn1")) == 0 }
	upgrade, stopped := e.DrivenUntil("upgrade", removed)
	require.NoError(t, upgrade.Err(), "the upgrade")
	require.True(t, removed(), "the drive ended before the node in fsn1 was deleted: %s", stopped.Detail)
	require.Len(t, removalCommits(e), 2, "the removal's commits before the restart: %v", removalCommits(e))

	e.Restart()
	midway := e.Observe()
	e.Settled("subscribe")

	assert.Equal(t, contract.Unknown, midway.State, "the cluster while fsn1 has no node")
	assert.Contains(t, midway.StatusDetail, "the node in fsn1 is deleted for the replacement the upgrade asked for", "the stage the observe names after the restart")
	assert.NotEqual(t, old.ID, nodeIn(e, "fsn1").ID, "the node in fsn1 after the replacement")
	assert.Len(t, e.EventsWith("began replacing node"), 1, "the events of a beginning: %v", e.EventsSoFar())
	assert.Len(t, e.EventsWith("powered off node"), 1, "the events of a power-off: %v", e.EventsSoFar())
	assert.Len(t, removalCommits(e), 2, "the removal's commits, none after the restart: %v", removalCommits(e))
	assert.Equal(t, creates+1, len(e.Cloud.ServerSpecs), "servers created up to the replacement's end, its successor alone")
	assert.Equal(t, installs, e.Installed()+len(e.Helpers()), "worker installs run or begun on a helper while the replacement ran")
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes made while the replacement ran")
}

// removalDue is a replacement of the node in fsn1 whose next step writes the removal of its etcd member.
func removalDue(t *testing.T) (*robotclustertest.Env, controlplane.Server) {
	t.Helper()
	e := builtWithFsn1OnCpx22(t)
	old := nodeIn(e, "fsn1")
	upgrade, _ := e.DrivenUntil("upgrade", func() bool { return nodeIn(e, "fsn1").Status == controlplane.ServerOff })
	require.NoError(t, upgrade.Err(), "the upgrade")
	due := func() bool {
		e.Now = e.Now.Add(6 * time.Minute)
		e.ReportNodes()
		return strings.Contains(e.Observe().StatusDetail, "its next step is to write the removal of "+old.Name)
	}
	for sent := 0; !due(); sent++ {
		require.Less(t, sent, 20, "the subscribes sent before the removal is due: %s", e.Observe().StatusDetail)
		require.NoError(t, e.Post("subscribe").Err(), "a subscribe while the replacement runs")
	}
	require.Empty(t, removalCommits(e), "precondition: the removals committed so far")
	return e, old
}

// requireSentAgain requires the answer the platform sends the call again for, never one that ends the replacement.
func requireSentAgain(t *testing.T, answer robotclustertest.Answer) {
	t.Helper()
	require.Equal(t, http.StatusInternalServerError, answer.Status, "the answer's status: %s", answer.Detail)
	require.NotContains(t, answer.Detail, "refused:", "the answer")
}

func TestSubscribe_ARemovalWhoseCommitComesAfterANewInstanceEndedTheReplacementIsRefusedByGitHubAndAnsweredToBeSentAgain(t *testing.T) {
	t.Parallel()
	e, old := removalDue(t)
	var ended robotclustertest.Answer
	e.AfterReadOf(old.ID, func() {
		e.Restart()
		_, ended = e.DrivenUntil("subscribe", nil)
	})

	late := e.Post("subscribe")
	head := e.GitHub.Head(e.Repo())
	e.Settled("subscribe")

	require.True(t, ended.Status == http.StatusOK && ended.Err() == nil && !ended.Pending, "precondition: the new instance ended the replacement between the old one's read and its commit: %+v", ended)
	requireSentAgain(t, late)
	assert.Equal(t, head, e.GitHub.Head(e.Repo()), "main after the call that follows the late one")
	assert.Len(t, removalCommits(e), 2, "the removal's commits, all the new instance's: %v", removalCommits(e))
	assert.NotEqual(t, old.ID, nodeIn(e, "fsn1").ID, "the node in fsn1 after its replacement")
	assert.Equal(t, []int64{old.ID}, e.RemovedStanding(), "the servers that stood while a Job removed their etcd member and Node object")
}

func TestSubscribe_ARepositoryThatOtherCommitsReachBeforeEachRemovalCommitHoldsTheRemovalBackOnlyWhileTheyDo(t *testing.T) {
	t.Parallel()
	const landings = 3
	e, old := removalDue(t)
	landed := 0
	e.AfterReadOf(old.ID, func() {
		if landed < landings {
			landed++
			e.GitHub.Plant(e.Repo(), "apps/another.yaml", fmt.Sprintf("commit: %d\n", landed))
		}
	})

	for range landings {
		requireSentAgain(t, e.Post("subscribe"))
	}
	require.Empty(t, removalCommits(e), "the removals committed while other commits landed first")
	e.Settled("subscribe")

	assert.NotEqual(t, old.ID, nodeIn(e, "fsn1").ID, "the node in fsn1 once no other commit lands first")
	assert.Len(t, removalCommits(e), 2, "the removal's commits: %v", removalCommits(e))
	assert.Equal(t, fmt.Sprintf("commit: %d\n", landings), e.GitHub.RepoFiles(e.Repo())["apps/another.yaml"], "the file the other commits wrote")
}

// It sets the log's output, which no other test may write to meanwhile, so it runs alone.
func TestUpgrade_CreatesTheSuccessorWithNoUserDataSoItAsksForNoKeyAndNoKeyValueReachesTheLogTheEventsOrAnAnswer(t *testing.T) {
	e := builtWithFsn1OnCpx22(t)
	creates := len(e.Cloud.ServerSpecs)
	var logged bytes.Buffer
	writer := log.Writer()
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(writer) })

	e.SettledUpgrade()

	require.Len(t, e.Cloud.ServerSpecs, creates+1, "servers the replacement created")
	assert.Empty(t, e.Cloud.ServerSpecs[creates].UserData, "the successor's user data, which would be all it could ask for a key with")
	require.Contains(t, logged.String(), "powered off node", "the cluster's log of the replacement")
	told := logged.String() + "\n" + strings.Join(e.EventsSoFar(), "\n")
	for _, a := range e.Answers() {
		told += "\n" + a.Detail
	}
	keys := []string{e.HetznerToken, robotclustertest.GitHubToken, robottest.Password}
	for _, line := range strings.Split(e.Own[robotcluster.OwnGatewayCAKey], "\n") {
		if len(line) >= 40 {
			keys = append(keys, line)
		}
	}
	require.Greater(t, len(keys), 3, "the gateway CA key the cluster keeps holds no line to search for")
	for _, key := range keys {
		assert.NotContains(t, told, key, "the log, the events and the answers of the replacement")
	}
}

func TestValidate_NamesTheNodesItsRequestNamesThatTheClusterRunsAndASubscribeReplacesNone(t *testing.T) {
	t.Parallel()
	e := builtWithFsn1OnCpx22(t)
	resources, labels := e.Cloud.Resources(), maps.Clone(e.Network().Labels)
	fsn1 := robotcluster.Located(robotcluster.ResourceNode, "fsn1")

	named := e.PostWith("validate", map[string]any{"replace": []string{fsn1, robotcluster.Located(robotcluster.ResourceNode, "ash")}})
	unnamed := e.Post("validate")
	e.Settled("subscribe")

	require.NoError(t, named.Err(), "the validate")
	assert.Equal(t, []string{fsn1}, named.Replaces, "the resources an upgrade naming the nodes in fsn1 and ash would replace")
	assert.Empty(t, unnamed.Replaces, "the resources an upgrade naming none would replace, though the list cx23,cpx32 no longer names the fsn1 node's type")
	assert.True(t, maps.Equal(resources, e.Cloud.Resources()), "the Cloud resources the subscribe left")
	assert.Equal(t, labels, e.Network().Labels, "the network's labels, which record a replacement")
}

func TestUpgrade_WhoseListNoLongerNamesANodesTypeReplacesNoNodeItsRequestDoesNotName(t *testing.T) {
	t.Parallel()
	e := builtWithFsn1OnCpx22(t)
	e.Replace = nil
	nodes := controlplane.IDs(e.ByRole(controlplane.RoleNode), controlplane.ServerID)

	e.SettledUpgrade()

	assert.Equal(t, nodes, controlplane.IDs(e.ByRole(controlplane.RoleNode), controlplane.ServerID), "the nodes after an upgrade naming none")
	assert.Empty(t, removalCommits(e), "removals committed to the cluster repository")
}

func TestObserve_JudgesAReplacementUnderWayWithTheListTheRequestCarriesAndNamesAListItCannotRead(t *testing.T) {
	t.Parallel()
	e := builtWithFsn1OnCpx22(t)
	e.Cloud.SoldOut = []string{controlplane.DefaultServerType}
	began := func() bool { return len(e.EventsWith("began replacing node")) > 0 }
	upgrade, _ := e.DrivenUntil("upgrade", began)
	require.NoError(t, upgrade.Err(), "the upgrade")
	require.True(t, began(), "the replacement never began")
	e.Now = e.Now.Add(6 * time.Minute)
	e.ReportNodes()

	obs := e.Observe()
	e.Params["serverType"] = "cx23,cx11"
	unread := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "the cluster while its node in fsn1 is replaced")
	assert.Contains(t, obs.StatusDetail, "its next step is to power off the node in fsn1", "the replacement's stage while Hetzner sells cpx32 and not the default type")
	assert.Equal(t, contract.Unknown, unread.State, "the cluster judged with a list it cannot read")
	assert.Contains(t, unread.StatusDetail, `params["serverType"] is "cx23,cx11"`, "the observe names the list it cannot read")
}

const waitsInNbg1 = "location nbg1 has no Ready worker, so one of the three instances of kyverno waits for it; the instances in the other locations serve"

// lacksWorkerInNbg1 is a cluster whose pool scales itself over three locations and whose autoscaler got no server in
// nbg1, where kyverno waits to run an instance.
func lacksWorkerInNbg1(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := settleWithRelease(robotclustertest.New(t, cloudOnlySub, autoscaled, trackMembers, func(e *robotclustertest.Env) {
		e.Config.DeclaredSize = len(controlplane.Locations)
		e.Params["serverType"], e.Params["controlPlaneSize"], e.Params["cloudPoolMin"] = "cx23", "3", "3"
		e.Params["cloudPoolLocations"] = "fsn1,hel1,nbg1"
	}))
	e.OrderAsTheAutoscaler("steady-fsn1", e.WorkerImage())
	e.OrderAsTheAutoscaler("steady-hel1", e.WorkerImage())
	e.Instances = []string{"kyverno"}
	return e
}

func TestUpgrade_ReplacesEachNodeItNamesWhileAnInstanceWaitsForALocationWithNoWorkerAndSettlesOnceItHasOne(t *testing.T) {
	t.Parallel()
	for name, pastDeadline := range map[string]bool{"while the wait is short": false, "once the wait passed the rollout's deadline": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := lacksWorkerInNbg1(t)
			old := replacesEveryNode(e)
			e.Params["serverType"], e.Boots, e.PastDeadline = "cpx32", earlierRelease, pastDeadline

			_, waits := e.Driven("upgrade")

			require.NoError(t, waits.Err(), "the upgrade")
			for _, loc := range controlplane.Locations {
				assert.NotEqual(t, old[loc], nodeIn(e, loc).ID, "the node in %s after the upgrade: %s", loc, waits.Detail)
			}
			assert.Empty(t, e.Earlier, "the nodes on an earlier machine configuration")
			waiting := waits.Observed(robotcluster.ResourceCluster)
			require.NotNil(t, waiting, "the last answer's observe of the cluster")
			assert.Equal(t, contract.Unknown, waiting.State, "the cluster while an instance waits: %s", waiting.StatusDetail)
			assert.Contains(t, waiting.StatusDetail, waitsInNbg1, "what the cluster says it waits for")

			e.Boots, e.Replace = "", nil
			e.OrderAsTheAutoscaler("steady-nbg1", e.WorkerImage())
			e.SettlePresent()
		})
	}
}

func TestUpgrade_NamesThePartAFullWorkerHasNoRoomForLeavesEveryServerAloneAndGoesOnOnceTheLocationGetsAnotherWorker(t *testing.T) {
	t.Parallel()
	e := lacksWorkerInNbg1(t)
	e.Full = e.OrderAsTheAutoscaler("steady-nbg1", e.WorkerImage()).Name
	behindNodes(e)
	nodes, workers := len(e.Earlier), e.ByRole(controlplane.RoleCloudWorker)

	_, waits := e.Driven("upgrade")

	require.NoError(t, waits.Err(), "the upgrade")
	waiting := waits.Observed(robotcluster.ResourceCluster)
	require.NotNil(t, waiting, "the last answer's observe of the cluster")
	assert.Equal(t, contract.Unknown, waiting.State, "the cluster while an instance waits: %s", waiting.StatusDetail)
	assert.Regexp(t, `^location nbg1 has no node for [^:]*kyverno/kyverno-background-controller\b[^:]*: the scheduler says "`+regexp.QuoteMeta(robotclustertest.NoFit)+`"; `,
		waiting.StatusDetail, "the part, its location and the reason, before anything else")
	assert.Len(t, e.Earlier, nodes, "the nodes on the earlier machine configuration, none of which changes while an instance waits")
	assert.Equal(t, workers, e.ByRole(controlplane.RoleCloudWorker), "the workers, two of which run the instances that serve")

	e.OrderAsTheAutoscaler("steady-nbg1", e.WorkerImage())
	e.SettlePresent()
	assert.Empty(t, e.Earlier, "the nodes on the earlier machine configuration once the location has room")
}

func TestUpgrade_ReplacesALostGatewayOrControlPlaneNodeOrTheEntranceWhileAnInstanceWaitsForALocationWithNoWorker(t *testing.T) {
	t.Parallel()
	const entrance controlplane.Role = ""
	for name, role := range map[string]controlplane.Role{"a gateway": controlplane.RoleGateway, "a control-plane node": controlplane.RoleNode, "the entrance": entrance} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := lacksWorkerInNbg1(t)
			if role == entrance {
				require.NoError(t, e.Cloud.DeleteLoadBalancer(t.Context(), ingressLoadBalancer(e).ID))
			} else {
				require.NoError(t, e.Cloud.DeleteServer(t.Context(), controlplane.ServersIn(e.ByRole(role), "nbg1")[0].ID))
			}

			_, last := e.Driven("upgrade")

			if role == entrance {
				assert.NotEmpty(t, ingressLoadBalancer(e).AssignedPublicIPv4, "the entrance's address after the upgrade: %s", last.Detail)
			} else {
				assert.True(t, slices.ContainsFunc(controlplane.ServersIn(e.ByRole(role), "nbg1"), func(s controlplane.Server) bool { return s.Status == controlplane.ServerRunning }),
					"%s runs again after the upgrade: %s", name, last.Detail)
			}
			assert.Contains(t, e.Observe().StatusDetail, waitsInNbg1, "the instance waits still")
		})
	}
}
