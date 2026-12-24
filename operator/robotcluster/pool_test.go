package robotcluster_test

// The Cloud pool grows a worker from the worker image for each pod that waits, up to its maximum, and drains and deletes a
// worker idle past its window down to its minimum.

import (
	"cmp"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/scaling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func withScalingPool(lowest, highest int) robotclustertest.Option {
	return func(e *robotclustertest.Env) {
		withCloudPool("cpx32", "fsn1,nbg1", lowest)(e)
		e.Params["cloudPoolMax"], e.Params["cloudPoolIdleMinutes"] = fmt.Sprint(highest), "15"
	}
}

// scalingCluster is a cluster built through the hooks and upgraded onto a pool of lowest to highest workers.
func scalingCluster(t *testing.T, lowest, highest int) *robotclustertest.Env {
	t.Helper()
	e := subscribedOnHel1(t)
	withScalingPool(lowest, highest)(e)
	_, settled := e.Driven("upgrade")
	require.False(t, settled.Pending, "the upgrade onto a pool of %d to %d did not settle: %s", lowest, highest, settled.Detail)
	return e
}

func waitingPods(n int) []map[string]any {
	var pods []map[string]any
	for i := range n {
		pods = append(pods, map[string]any{"namespace": "ci", "name": fmt.Sprintf("job-%d", i), "node": nil, "phase": "Pending", "ownerKind": "Job", "unschedulable": true})
	}
	return pods
}

func runningOn(worker controlplane.Server, name string) map[string]any {
	return map[string]any{"namespace": "ci", "name": name, "node": worker.Name, "phase": "Running", "ownerKind": "Job", "unschedulable": false}
}

func reportPods(e *robotclustertest.Env, pods []map[string]any) {
	e.T.Helper()
	e.Now = e.Now.Add(report.Interval)
	e.WaitingPods = slices.Clone(pods)
	e.ReportNodes()
}

// grow places a pod on each new worker, as the scheduler would, so the release the new workers change is carried.
func grow(e *robotclustertest.Env, waiting int) []controlplane.Server {
	e.T.Helper()
	before := controlplane.IDs(cloudWorkers(e), controlplane.ServerID)
	reportPods(e, waitingPods(waiting))
	require.NoError(e.T, e.Ensure(), "the subscribe that grows the pool")
	var grown []controlplane.Server
	e.WaitingPods = nil
	for _, w := range cloudWorkers(e) {
		if !slices.Contains(before, w.ID) {
			grown = append(grown, w)
			e.WaitingPods = append(e.WaitingPods, runningOn(w, fmt.Sprintf("job-%d", len(grown))))
		}
	}
	require.NotEmpty(e.T, grown, "the subscribe created no worker for %d waiting pods", waiting)
	_, settled := e.Driven("subscribe")
	require.False(e.T, settled.Pending, "the cluster did not settle once the pool grew: %s", settled.Detail)
	return grown
}

func idleFor(e *robotclustertest.Env, span time.Duration) {
	e.T.Helper()
	for end := e.Now.Add(span); e.Now.Before(end); {
		reportPods(e, nil)
	}
}

func removeIdle(e *robotclustertest.Env, worker controlplane.Server) (drain string) {
	e.T.Helper()
	for range 15 {
		_, standing := e.Cloud.Servers[worker.ID]
		if _, recorded := e.Network().Labels[pools.KeyWorkerRemove+worker.Labels[pools.KeyMember]]; !standing && !recorded {
			return drain
		}
		require.NoError(e.T, e.Ensure(), "a subscribe that carries the removal on")
		drain = cmp.Or(drain, e.GitHub.RepoFiles(e.Repo())["cluster/mitstack-drain-"+worker.Labels[pools.KeyMember]+".yaml"])
		e.Progress()
		reportPods(e, nil)
	}
	e.T.Fatalf("the worker %s still stands after 15 subscribes, and the cluster reads %q", worker.Name, e.Observe().StatusDetail)
	return ""
}

// cloudWorkersCreated counts every Cloud worker the cluster asked Hetzner for, the ones since deleted among them.
func cloudWorkersCreated(e *robotclustertest.Env) int {
	return len(slices.DeleteFunc(slices.Clone(e.Cloud.ServerSpecs), func(spec controlplane.ServerSpec) bool {
		return controlplane.Role(spec.Labels[controlplane.KeyRole]) != pools.RoleCloudWorker
	}))
}

func ingressLoadBalancer(e *robotclustertest.Env) controlplane.LoadBalancer {
	return ingressIn(e, controlplane.GatewayLocation)
}

func ingressIn(e *robotclustertest.Env, loc string) controlplane.LoadBalancer {
	return e.Cloud.LoadBalancerIn(e.T, e.Plane().RoleSelector(controlplane.RoleIngress), loc)
}

// eventsAbout is each event that holds part.
func eventsAbout(e *robotclustertest.Env, part string) []string {
	return slices.DeleteFunc(e.EventsSoFar(), func(ev string) bool { return !strings.Contains(ev, part) })
}

func TestSubscribe_PodsThatWaitBringUpACloudWorkerForEachFromTheWorkerImageUpToThePoolsMaximumAndNoMore(t *testing.T) {
	t.Parallel()
	e := scalingCluster(t, 0, 3)
	image := workerImage(e)
	reportPods(e, waitingPods(5))

	dryRun := e.Post("validate")
	grown := e.Ensure()
	again := e.Ensure()

	grows := "5 pods wait for a node, so the Cloud pool grows from 0 to 3 of at most 3"
	require.NotNil(t, dryRun.Observed(robotcluster.ResourceCluster), "the validate's observe of the cluster")
	assert.True(t, dryRun.Redrive, "the validate asks for the subscribe that grows the pool: %s", dryRun.Observed(robotcluster.ResourceCluster).StatusDetail)
	assert.Contains(t, dryRun.Observed(robotcluster.ResourceCluster).StatusDetail, grows, "what the validate says of the cluster")
	require.NoError(t, grown, "the subscribe that grows the pool")
	require.NoError(t, again, "the subscribe while the new workers join")
	workers := cloudWorkers(e)
	require.Len(t, workers, 3, "the Cloud pool's workers, at most its maximum of 3")
	for _, w := range workers {
		assert.Equal(t, image, w.ImageID, "the image the worker %s booted from", w.Name)
		assert.Empty(t, e.Cloud.UserData[w.ID], "the worker image embeds the node's configuration")
	}
	assert.Equal(t, 3, cloudWorkersCreated(e), "the workers created while the first ones join")
	assert.Len(t, e.EventsWith("created Cloud worker"), 3, "the events naming each worker's creation")
	assert.NotEmpty(t, eventsAbout(e, grows), "an event naming why the pool grows among %v", e.EventsSoFar())
}

func TestSubscribe_ACloudWorkerThePoolGrowsForAWaitingPodAfterTheRolloutJobRanRunsTheReleasesMachineConfigurationBeforeTheClusterSettles(t *testing.T) {
	t.Parallel()
	e := scalingCluster(t, 0, 1)
	behindNodes(e)
	reportPods(e, nil)
	e.Boots = earlierRelease
	schedule := func() bool {
		if workers := cloudWorkers(e); len(workers) > 0 {
			e.WaitingPods = []map[string]any{runningOn(workers[0], "job-0")}
		} else if len(rollouts(e)) > 0 {
			e.WaitingPods = waitingPods(1)
		}
		return false
	}

	rollout, settled := e.DrivenUntil("subscribe", schedule)

	require.NoError(t, rollout.Err(), "the subscribe that writes the rollout Job")
	require.False(t, settled.Pending, "the subscribe did not settle within the settle budget: %s", settled.Detail)
	assert.Len(t, cloudWorkers(e), 1, "the worker the pool grew for the waiting pod")
	assert.Empty(t, e.Earlier, "the nodes on an earlier machine configuration once the cluster settled")
}

// behindNodes sets every node the newest report reads on an earlier release's machine configuration.
func behindNodes(e *robotclustertest.Env) {
	e.Earlier = map[string]string{}
	for _, nodes := range reportedZones(e) {
		for _, node := range nodes {
			e.Earlier[node] = earlierRelease
		}
	}
}

func TestValidate_APoolAtItsMaximumWhilePodsWaitReadsThatInTheClusterResourcesHealthAndCreatesNoWorker(t *testing.T) {
	t.Parallel()
	e := scalingCluster(t, 0, 1)
	worker := grow(e, 1)[0]
	reportPods(e, append([]map[string]any{runningOn(worker, "build-0")}, waitingPods(2)...))

	obs := e.Observe()
	dryRun := e.Post("validate")
	err := e.Ensure()

	require.Equal(t, contract.Present, obs.State, "the cluster: %s", obs.StatusDetail)
	require.NotNil(t, obs.Unhealthy, "the health of a pool held at its maximum while pods wait")
	assert.Equal(t, scaling.CauseAtMaximum, obs.Unhealthy.Cause, "the cause the cluster resource reads")
	assert.Equal(t, "2 pods wait for a node, and the Cloud pool holds its maximum of 1: ci/job-0, ci/job-1", obs.Unhealthy.Detail)
	assert.False(t, dryRun.Redrive, "a pool held at its maximum starts no subscribe")
	require.NoError(t, err, "a subscribe while the pool is held")
	assert.Len(t, cloudWorkers(e), 1, "the pool's workers, held at its maximum")
}

func TestSubscribe_AWorkerIdlePastThePoolsWindowIsDrainedAndDeletedDownToTheMinimumWithNoSuccessor(t *testing.T) {
	t.Parallel()
	e := scalingCluster(t, 0, 3)
	worker := grow(e, 1)[0]
	idleFor(e, 25*time.Minute)

	dryRun := e.Post("validate")
	drain := removeIdle(e, worker)

	require.NotNil(t, dryRun.Observed(robotcluster.ResourceCluster), "the validate's observe of the cluster")
	assert.True(t, dryRun.Redrive, "the validate asks for the subscribe that removes the idle worker")
	assert.Contains(t, dryRun.Observed(robotcluster.ResourceCluster).StatusDetail,
		"Cloud worker fsn1-1 has run no pod but the cluster's own for 20m0s, past the pool's idle window of 15m0s", "what the validate says of the cluster")
	assert.Contains(t, drain, "IDLE_ONLY", "the drain the removal wrote keeps a node that runs a pod")
	assert.Contains(t, drain, worker.Name, "the drain names the idle worker")
	assert.Empty(t, cloudWorkers(e), "the pool's workers, at its minimum of 0")
	assert.Equal(t, 1, cloudWorkersCreated(e), "the workers created, no successor among them")
	assert.NotContains(t, e.Network().Labels, pools.KeyWorkerRemove+"fsn1-1", "the network's record of the removal once it ended")
	for _, step := range []string{"recorded the removal of Cloud worker", "began removing Cloud worker", "removed Cloud worker"} {
		assert.NotEmpty(t, e.EventsWith(step), "an event that %s among %q", step, e.EventsSoFar())
	}
	assert.Equal(t, contract.Present, e.Observe().State, "the cluster once the removal ended")
}

func TestSubscribe_AWorkerThatRunsAPodIsNeverRecordedForRemoval(t *testing.T) {
	t.Parallel()
	e := scalingCluster(t, 0, 3)
	worker := grow(e, 1)[0]
	for range 6 {
		reportPods(e, []map[string]any{runningOn(worker, "long-build")})
	}

	dryRun := e.Post("validate")
	require.NoError(t, e.Ensure())

	assert.False(t, dryRun.Redrive, "a pool whose one worker runs a pod starts no subscribe: %s", dryRun.Observed(robotcluster.ResourceCluster).StatusDetail)
	assert.NotContains(t, e.Network().Labels, pools.KeyWorkerRemove+"fsn1-1", "the network's record of a removal")
	assert.Len(t, cloudWorkers(e), 1, "the pool's workers")
}

func TestSubscribe_AGrowthHetznerRefusesForTheProjectsServerLimitFailsWithHetznersAnswerAndAnEventNamingIt(t *testing.T) {
	t.Parallel()
	e := scalingCluster(t, 0, 3)
	e.Cloud.FailCreate = map[controlplane.Role]error{pools.RoleCloudWorker: errors.New("hcloud: server limit exceeded (resource_limit_exceeded)")}
	reportPods(e, waitingPods(2))

	err := e.Ensure()

	assert.ErrorContains(t, err, "resource_limit_exceeded", "the subscribe's error carries Hetzner's answer")
	assert.Empty(t, cloudWorkers(e), "the pool's workers")
	assert.NotEmpty(t, eventsAbout(e, "resource_limit_exceeded"), "an event naming Hetzner's answer among %v", e.EventsSoFar())
}

func TestSubscribe_APoolOfASetSizeCreatesNoWorkerForWaitingPodsAndReadsNoHeldCause(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	withCloudPool("cpx32", "fsn1,nbg1", 2)(e)
	e.Driven("upgrade")
	reportPods(e, waitingPods(3))

	obs := e.Observe()
	err := e.Ensure()

	require.NoError(t, err)
	assert.Equal(t, contract.Present, obs.State, "the cluster: %s", obs.StatusDetail)
	assert.Nil(t, obs.Unhealthy, "the health of a pool of a set size")
	assert.Len(t, cloudWorkers(e), 2, "the pool's workers")
}

func TestUpgrade_APoolOfASetSizeUpgradedToBoundsScalesFromThenOnAndKeepsItsWorker(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	withCloudPool("cpx32", "fsn1,nbg1", 1)(e)
	e.Driven("upgrade")
	kept := cloudWorkers(e)[0]
	withScalingPool(1, 3)(e)
	e.SettledUpgrade()
	reportPods(e, append([]map[string]any{runningOn(kept, "build-0")}, waitingPods(2)...))

	require.NoError(t, e.Ensure(), "the subscribe that grows the pool")

	ids := controlplane.IDs(cloudWorkers(e), controlplane.ServerID)
	assert.Len(t, ids, 3, "the pool's workers")
	assert.Contains(t, ids, kept.ID, "the worker the pool held before the upgrade")
}

func TestSubscribe_NothingTheClusterReceivesHoldsTheHetznerTokenInASecretAnEnvironmentVariableOrAFile(t *testing.T) {
	t.Parallel()
	e := scalingCluster(t, 0, 3)
	grow(e, 2)
	idleFor(e, 25*time.Minute)
	received := map[string]string{}
	for range 15 {
		if len(cloudWorkers(e)) == 0 {
			break
		}
		require.NoError(t, e.Ensure(), "a subscribe that carries a removal on")
		for path, content := range e.GitHub.RepoFiles(e.Repo()) {
			received["the cluster repository's "+path] = content
		}
		e.Progress()
		reportPods(e, nil)
	}
	require.Empty(t, cloudWorkers(e), "the idle workers' removals did not end, so not every file they write was searched")

	token := e.HetznerToken
	forms := []string{token, base64.StdEncoding.EncodeToString([]byte(token)), base64.RawStdEncoding.EncodeToString([]byte(token))}
	for id, data := range e.Cloud.UserData {
		received[fmt.Sprintf("the user data of server %d", id)] = data
	}
	require.NotEmpty(t, slices.DeleteFunc(slices.Collect(maps.Keys(received)), func(what string) bool { return !strings.Contains(what, "mitstack-drain-") }),
		"the removals wrote no drain, so their files were not searched")
	for what, content := range received {
		for _, form := range forms {
			assert.NotContains(t, content, form, "%s holds the Hetzner token", what)
		}
	}
	assert.Greater(t, len(received), 10, "what the cluster receives: %d servers' user data and files", len(received))
}

func TestUpgrade_RaisingTheCloudPoolFromZeroToTwoOverFsn1AndNbg1CreatesOneWorkerInEachFromTheWorkerImageAndChangesNoOtherServer(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	before, robotWrites, installs := e.Cloud.Resources(), len(e.Robot.Writes()), e.Installed()
	image, ingress := workerImage(e), map[string]controlplane.LoadBalancer{}
	for _, loc := range controlplane.Locations {
		ingress[loc] = ingressIn(e, loc)
	}
	withCloudPool("cpx32,cx43", "fsn1,nbg1", 2)(e)

	upgrade, settled := e.Driven("upgrade")

	require.Equal(t, http.StatusOK, upgrade.Status, "the upgrade: %s", upgrade.Detail)
	require.Equal(t, http.StatusOK, settled.Status, "the settle check: %s", settled.Detail)
	assert.False(t, settled.Pending, "the settle check once a node report named each worker: %s", settled.Detail)
	workers, after := cloudWorkers(e), e.Cloud.Resources()
	for loc, lb := range ingress {
		retargeted := ingressIn(e, loc)
		assert.Equal(t, append(slices.Clone(lb.TargetSelectors), e.Plane().RoleSelector(pools.RoleCloudWorker)), retargeted.TargetSelectors,
			"the label targets of the ingress load balancer in %s, which gain the Cloud pool's workers", loc)
		retargeted.TargetSelectors = lb.TargetSelectors
		assert.Equal(t, lb, retargeted, "the ingress load balancer in %s apart from its label targets", loc)
		delete(before, lb.ID)
		delete(after, lb.ID)
	}
	var locations []string
	for _, w := range workers {
		locations = append(locations, w.Location)
		assert.Equal(t, "cpx32", w.ServerType, "the type of the worker in %s", w.Location)
		assert.Equal(t, image, w.ImageID, "the image the worker in %s booted from", w.Location)
		delete(after, w.ID)
	}
	assert.ElementsMatch(t, []string{"fsn1", "nbg1"}, locations, "where the workers run")
	assert.True(t, maps.Equal(before, after), "the Cloud resources the upgrade left, the workers aside")
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes the upgrade made")
	assert.Equal(t, installs, e.Installed(), "worker installs the upgrade started")
}

func TestUpgrade_ACloudPoolWhoseFirstTypeIsSoldOutInNbg1TakesTheNextTypeThereAndTheEventNamesIt(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	e.Cloud.SoldOutIn = map[string][]string{"nbg1": {"cpx32"}}
	withCloudPool("cpx32,cx43", "fsn1,nbg1", 2)(e)

	e.Driven("upgrade")

	types := map[string]string{}
	for _, w := range cloudWorkers(e) {
		types[w.Location] = w.ServerType
	}
	assert.Equal(t, map[string]string{"fsn1": "cpx32", "nbg1": "cx43"}, types, "the type of the worker in each location")
	named := e.EventsWith("created Cloud worker")
	require.Len(t, named, 2, "the events naming a worker's creation")
	assert.True(t, slices.ContainsFunc(named, func(ev string) bool { return strings.Contains(ev, "nbg1") && strings.Contains(ev, "cx43") }),
		"an event naming nbg1 and cx43 among %v", named)
}

func TestUpgrade_AChangeThatWouldRemoveACloudWorkerIsRefusedNamingTheMissingDrainStepAndChangesNoServer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, types, locations, lostNode, validate string
		size                                       int
	}{
		{name: "a Cloud pool of two lowered to one keeps both workers", types: "cpx32", locations: "fsn1,nbg1", size: 1},
		{name: "a pool of two whose inputs are all left out keeps both workers"},
		{name: "a pool of two whose list drops the workers' type keeps both workers", types: "cx43", locations: "fsn1,nbg1", size: 2},
		{name: "a pool of two raised to three over a list that drops nbg1 keeps both workers and creates none", types: "cpx32", locations: "fsn1,hel1", size: 3},
		{name: "a pool of two lowered to one on a cluster that lost its hel1 node keeps both workers and creates no node", types: "cpx32", locations: "fsn1,nbg1", size: 1,
			lostNode: "hel1", validate: "no node in hel1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := subscribedOnHel1(t)
			withCloudPool("cpx32", "fsn1,nbg1", 2)(e)
			e.Driven("upgrade")
			for _, node := range controlplane.ServersIn(e.ByRole(controlplane.RoleNode), tc.lostNode) {
				require.NoError(t, e.Cloud.DeleteServer(t.Context(), node.ID))
			}
			resources, writes, robotWrites := e.Cloud.Resources(), e.Cloud.Writes(), len(e.Robot.Writes())
			e.Params = map[string]string{"appName": robotclustertest.App, robotcluster.ParamRobotServer: fmt.Sprint(hel1Server)}
			if tc.size > 0 {
				withCloudPool(tc.types, tc.locations, tc.size)(e)
			}

			dryRun, err := e.Post("validate"), e.Ensure()

			require.NotNil(t, dryRun.Observed(robotcluster.ResourceCluster), "the dry run's observe of the cluster")
			assert.Contains(t, dryRun.Observed(robotcluster.ResourceCluster).StatusDetail, cmp.Or(tc.validate, "refuses with cloud-pool-drain-missing"),
				"what the dry run's validate says of the cluster")
			refused := refusedAs(t, err, "cloud-pool-drain-missing")
			assert.Contains(t, refused.Detail, "a worker is drained and deleted only when an upgrade names it in replace, or when a pool whose minimum is below its maximum finds it idle",
				"the refusal names the two ways a worker leaves")
			assert.True(t, maps.Equal(resources, e.Cloud.Resources()), "the Cloud resources after the refusal")
			assert.Equal(t, writes, e.Cloud.Writes(), "Cloud writes the refused Update made")
			assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes the refused Update made")
			assert.Len(t, cloudWorkers(e), 2, "the pool's workers after the refusal")
		})
	}
}

func TestUpgrade_RaisingTheCloudPoolOnAClusterWhoseInstallKeptNoWorkerImageIsRefusedNamingTheImageAndCreatesNoServer(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	require.NoError(t, e.Cloud.DeleteSnapshot(t.Context(), workerImage(e)))
	resources, writes := e.Cloud.Resources(), e.Cloud.Writes()
	withCloudPool("cpx32", "fsn1,nbg1", 2)(e)

	dryRun, err := e.Post("validate"), e.Ensure()

	require.NotNil(t, dryRun.Observed(robotcluster.ResourceCluster), "the dry run's observe of the cluster")
	assert.Contains(t, dryRun.Observed(robotcluster.ResourceCluster).StatusDetail, "refuses with worker-image-missing", "what the dry run's validate says the Update would answer")
	refused := refusedAs(t, err, "worker-image-missing")
	assert.Contains(t, refused.Detail, "worker image", "the refusal names the image")
	assert.True(t, maps.Equal(resources, e.Cloud.Resources()), "the Cloud resources after the refusal")
	assert.Equal(t, writes, e.Cloud.Writes(), "Cloud writes the refused Update made")
	assert.Empty(t, cloudWorkers(e), "the pool's workers after the refusal")
}

func TestUpgrade_OntoTheReleaseWithNoCloudPoolInputsPassesTheDryRunTheUpgradeAndARetryAndCreatesReplacesAndDeletesNoServer(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]robotclustertest.Option{
		"a cluster built with robotServerNumber alone keeps its Robot worker":                              nil,
		"a hosting cluster built with the parameters mitstack's own cluster stores keeps its Robot worker": {hostsPlatform(t), withParam("serverType", "cx23,cpx22,cpx32")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := subscribedOnHel1(t, opts...)
			resources, changes, creates, installs := e.Cloud.Resources(), e.Changes(), len(e.Cloud.ServerSpecs), e.Installed()

			dryRun := e.Post("validate")
			upgrade, settled := e.Driven("upgrade")
			retry := e.Post("subscribe")

			require.Equal(t, http.StatusOK, dryRun.Status, "the dry run's validate: %s", dryRun.Detail)
			require.Equal(t, http.StatusOK, upgrade.Status, "the upgrade: %s", upgrade.Detail)
			require.Equal(t, http.StatusOK, settled.Status, "the settle check: %s", settled.Detail)
			assert.False(t, settled.Pending, "the settle check: %s", settled.Detail)
			require.Equal(t, http.StatusOK, retry.Status, "the retry's subscribe: %s", retry.Detail)
			assert.True(t, maps.Equal(resources, e.Cloud.Resources()), "the Cloud resources the three calls left")
			assert.Equal(t, changes, e.Changes(), "the writes to Hetzner Cloud, Robot and the cluster repository the three calls made")
			assert.Equal(t, creates, len(e.Cloud.ServerSpecs), "servers the three calls created")
			assert.Equal(t, installs, e.Installed(), "worker installs the three calls started")
			assert.Equal(t, robotcluster.RobotName(hel1Sub), e.Robot.State(hel1Server).Name, "the Robot worker's name")
			assert.Empty(t, cloudWorkers(e), "the Cloud pool's workers")
		})
	}
}

func TestUpgrade_ReadsTheClusterUnknownUntilANodeReportAfterTheWorkersCreationNamesEachCloudWorkerReady(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	withCloudPool("cpx32", "fsn1,nbg1", 2)(e)
	e.Unenrolled = true
	require.NoError(t, e.Post("upgrade").Err(), "the upgrade, which points the first ingress load balancer at the Cloud pool")
	for _, loc := range controlplane.Locations[1:] {
		require.NoError(t, e.Post("subscribe").Err(), "the subscribe that points the ingress load balancer in %s at the Cloud pool", loc)
	}
	require.NoError(t, e.Post("subscribe").Err(), "the subscribe that creates the workers")
	require.NoError(t, e.Post("subscribe").Err(), "the subscribe the settle check re-drives once the workers stand")
	e.Progress()

	waiting := e.Observe()
	e.Now = e.Now.Add(report.Interval)
	withoutWorkers := e.Report()
	withoutWorkers["nodes"] = slices.DeleteFunc(withoutWorkers["nodes"].([]map[string]any), func(n map[string]any) bool {
		return slices.ContainsFunc(cloudWorkers(e), func(w controlplane.Server) bool { return w.Name == n["name"] })
	})
	e.SendReport(withoutWorkers)
	unnamed := e.Observe()
	e.Now = e.Now.Add(report.Interval)
	e.ReportNodes()
	named := e.Observe()

	assert.Equal(t, contract.Unknown, waiting.State, "the cluster before any report named a worker: %s", waiting.StatusDetail)
	assert.Equal(t, contract.Unknown, unnamed.State, "the cluster once a report named no worker: %s", unnamed.StatusDetail)
	assert.Contains(t, unnamed.StatusDetail, "Cloud worker", "why the cluster is not present")
	assert.Equal(t, contract.Present, named.State, "the cluster once a report named each worker Ready: %s", named.StatusDetail)
}

func TestObserve_ACloudWorkerMemberReadsPresentWhileItsServerStandsAndAbsentOnceItIsGone(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	withCloudPool("cpx32", "fsn1,nbg1", 2)(e)
	e.Driven("upgrade")
	observer, observed := e.Cluster.Observers()[robotcluster.ResourceCloudWorker]
	require.True(t, observed, "the cluster declares an observer for the cloud-worker entry")
	member := contract.ResourceRef{Name: robotcluster.MemberName("fsn1-1"), Type: robotcluster.TypeServer, Desired: e.Desired()}
	other := contract.ResourceRef{Name: robotcluster.MemberName("nbg1-1"), Type: robotcluster.TypeServer, Desired: e.Desired()}

	standing, err := observer.ObserveResource(t.Context(), member)
	require.NoError(t, err)
	fsn1 := controlplane.ServersIn(cloudWorkers(e), "fsn1")
	require.Len(t, fsn1, 1)
	require.NoError(t, e.Cloud.DeleteServer(t.Context(), fsn1[0].ID))
	gone, err := observer.ObserveResource(t.Context(), member)
	require.NoError(t, err)
	kept, err := observer.ObserveResource(t.Context(), other)
	require.NoError(t, err)

	assert.Equal(t, contract.Present, standing.State, "the fsn1 member while its server stands: %s", standing.StatusDetail)
	assert.Equal(t, contract.Absent, gone.State, "the fsn1 member once its server is deleted: %s", gone.StatusDetail)
	assert.Equal(t, contract.Present, kept.State, "the nbg1 member beside it: %s", kept.StatusDetail)
}

func TestSubscribe_RefusesACloudPoolThatBreaksARuleBeforeAnyChange(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, types, locations, min, max, named string }{
		{name: "a location outside fsn1, nbg1 and hel1 is refused naming it", types: "cpx32", locations: "ash", min: "1", max: "1", named: `"ash"`},
		{name: "a server type outside the block's list is refused naming it", types: "cx11", locations: "fsn1", min: "1", max: "1", named: `"cx11"`},
		{name: "a maximum above the minimum with no idle window is refused naming the window", types: "cpx32", locations: "fsn1", min: "1", max: "2", named: "cloudPoolIdleMinutes"},
		{name: "a maximum below the minimum is refused naming both bounds", types: "cpx32", locations: "fsn1", min: "2", max: "1", named: "cloudPoolMax 1 is below cloudPoolMin 2"},
		{name: "a pool with no maximum is refused naming it", types: "cpx32", locations: "fsn1", min: "1", max: "", named: "cloudPoolMax"},
		{name: "a pool with no location is refused naming the input", types: "cpx32", locations: "", min: "1", max: "1", named: "cloudPoolLocations"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, func(e *robotclustertest.Env) {
				e.Params["cloudPoolServerTypes"], e.Params["cloudPoolLocations"] = tc.types, tc.locations
				e.Params["cloudPoolMin"], e.Params["cloudPoolMax"] = tc.min, tc.max
			})

			err := e.Ensure()

			refused := refusedAs(t, err, "invalid-param")
			assert.Contains(t, refused.Error(), tc.named, "what the refusal names")
			assert.Zero(t, e.Count(hel1Server), "Hetzner resources after the refusal")
		})
	}
}

func TestUnsubscribe_DeletesTheCloudPoolsWorkersWithTheRestOfTheCluster(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	withCloudPool("cpx32", "fsn1,nbg1", 2)(e)
	e.Driven("upgrade")
	require.Len(t, cloudWorkers(e), 2, "the pool's workers before the unsubscribe")

	require.NoError(t, e.Delete())

	assert.Empty(t, cloudWorkers(e), "the pool's workers after the unsubscribe")
	assert.Zero(t, e.Count(hel1Server), "Hetzner resources under the subscription's labels or name after unsubscribe")
}
