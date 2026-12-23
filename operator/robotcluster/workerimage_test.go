package robotcluster_test

// An Update of an autoscaled Cloud pool whose worker image a release renders differently builds the new image inside
// the cluster, then moves the autoscaler and the retirer to it in one commit, and deletes the earlier image once no
// worker boots it.

import (
	"encoding/json"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

// renderedElsewhere is the fingerprint of a worker configuration no release of this kit renders.
const renderedElsewhere = "00000000000000000000000000000000"

// builtBy sets the fingerprint the cluster's worker image carries to fingerprint, as an earlier release built it, or
// takes it off, as a release that labelled no fingerprint built it.
func builtBy(e *robotclustertest.Env, fingerprint string) int64 {
	e.T.Helper()
	image := workerImage(e)
	labels := e.Cloud.Snapshots[image].Labels
	delete(labels, controlplane.KeyWorkerConfig)
	if fingerprint != "" {
		labels[controlplane.KeyWorkerConfig] = fingerprint
	}
	return image
}

// reportAMinuteOn moves the clock a minute on and sends every node's report.
func reportAMinuteOn(e *robotclustertest.Env) {
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
}

// sendAMinuteOn moves the clock a minute on and sends report.
func sendAMinuteOn(e *robotclustertest.Env, report map[string]any) {
	e.Now = e.Now.Add(time.Minute)
	e.SendReport(report)
}

// passAMinute moves the clock a minute on and lets the cluster progress.
func passAMinute(e *robotclustertest.Env) {
	e.Now = e.Now.Add(time.Minute)
	e.Progress()
}

// progressAMinute moves the clock a minute on, lets the cluster progress and sends every node's report.
func progressAMinute(e *robotclustertest.Env) {
	passAMinute(e)
	e.ReportNodes()
}

// renders is the fingerprint of the worker configuration this release renders for the cluster's pool.
func renders(e *robotclustertest.Env) string {
	e.T.Helper()
	fingerprint, err := e.Plane().WorkerFingerprint()
	require.NoError(e.T, err)
	return fingerprint
}

// imagesNamed is the image the autoscaler boots and the one the retirer keeps, as the cluster repository holds them.
func imagesNamed(e *robotclustertest.Env) (boots, keeps string) {
	e.T.Helper()
	held, ok := e.GitHub.RepoFiles(e.Repo())[rollout.ComponentFile(components.AutoscalerName)]
	require.True(e.T, ok, "the cluster repository carries the autoscaler")
	data := testutil.Field(e.T, testutil.Named(e.T, testutil.Documents(e.T, []byte(held)), "ConfigMap", components.AutoscalerName+"-config"),
		"data", "cluster-config.json")
	var config struct {
		ImagesForArch struct {
			Amd64 string `json:"amd64"`
		} `json:"imagesForArch"`
	}
	require.NoError(e.T, json.Unmarshal([]byte(data.(string)), &config))
	return config.ImagesForArch.Amd64, retirerEnv(e)["WORKER_IMAGE"]
}

// workerImageJobs is each worker image Job path the cluster repository holds.
func workerImageJobs(e *robotclustertest.Env) []string {
	return heldPaths(e, workerimage.IsPath)
}

// update runs subscribes of an Update until the cluster reads Present or the settle budget ends, calling each after
// every subscribe, and answers whether it reads Present.
func update(e *robotclustertest.Env, each func()) bool {
	e.T.Helper()
	start := e.Now
	for e.Now.Sub(start) < settleBudget {
		err := e.Ensure()
		if err != nil && !robotclustertest.Waiting(err) {
			require.NoError(e.T, err, "a subscribe of the Update")
		}
		each()
		if err == nil && e.Observe().State == contract.Present {
			return true
		}
		progressAMinute(e)
	}
	return false
}

func TestWorkerImage_AnUpdateRebuildsAWorkerImageAnEarlierReleaseRenderedOtherwiseAndMovesThePoolToIt(t *testing.T) {
	t.Parallel()
	for name, earlier := range map[string]string{
		"an image of another worker configuration":                 renderedElsewhere,
		"an image built before images carried their configuration": "",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := settledAutoscaled(t)
			old := builtBy(e, earlier)
			reportAMinuteOn(e)

			done := update(e, func() {})

			require.True(t, done, "the Update is done before the settle budget of %s ends: %s", settleBudget, e.Observe().StatusDetail)
			current := workerImage(e)
			require.NotEqual(t, old, current, "the pool boots a newly built image")
			assert.Equal(t, renders(e), e.Cloud.Snapshots[current].Labels[controlplane.KeyWorkerConfig],
				"the new image carries the configuration this release renders")
			boots, keeps := imagesNamed(e)
			assert.Equal(t, fmt.Sprint(current), boots, "the image the autoscaler boots")
			assert.Equal(t, fmt.Sprint(current), keeps, "the image the retirer keeps")
			assert.NotContains(t, e.Cloud.Snapshots, old, "the earlier image no worker boots is deleted")
			assert.Empty(t, e.ByRole(controlplane.RoleWorkerBuilder), "the worker builder is deleted once its image is taken")
			assert.Empty(t, workerImageJobs(e), "the worker image Job is taken out once its image is taken")
		})
	}
}

func TestWorkerImage_AWorkerFreshFromTheRebuiltImageReadsOnTheReleaseAtOnceAndBehindOnAnotherConfigurationTalosOrKubeletOrNotReady(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t, asRunnerCluster, withRunners(isolatingPool), boundToACockpit)
	builtBy(e, renderedElsewhere)
	reportAMinuteOn(e)
	require.True(t, update(e, func() {}), "the Update that rebuilds the image: %s", e.Observe().StatusDetail)
	image, head := workerImage(e), e.GitHub.Head(e.Repo())
	ofImage := "worker-config:" + e.Cloud.Snapshots[image].Labels[controlplane.KeyWorkerConfig]
	worker := orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), image).Name
	reads := func(config, talos, kubernetes string, notReady ...string) contract.Observation {
		e.Earlier, e.EarlierTalos, e.Kubelets = map[string]string{worker: config}, map[string]string{worker: talos}, map[string]string{worker: kubernetes}
		e.NotReady = notReady
		reportAMinuteOn(e)
		return e.Observe()
	}
	const pinned = ""

	obs := reads(ofImage, pinned, pinned)
	require.NoError(t, e.Ensure(), "a subscribe once the worker joined")

	assert.Equal(t, contract.Present, obs.State, "the observe once the worker joined: %s", obs.StatusDetail)
	assert.Equal(t, head, e.GitHub.Head(e.Repo()), "the subscribe commits no rollout and no worker image Job")
	assert.Equal(t, image, workerImage(e), "the pool keeps the image one rebuild gave it")
	_, findings := clusterFindings(t, e, runnerClusterManifest, runnerClusterType)
	assert.Empty(t, findings, "a validate names no node the next Update changes")

	assert.Equal(t, reads(e.Release(), pinned, pinned, worker).StatusDetail, reads(ofImage, pinned, pinned, worker).StatusDetail,
		"the observe while the worker is not Ready, against one on the release")
	assert.Contains(t, e.Observe().StatusDetail, `"`+worker+`" not Ready`)

	for name, obs := range map[string]contract.Observation{
		"an earlier release's configuration":             reads(earlierRelease, pinned, pinned),
		"another worker configuration":                   reads("worker-config:"+renderedElsewhere, pinned, pinned),
		"a worker configuration without its fingerprint": reads("worker-config:", pinned, pinned),
		"an earlier Talos":                               reads(ofImage, earlierTalos, pinned),
		"an earlier kubelet":                             reads(ofImage, pinned, earlierKubernetes),
	} {
		assert.Equal(t, contract.Unknown, obs.State, "the observe on %s: %s", name, obs.StatusDetail)
		assert.Contains(t, obs.StatusDetail, worker, "the observe on %s names the worker behind", name)
		assert.True(t, obs.Redrive, "a subscribe is asked for on %s", name)
	}

	e.EnsureOrWait("the subscribe that gives the worker the release")
	path := noderollout.Path(e.Release(), first)
	require.Equal(t, []string{path}, rollouts(e), "main holds the rollout of the worker's zone")
	job := testutil.Kind(testutil.Documents(t, []byte(e.GitHub.RepoFiles(e.Repo())[path])), "Job")[0]
	env := testutil.ContainerEnv(t, testutil.Field(t, job, "spec", "template", "spec", "containers", "0"))
	assert.Equal(t, ofImage, env["WORKER_CONFIG"], "the worker configuration the rollout leaves as it is, as the operator reads it")
}

func TestWorkerImage_NoCommitGivesTheAutoscalerOneImageWhileTheRetirerKeepsAnother(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	builtBy(e, renderedElsewhere)
	reportAMinuteOn(e)
	seen := map[string]bool{}

	done := update(e, func() {
		head := e.GitHub.Head(e.Repo())
		if seen[head] {
			return
		}
		seen[head] = true
		boots, keeps := imagesNamed(e)
		assert.Equal(t, boots, keeps, "the autoscaler and the retirer at commit %s", head)
	})

	require.True(t, done, "the Update: %s", e.Observe().StatusDetail)
	assert.Equal(t, fmt.Sprint(workerImage(e)), retirerEnv(e)["WORKER_IMAGE"], "the Update ends on the rebuilt image")
}

func TestWorkerImage_AnUpdateOfAPoolOnTheImageThisReleaseRendersCommitsNoWorkerImageJob(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	image := workerImage(e)
	require.Equal(t, renders(e), e.Cloud.Snapshots[image].Labels[controlplane.KeyWorkerConfig],
		"an install labels its worker image with the configuration it renders")

	done := update(e, func() {})

	require.True(t, done, "the Update: %s", e.Observe().StatusDetail)
	for _, paths := range e.GitHub.Landed(e.Repo()) {
		for _, path := range paths {
			assert.False(t, workerimage.IsPath(path), "the Update committed worker image Job %s", path)
		}
	}
	assert.Equal(t, image, workerImage(e), "the pool keeps its image")
}

func TestWorkerImage_APoolTheOperatorScalesIsNotRebuiltInsideTheCluster(t *testing.T) {
	t.Parallel()
	e := settledCloudOnly(t)
	e.EnsureOrWait("the subscribe that carries the release")
	builtBy(e, renderedElsewhere)

	e.EnsureOrWait("a subscribe of the Update")

	assert.Empty(t, workerImageJobs(e), "a pool without an autoscaler builds no image inside its cluster")
	assert.Empty(t, e.ByRole(controlplane.RoleWorkerBuilder), "a pool without an autoscaler gets no worker builder")
}

func TestWorkerImage_ReadsUnknownWhileThePoolsImageIsBuiltForAnotherConfiguration(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	builtBy(e, renderedElsewhere)
	reportAMinuteOn(e)

	e.EnsureOrWait("the subscribe that commits the worker image Job")
	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "the observe while the worker image is rebuilt")
	assert.Contains(t, obs.StatusDetail, "worker image", "the observe names what it waits on")
	assert.Len(t, workerImageJobs(e), 1, "the cluster repository holds the Job that builds the image")
	assert.False(t, obs.Redrive, "no subscribe is asked for while the Job builds the image")
}

func TestWorkerImage_KeepsTheEarlierImageWhileAWorkerBootsItAndDeletesItOnceTheRetirerHasReplacedThatWorker(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	old := builtBy(e, renderedElsewhere)
	worker := orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), old)
	reportAMinuteOn(e)

	done := update(e, func() {})

	require.True(t, done, "the Update: %s", e.Observe().StatusDetail)
	assert.Contains(t, e.Cloud.Snapshots, old, "the earlier image stays while %s boots it", worker.Name)
	_, keeps := imagesNamed(e)
	assert.Equal(t, fmt.Sprint(workerImage(e)), keeps, "the retirer replaces %s, which boots another image", worker.Name)

	delete(e.Cloud.Servers, worker.ID)
	reportAMinuteOn(e)
	e.EnsureOrWait("a subscribe once the retirer replaced the worker")

	assert.NotContains(t, e.Cloud.Snapshots, old, "the earlier image goes once no worker boots it")
}

func TestWorkerImage_TheJobIsCommittedOnlyOnceEveryControlPlaneNodeRunsTheReleasesMachineConfiguration(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	old := builtBy(e, renderedElsewhere)
	e.Earlier = map[string]string{}
	for _, node := range e.ByRole(controlplane.RoleNode) {
		e.Earlier[node.Name] = earlierRelease
	}
	reportAMinuteOn(e)

	done := update(e, func() {
		if len(workerImageJobs(e)) > 0 {
			assert.Empty(t, e.Earlier, "the nodes on an earlier machine configuration while main holds the worker image Job")
			assert.Empty(t, rollouts(e), "the rollouts main holds beside the worker image Job")
		}
	})

	require.True(t, done, "the Update: %s", e.Observe().StatusDetail)
	assert.NotEqual(t, old, workerImage(e), "the pool boots a newly built image once the rollout ended")
	assert.Equal(t, renders(e), e.Cloud.Snapshots[workerImage(e)].Labels[controlplane.KeyWorkerConfig], "the new image's configuration")
}

func TestWorkerImage_TakesOutAJobWhoseBuilderIsGoneWithoutItsImageAndCommitsItAgainOnlyOnceArgoCDPrunesIt(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	old := builtBy(e, renderedElsewhere)
	reportAMinuteOn(e)
	e.EnsureOrWait("the subscribe that commits the worker image Job")
	require.Len(t, workerImageJobs(e), 1, "the Job main holds")
	passAMinute(e)
	builders := e.ByRole(controlplane.RoleWorkerBuilder)
	require.Len(t, builders, 1, "the builder the Job ordered")
	delete(e.Cloud.Servers, builders[0].ID)
	e.ReportNodes()
	e.EnsureOrWait("the subscribe that finds the builder gone")
	require.Empty(t, workerImageJobs(e), "the Job whose builder is gone without its image is taken out")

	e.EnsureOrWait("a subscribe while Argo CD still holds the Job")
	pruning := e.Observe()

	assert.Empty(t, workerImageJobs(e), "the Job stays out while Argo CD still holds the one that ran")
	assert.Contains(t, pruning.StatusDetail, "once Argo CD prunes", "the observe names what the Job waits on")
	assert.False(t, pruning.Redrive, "no subscribe is asked for while Argo CD still holds the Job")
	done := update(e, func() {})
	require.True(t, done, "the Update once Argo CD pruned the Job: %s", e.Observe().StatusDetail)
	assert.NotEqual(t, old, workerImage(e), "the Job that ran again built the image")
}

func TestWorkerImage_KeepsTheEarlierImageUntilArgoCDHasAppliedAnAutoscalerNamingTheNewOne(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	old := builtBy(e, renderedElsewhere)
	worker := orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), old)
	reportAMinuteOn(e)
	require.True(t, update(e, func() {}), "the Update: %s", e.Observe().StatusDetail)
	require.Contains(t, e.Cloud.Snapshots, old, "the earlier image while %s boots it", worker.Name)
	autoscaler := rollout.ApplicationPrefix + components.AutoscalerName
	e.AppRevision = map[string]string{autoscaler: "an earlier revision"}
	delete(e.Cloud.Servers, worker.ID)
	reportAMinuteOn(e)

	e.EnsureOrWait("a subscribe while Argo CD has not applied main's head to the autoscaler")

	assert.Contains(t, e.Cloud.Snapshots, old, "the earlier image while the autoscaler may still order it")
	e.AppRevision = nil
	reportAMinuteOn(e)
	e.EnsureOrWait("a subscribe once Argo CD applied main's head to the autoscaler")
	assert.NotContains(t, e.Cloud.Snapshots, old, "the earlier image once the autoscaler orders the new one")
}

func TestWorkerImage_DeletesTheEarlierImageOnceArgoCDAppliedAnAutoscalerNamingTheNewOneThoughMainMovedOnSince(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	old := builtBy(e, renderedElsewhere)
	worker := orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), old)
	reportAMinuteOn(e)
	require.True(t, update(e, func() {}), "the Update: %s", e.Observe().StatusDetail)
	applied := e.GitHub.Head(e.Repo())
	e.GitHub.Plant(e.Repo(), "notes/a-later-commit.txt", "a commit Argo CD has not synced yet\n")
	require.NotEqual(t, applied, e.GitHub.Head(e.Repo()), "main moved on")
	e.AppRevision = map[string]string{rollout.ApplicationPrefix + components.AutoscalerName: applied}
	delete(e.Cloud.Servers, worker.ID)
	reportAMinuteOn(e)

	e.EnsureOrWait("a subscribe once Argo CD applied an autoscaler naming the new image, behind main's head")

	assert.NotContains(t, e.Cloud.Snapshots, old, "the earlier image once the autoscaler orders the new one")
}

func TestWorkerImage_BuildsNoImageOfAConfigurationAnEarlierImageStillCarriesUntilNoWorkerBootsThatImage(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	earlier := workerImage(e)
	require.Equal(t, renders(e), e.Cloud.Snapshots[earlier].Labels[controlplane.KeyWorkerConfig], "the install's image")
	later := e.Cloud.NextID()
	labels := maps.Clone(e.Cloud.Snapshots[earlier].Labels)
	labels[controlplane.KeyWorkerConfig] = renderedElsewhere
	e.Cloud.Snapshots[later] = &controlplane.Snapshot{ID: later, Status: controlplane.SnapshotAvailable, Labels: labels,
		DiskGB: e.Cloud.Snapshots[earlier].DiskGB}
	worker := orderAsTheAutoscaler(e, e.Plane().Name("burst-cpx32-fsn1"), earlier)
	require.Equal(t, later, workerImage(e), "the pool boots the later image of another configuration")

	for range 3 {
		progressAMinute(e)
		e.EnsureOrWait("a subscribe while " + worker.Name + " boots the earlier image of the release's configuration")
		assert.Empty(t, workerImageJobs(e), "the worker image Job while %s boots an image of the release's configuration", worker.Name)
		assert.Empty(t, e.ByRole(controlplane.RoleWorkerBuilder), "the worker builders while %s boots an image of the release's configuration", worker.Name)
	}
	obs := e.Observe()
	assert.Equal(t, contract.Unknown, obs.State, "the observe while the pool boots an image of another configuration")
	assert.Contains(t, obs.StatusDetail, fmt.Sprint(earlier), "the observe names the earlier image the build waits on")

	delete(e.Cloud.Servers, worker.ID)
	done := update(e, func() {})

	require.True(t, done, "the Update once no worker boots the earlier image: %s", e.Observe().StatusDetail)
	current := workerImage(e)
	assert.Equal(t, renders(e), e.Cloud.Snapshots[current].Labels[controlplane.KeyWorkerConfig], "the image the pool boots")
	assert.NotContains(t, e.Cloud.Snapshots, earlier, "the earlier image of the release's configuration")
	assert.NotContains(t, e.Cloud.Snapshots, later, "the image of another configuration")
}

func TestWorkerImage_AJobThatOrdersNoBuilderIsRefusedNamingWhyAndThePoolKeepsItsImage(t *testing.T) {
	t.Parallel()
	e := settledAutoscaled(t)
	old := builtBy(e, renderedElsewhere)
	refusal := "worker-image: the control plane's configuration is incomplete: it holds no discovery identity"
	e.WorkerImageRefuses = refusal
	reportAMinuteOn(e)
	e.EnsureOrWait("the subscribe that commits the worker image Job")
	progressAMinute(e)

	err := e.Ensure()
	obs := e.Observe()

	refused := refusedAs(t, err, "worker-image-build-failed")
	assert.Contains(t, refused.Detail, refusal, "the refusal names the Job's failure, as its failed pod left it")
	assert.NotContains(t, refused.Detail, "unsubscribe", "the pool runs on, so no new subscription is asked for")
	assert.Equal(t, contract.Unknown, obs.State, "the observe once the Job failed")
	assert.Contains(t, obs.StatusDetail, refusal, "the observe names the Job's failure")
	assert.False(t, obs.Redrive, "no subscribe is asked for, since a retry renders the same refusal")
	assert.Equal(t, old, workerImage(e), "the pool keeps booting the earlier image")
	boots, keeps := imagesNamed(e)
	assert.Equal(t, fmt.Sprint(old), boots, "the image the autoscaler boots")
	assert.Equal(t, fmt.Sprint(old), keeps, "the image the retirer keeps")
	assert.Empty(t, e.ByRole(controlplane.RoleWorkerBuilder), "no worker builder stands")
}
