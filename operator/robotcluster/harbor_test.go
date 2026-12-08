package robotcluster_test

// A block switches Harbor on through its Config, and the kit reads Harbor's bucket from the requirement it names.

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/reqcache"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	harborBucket   = "harbor-bucket"
	registry       = "registry"
	noHarborBucket = "Harbor is switched on and no Harbor bucket is bound, so Harbor has nowhere to store its images"
)

var harborFile = rollout.ComponentFile(components.HarborName)

// switchHarbor has the block name request for every request.
func switchHarbor(request *robotcluster.HarborRequest) robotclustertest.Option {
	return func(e *robotclustertest.Env) {
		e.Config.Harbor = func(contract.Desired) (*robotcluster.HarborRequest, error) { return request, nil }
	}
}

// harborOn has the block switch Harbor on at registry.example.com, its bucket the binding of the harbor-bucket requirement.
var harborOn = switchHarbor(&robotcluster.HarborRequest{Host: "registry.example.com", Requirement: harborBucket})

// bindHarborBucket binds Harbor's own bucket, beside any other binding.
func bindHarborBucket(e *robotclustertest.Env) {
	if e.Bindings == nil {
		e.Bindings = map[string]map[string]string{}
	}
	e.Bindings[harborBucket] = map[string]string{
		"bucket": "registry-layers", "bucketRegion": "nl-ams", "bucketEndpoint": "https://s3.nl-ams.example.com"}
}

// offerRegistry has the block declare Harbor's registry under the name registry.
func offerRegistry(e *robotclustertest.Env) { e.Config.Registry = registry }

// countNodeReports counts each read of the node reports the cluster makes.
func countNodeReports(reads *atomic.Int64) robotclustertest.Option {
	return func(e *robotclustertest.Env) {
		read := e.Config.NodeReports
		e.Config.NodeReports = func(ctx context.Context, d contract.Desired, sub string) ([]observe.NodeReport, error) {
			reads.Add(1)
			return read(ctx, d, sub)
		}
	}
}

// observeRegistry reads Harbor's registry through the observer the kit serves for it, failing the test on an error.
func observeRegistry(t *testing.T, ctx context.Context, e *robotclustertest.Env) contract.Observation {
	t.Helper()
	observer, served := e.Cluster.Observers()[registry]
	require.True(t, served, "the kit serves an observer for the registry the block declares")
	obs, err := observer.ObserveResource(ctx, contract.ResourceRef{Name: registry, Type: robotcluster.TypeContainerRegistry, Desired: e.Desired()})
	require.NoError(t, err, "the registry's observe")
	return obs
}

// harborJobPod is the pod spec of the CronJob named job in Harbor's committed file.
func harborJobPod(t *testing.T, file, job string) any {
	t.Helper()
	for _, c := range testutil.Kind(testutil.Documents(t, []byte(file)), "CronJob") {
		if testutil.Field(t, c, "metadata", "name") == job {
			return testutil.Field(t, c, "spec", "jobTemplate", "spec", "template", "spec")
		}
	}
	t.Fatalf("Harbor's file holds no CronJob %s", job)
	return nil
}

// plainHTTPEndpoint has Harbor's bucket served over plain HTTP.
func plainHTTPEndpoint(e *robotclustertest.Env) {
	e.Bindings[harborBucket]["bucketEndpoint"] = "http://s3.nl-ams.example.com"
}

func TestHarbor_ThePlaneRunsTheHarborTheBlockSwitchesOnFromTheBucketItsRequirementBindsAndNoneWithoutTheSwitch(t *testing.T) {
	t.Parallel()
	on := newCluster(t, hostsPlatform(t), harborOn, bindHarborBucket)
	noSwitch := newCluster(t, hostsPlatform(t), bindHarborBucket)
	switchedOff := newCluster(t, hostsPlatform(t), switchHarbor(nil), bindHarborBucket)

	assert.Equal(t, &components.HarborInputs{Host: "registry.example.com", Bucket: "registry-layers", Region: "nl-ams",
		Endpoint: "https://s3.nl-ams.example.com", LeaseResource: harborBucket}, on.Plane().Harbor)
	assert.Nil(t, noSwitch.Plane().Harbor, "a block with no switch runs no Harbor")
	assert.Nil(t, switchedOff.Plane().Harbor, "a switch that names no Harbor runs none")
}

func TestHarbor_AHostingClusterTheBlockSwitchesHarborOnForCommitsHarborStoringLayersInItsBucketAndLeasingTheKeyFromItsRequirement(t *testing.T) {
	t.Parallel()
	e := standingCluster(t, hostsPlatform(t), harborOn, bindHarborBucket)

	files := e.GitHub.RepoFiles(e.Repo())
	require.Contains(t, files, harborFile, "the release carries Harbor")
	assert.Contains(t, files[harborFile], "registry-layers", "Harbor stores its layers in the bucket its requirement binds")
	assert.Contains(t, files[harborFile], "https://s3.nl-ams.example.com")
	pod := harborJobPod(t, files[harborFile], components.HarborBucketKeyJob)
	assert.Equal(t, harborBucket, testutil.ContainerEnv(t, testutil.Field(t, pod, "initContainers", "0"))["LEASE_RESOURCE"],
		"the key Job leases the key from the requirement that binds Harbor's bucket")
	assert.NotContains(t, files, snapshotsFile, "Harbor's bucket is no snapshots' bucket")
	for _, c := range e.Created {
		assert.NotEqual(t, robotcluster.TypeContainerRegistry, c.Type, "a block that declares no registry gets none reported: %v", c)
	}
}

// A signer entry in the Harbor the block switches on is read with that Harbor's pull Secret, and the same entry is
// refused while Harbor is off or its bucket unbound, the unbound refusal before any change.
func TestHarbor_AClusterTheBlockSwitchesHarborOnForTakesASignerInThatHarborAndRefusesItWhileHarborIsOffOrItsBucketUnbound(t *testing.T) {
	t.Parallel()
	withSigner := robotclustertest.WithParams(map[string]string{robotcluster.ParamSigners: "registry.example.com/shop/api|" +
		"https://token.actions.githubusercontent.com|https://github.com/acme/shop/.github/workflows/build.yml@refs/heads/main|harbor/harbor-pull-account"})

	on := standingCluster(t, hostsPlatform(t), harborOn, bindHarborBucket, withSigner)
	off := newCluster(t, hostsPlatform(t), bindHarborBucket, withSigner).Ensure()
	unboundCluster := newCluster(t, hostsPlatform(t), harborOn, bindBucket, withSigner)
	unbound := unboundCluster.Ensure()

	assert.Contains(t, on.GitHub.RepoFiles(on.Repo())[rollout.ComponentFile(components.SignaturePolicyName)], `glob: "registry.example.com/shop/api@*"`,
		"the signature policy the cluster running Harbor commits judges the images of the Harbor signer")
	assert.ErrorContains(t, off, "a registry the kit holds no hosts for", "the subscribe of a cluster with Harbor off")
	var refused *handler.Refused
	require.ErrorAs(t, unbound, &refused, "the subscribe of a cluster with Harbor on and its bucket unbound")
	assert.Contains(t, refused.Detail, harborBucket, "the refusal names the requirement that binds Harbor's bucket")
	assert.Empty(t, unboundCluster.Cloud.Writes(), "the refusal comes before any change")
}

func TestHarbor_AClusterTheBlockSwitchesHarborOnForWithNoBucketBoundRunsNoHarborAndReadsUnhealthyNamingTheRequirement(t *testing.T) {
	t.Parallel()
	e := standingCluster(t, hostsPlatform(t), harborOn, bindBucket)

	assert.NotContains(t, e.GitHub.RepoFiles(e.Repo()), harborFile, "Harbor has no bucket to store its layers in")
	obs := e.Observe()
	require.NotNil(t, obs.Unhealthy, "the cluster's health: %s", obs.StatusDetail)
	assert.Equal(t, noHarborBucket, obs.Unhealthy.Cause, "the cause the catalogue lists, word for word")
	assert.Contains(t, obs.Unhealthy.Detail, harborBucket, "the cluster names the requirement to bind")
	assert.NotContains(t, obs.Unhealthy.Detail, backupBucket, "the snapshots' bucket is bound")
}

func TestHarbor_AHostingClusterMissingBothBucketsNamesTheSnapshotsBucketFirstAndThenHarbors(t *testing.T) {
	t.Parallel()
	e := standingCluster(t, hostsPlatform(t), harborOn)

	obs := e.Observe()

	require.NotNil(t, obs.Unhealthy, "the cluster's health: %s", obs.StatusDetail)
	assert.Equal(t, noSnapshotBucket, obs.Unhealthy.Cause, "the snapshots come first")
	snapshots, harbor := strings.Index(obs.Unhealthy.Detail, backupBucket), strings.Index(obs.Unhealthy.Detail, harborBucket)
	require.GreaterOrEqual(t, snapshots, 0, "the detail names the snapshots' requirement: %s", obs.Unhealthy.Detail)
	assert.Greater(t, harbor, snapshots, "the detail names Harbor's requirement after the snapshots': %s", obs.Unhealthy.Detail)
	assert.Contains(t, obs.Unhealthy.Detail, noHarborBucket, "the detail names Harbor's cause as the catalogue lists it")
}

func TestHarbor_RefusesAHarborTheClusterCannotRun(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		opts        []robotclustertest.Option
		class, says string
	}{
		"a bucket whose endpoint is no HTTPS address": {opts: []robotclustertest.Option{hostsPlatform(t), harborOn, bindHarborBucket, plainHTTPEndpoint},
			class: "harbor-bucket-binding", says: "bucketEndpoint"},
		"a host that is no DNS name": {opts: []robotclustertest.Option{hostsPlatform(t), bindHarborBucket,
			switchHarbor(&robotcluster.HarborRequest{Host: "registry_example", Requirement: harborBucket})},
			class: "harbor-request", says: "registry_example"},
		"a cluster that hosts no platform, whose set runs no ingress for Harbor": {opts: []robotclustertest.Option{harborOn, bindHarborBucket},
			class: "harbor-request", says: "hosts the platform"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newCluster(t, tc.opts...)

			err := e.Ensure()

			var refused *handler.Refused
			require.ErrorAs(t, err, &refused, "the subscribe that switches Harbor on")
			assert.Equal(t, tc.class, refused.Class, "the class of the refusal: %v", err)
			assert.Contains(t, err.Error(), tc.says, "the refusal says why the cluster cannot run Harbor")
			assert.Contains(t, err.Error(), harborBucket, "the refusal names Harbor's requirement")
			assert.Zero(t, e.Cloud.Writes(), "a refused subscribe changes nothing in Hetzner Cloud")
		})
	}
}

func TestHarbor_TheKitServesARegistryObserverOnlyForABlockThatDeclaresTheRegistry(t *testing.T) {
	t.Parallel()
	undeclared := newCluster(t).Cluster.Observers()

	declared := newCluster(t, offerRegistry).Cluster.Observers()

	assert.NotContains(t, undeclared, registry, "the observers of a block that declares no registry")
	assert.Contains(t, declared, registry, "the observers of a block that declares the registry")
	assert.Len(t, declared, len(undeclared)+1, "the registry's is the one observer the declaration adds")
}

func TestHarbor_AClusterWithHarborOffReportsNoRegistryAndReadsItAbsent(t *testing.T) {
	t.Parallel()
	e := standingCluster(t, hostsPlatform(t), bindBucket, offerRegistry)

	obs := observeRegistry(t, context.Background(), e)

	for _, c := range e.Created {
		assert.NotEqual(t, registry, c.Name, "a resource the subscribe of a cluster with Harbor off reports: %v", c)
	}
	assert.Equal(t, contract.Absent, obs.State, obs.StatusDetail)
	assert.Empty(t, obs.Outputs, "a registry Harbor does not run gives no output")
}

func TestHarbor_AClusterRunningHarborReportsItsRegistryAndReadsItPresentWithItsHostAndPullSecret(t *testing.T) {
	t.Parallel()
	e := standingCluster(t, hostsPlatform(t), harborOn, bindHarborBucket, offerRegistry)

	obs := observeRegistry(t, context.Background(), e)

	assert.Contains(t, e.Created, contract.CreatedResource{Name: registry, Type: robotcluster.TypeContainerRegistry,
		Identity: map[string]string{"subscriptionId": e.Sub}}, "the registry the subscribe reports")
	pullJob := harborJobPod(t, e.GitHub.RepoFiles(e.Repo())[harborFile], components.HarborPullAccountJob)
	pullSecret := testutil.ContainerEnv(t, testutil.Field(t, pullJob, "containers", "0"))["MITSTACK_PULL_SECRET"]
	require.Equal(t, "harbor-pull-account", pullSecret, "the Secret Harbor's pull-account Job writes")
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, map[string]string{"registryHost": "registry.example.com", "pullSecret": pullSecret}, obs.Outputs,
		"the registry's outputs")
}

// A new cluster with Harbor on and one listed repository: the registry names how a run logs in, where, and the project
// the repository pushes to, and the committed OpenBao runs the engine and the setup Job writes the repository's roles.
func TestHarbor_AClusterListingAPushingRepositoryReportsTheOpenBaoLoginAndItsPushPathAndCommitsOpenBaoRunningTheEngine(t *testing.T) {
	t.Parallel()
	pusher := components.HarborPusher{Repository: "123456789", Project: "shop"}
	pushersOn := switchHarbor(&robotcluster.HarborRequest{Host: "registry.example.com", Requirement: harborBucket,
		Pushers: []components.HarborPusher{pusher}})
	e := standingCluster(t, hostsPlatform(t), pushersOn, bindHarborBucket, offerRegistry)

	obs := observeRegistry(t, context.Background(), e)

	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, map[string]string{"registryHost": "registry.example.com", "pullSecret": components.HarborPullSecret,
		"loginMethod": "openbao-jwt", "loginAddress": "https://registry.example.com", "pushPaths": `{"123456789":"shop"}`},
		obs.Outputs, "the registry's outputs")
	files := e.GitHub.RepoFiles(e.Repo())
	members := testutil.Named(t, testutil.Documents(t, []byte(files[rollout.ComponentFile("openbao")])), "StatefulSet", "openbao")
	testutil.Item(t, testutil.Field(t, members, "spec", "template", "spec"), "harbor-engine", "initContainers")
	setup := testutil.Named(t, testutil.Documents(t, []byte(files[rollout.ComponentFile(components.OpenBaoSetupName)])), "CronJob",
		components.OpenBaoSetupName)
	env := testutil.ContainerEnv(t, testutil.Field(t, setup, "spec", "jobTemplate", "spec", "template", "spec", "containers", "0"))
	assert.JSONEq(t, `[{"repository":"123456789","project":"shop"}]`, env["MITSTACK_HARBOR_PUSHERS"], "the repositories the setup Job writes roles for")
}

// A cluster listing two repositories under two projects: the registry's pushPaths maps each repository's id to its own
// project, so a pipeline reads where to push from the cluster alone.
func TestHarbor_AClusterListingTwoRepositoriesUnderTwoProjectsReportsEachRepositorysOwnProjectInPushPaths(t *testing.T) {
	t.Parallel()
	pushersOn := switchHarbor(&robotcluster.HarborRequest{Host: "registry.example.com", Requirement: harborBucket,
		Pushers: []components.HarborPusher{{Repository: "123456789", Project: "shop"}, {Repository: "987654321", Project: "shop.tools"}}})
	e := standingCluster(t, hostsPlatform(t), pushersOn, bindHarborBucket, offerRegistry)

	obs := observeRegistry(t, context.Background(), e)

	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.JSONEq(t, `{"123456789":"shop","987654321":"shop.tools"}`, obs.Outputs["pushPaths"],
		"the Harbor project each listed repository pushes to")
}

func TestHarbor_TheRegistryReadsPresentOnlyWhileHarborsObjectsStand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := newCluster(t, hostsPlatform(t), harborOn, bindHarborBucket, offerRegistry)
	unbuilt := observeRegistry(t, ctx, e)
	settled, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", settled.StatusDetail)
	standing := observeRegistry(t, ctx, e)
	harborApplication := rollout.ApplicationPrefix + components.HarborName
	e.Argo.Drift(harborApplication)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	drifted := observeRegistry(t, ctx, e)

	assert.Equal(t, contract.Absent, unbuilt.State, "before the first subscribe: %s", unbuilt.StatusDetail)
	assert.Equal(t, contract.Present, standing.State, "once the cluster stands: %s", standing.StatusDetail)
	assert.Equal(t, contract.Unknown, drifted.State, "once an object of Harbor's drifts: %s", drifted.StatusDetail)
	assert.Contains(t, drifted.StatusDetail, harborApplication, "the registry names the Application whose objects do not stand")
	assert.Empty(t, drifted.Outputs, "a registry whose objects do not stand gives no output")
}

func TestHarbor_OneValidateReadsTheNodeReportsOnceForTheClusterAndItsRegistry(t *testing.T) {
	t.Parallel()
	var reads atomic.Int64
	e := standingCluster(t, hostsPlatform(t), harborOn, bindHarborBucket, offerRegistry, countNodeReports(&reads))
	ctx := reqcache.Snapshot(context.Background())
	_, err := e.Cluster.Observers()[robotcluster.ResourceCluster].ObserveResource(ctx,
		contract.ResourceRef{Name: robotcluster.ResourceCluster, Type: robotcluster.ResourceCluster, Desired: e.Desired()})
	require.NoError(t, err, "the cluster's observe")
	afterCluster := reads.Load()

	obs := observeRegistry(t, ctx, e)

	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, afterCluster, reads.Load(), "the node report reads after the registry's observe in the validate that read the cluster")
}
