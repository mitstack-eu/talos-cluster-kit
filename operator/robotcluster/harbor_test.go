package robotcluster_test

// A block switches Harbor on through its Config, and the kit reads Harbor's bucket from the requirement it names.

import (
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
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
	var keyJob map[string]any
	for _, c := range testutil.Kind(testutil.Documents(t, []byte(files[harborFile])), "CronJob") {
		if testutil.Field(t, c, "metadata", "name") == components.HarborBucketKeyJob {
			keyJob = c
		}
	}
	require.NotNil(t, keyJob, "Harbor's key Job")
	pod := testutil.Field(t, keyJob, "spec", "jobTemplate", "spec", "template", "spec")
	assert.Equal(t, harborBucket, testutil.ContainerEnv(t, testutil.Field(t, pod, "initContainers", "0"))["LEASE_RESOURCE"],
		"the key Job leases the key from the requirement that binds Harbor's bucket")
	assert.NotContains(t, files, snapshotsFile, "Harbor's bucket is no snapshots' bucket")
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
