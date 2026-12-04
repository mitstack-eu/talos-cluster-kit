package robotcluster_test

// A cluster bound to a backup bucket commits the hourly snapshot Jobs, each leasing the bucket's key for its own run.

import (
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
	noSnapshotBucket = "the cluster hosts the platform and no snapshot bucket is bound, so it saves no etcd or OpenBao snapshot"
	backupBucket     = "scaleway.backup-bucket"
	bucketAccessKey  = "SCWACCESSKEY0123456"
	bucketSecretKey  = "bucket-secret-value"
)

var snapshotsFile = rollout.ComponentFile(components.SnapshotsName)

// bindBucket binds the backup bucket's outputs and, as the engine hands every binding's secrets over, its key.
func bindBucket(e *robotclustertest.Env) {
	e.Bindings = map[string]map[string]string{backupBucket: {
		"bucket": "mitstack-backups", "bucketRegion": "fr-par", "bucketEndpoint": "https://s3.fr-par.scw.cloud"}}
	e.BoundSecrets = map[string]map[string]string{backupBucket: {"accessKey": bucketAccessKey, "secretKey": bucketSecretKey}}
}

func TestSnapshots_AClusterHostingThePlatformThatBindsABackupBucketCommitsBothJobsLeasingTheKeyFromTheBucketsRequirementAndNoKey(t *testing.T) {
	t.Parallel()
	e := hostingCluster(t)
	bindBucket(e)

	e.EnsureOrWait("the subscribe that binds a backup bucket")

	files := e.GitHub.RepoFiles(e.Repo())
	require.Contains(t, files, snapshotsFile, "the release carries the snapshots component")
	docs := testutil.Documents(t, []byte(files[snapshotsFile]))
	var cronJobs []string
	for _, c := range testutil.Kind(docs, "CronJob") {
		cronJobs = append(cronJobs, testutil.Field(t, c, "metadata", "name").(string))
		pod := testutil.Field(t, c, "spec", "jobTemplate", "spec", "template", "spec")
		env := testutil.ContainerEnv(t, testutil.Field(t, pod, "containers", "0"))
		assert.Equal(t, "mitstack-backups", env["MITSTACK_BUCKET"])
		assert.Equal(t, "https://s3.fr-par.scw.cloud", env["MITSTACK_BUCKET_ENDPOINT"])
		assert.Regexp(t, `^(etcd|openbao)/`+rolloutSub+`/$`, env["MITSTACK_SNAPSHOT_PREFIX"], "each Job's prefix names the cluster's subscription")
		lease := testutil.ContainerEnv(t, testutil.Field(t, pod, "initContainers", "0"))
		assert.Equal(t, backupBucket, lease["LEASE_RESOURCE"], "each Job leases the key from the requirement that binds the bucket")
		assert.Equal(t, robotcluster.PlatformURL, lease["PLATFORM_URL"])
	}
	assert.ElementsMatch(t, []string{components.EtcdSnapshotJob, components.OpenBaoSnapshotJob}, cronJobs, "a cluster that runs OpenBao saves both")
	assert.Empty(t, testutil.Kind(docs, "SealedSecret"), "no sealed key reaches the cluster")
	for path, content := range files {
		for _, key := range []string{bucketAccessKey, bucketSecretKey} {
			assert.NotContains(t, content, key, "the cluster repository's %s holds the bucket's key", path)
		}
	}
	committed, landed := files[snapshotsFile], len(e.GitHub.Landed(e.Repo()))

	e.EnsureOrWait("the subscribe again")

	assert.Equal(t, committed, e.GitHub.RepoFiles(e.Repo())[snapshotsFile], "the snapshots stay as committed")
	assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "a subscribe that changes nothing commits nothing")
}

func TestSnapshots_RefusesABackupBucketTheClusterCannotUse(t *testing.T) {
	t.Parallel()
	// The rows share one standing cluster.
	e := hostingCluster(t)
	for name, tc := range map[string]struct {
		change func(e *robotclustertest.Env)
		says   string
	}{
		"a bucket whose endpoint is no HTTPS address": {
			change: func(e *robotclustertest.Env) {
				e.Bindings[backupBucket]["bucketEndpoint"] = "http://s3.fr-par.scw.cloud"
			}, says: "bucketEndpoint"},
	} {
		t.Run(name, func(t *testing.T) {
			writes, landed := e.Cloud.Writes(), len(e.GitHub.Landed(e.Repo()))
			bindBucket(e)
			if tc.change != nil {
				tc.change(e)
			}

			err := e.Ensure()

			var refused *handler.Refused
			require.ErrorAs(t, err, &refused, "the subscribe that binds the bucket")
			assert.Equal(t, "backup-bucket-binding", refused.Class, "the class of the refusal: %v", err)
			assert.Contains(t, err.Error(), tc.says, "the refusal says why the cluster cannot use the bucket")
			assert.Contains(t, err.Error(), backupBucket, "the refusal names the requirement")
			assert.NotContains(t, err.Error(), bucketSecretKey)
			assert.Equal(t, writes, e.Cloud.Writes(), "a refused subscribe changes nothing in Hetzner Cloud")
			assert.NotContains(t, e.GitHub.RepoFiles(e.Repo()), snapshotsFile, "a refused subscribe commits no snapshot Job and no lease")
			assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "a refused subscribe commits nothing")
		})
	}
}

// The engine binds an optional bucket whenever one resource meets it, so a cluster that hosts no platform may hold one.
func TestSnapshots_AClusterThatHostsNoPlatformIgnoresABoundBackupBucketAndCommitsNoSnapshotJob(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	bindBucket(e)
	landed := len(e.GitHub.Landed(e.Repo()))

	e.EnsureOrWait("the subscribe that binds a backup bucket to a cluster that hosts no platform")

	assert.NotContains(t, e.GitHub.RepoFiles(e.Repo()), snapshotsFile, "a cluster that hosts no platform takes no snapshot Job")
	assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "the bound bucket commits nothing")
}

func TestSnapshots_AHostingClusterWithNoBackupBucketBoundReadsUnhealthyNamingTheRequirementToBind(t *testing.T) {
	t.Parallel()
	e := hostingCluster(t)

	obs := e.Observe()

	require.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	require.NotNil(t, obs.Unhealthy, "the cluster's health: %s", obs.StatusDetail)
	assert.Equal(t, noSnapshotBucket, obs.Unhealthy.Cause, "the cause the catalogue lists, word for word")
	assert.Contains(t, obs.Unhealthy.Detail, backupBucket, "the cluster names the requirement to bind")
}

func TestSnapshots_AClusterThatHostsNoPlatformOrHoldsABackupBucketReadsNoSnapshotBucketMissing(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]robotclustertest.Option{
		"a cluster that hosts no platform":             nil,
		"a hosting cluster with a backup bucket bound": {hostsPlatform(t), bindBucket},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			obs := standingCluster(t, opts...).Observe()

			if obs.Unhealthy != nil {
				assert.NotEqual(t, noSnapshotBucket, obs.Unhealthy.Cause, "the health: %s", obs.Unhealthy.Detail)
			}
		})
	}
}
