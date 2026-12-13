package robotcluster_test

// A cluster bound to a backup bucket commits the hourly snapshot Jobs, each leasing the bucket's key for its own run.

import (
	"maps"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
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

var snapshotCronJobs = map[string]string{components.EtcdSnapshotJob: "etcd", components.OpenBaoSnapshotJob: "openbao"}

// snapshotTarget is where a snapshot CronJob saves to, as its container's environment names it.
func snapshotTarget(e *robotclustertest.Env, name string) map[string]string {
	e.T.Helper()
	job := e.Argo.Object(testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: components.SnapshotNamespace, Name: name})
	require.NotNil(e.T, job, "Argo CD holds no CronJob %s", name)
	env := testutil.ContainerEnv(e.T, testutil.Field(e.T, job, "spec", "jobTemplate", "spec", "template", "spec", "containers", "0"))
	return map[string]string{
		"bucket": env["MITSTACK_BUCKET"], "bucketRegion": env["MITSTACK_BUCKET_REGION"], "bucketEndpoint": env["MITSTACK_BUCKET_ENDPOINT"],
		"prefix": env["MITSTACK_SNAPSHOT_PREFIX"],
	}
}

func assertNoSnapshotJob(e *robotclustertest.Env, when string) {
	e.T.Helper()
	for path := range e.GitHub.RepoFiles(e.Repo()) {
		assert.False(e.T, strings.HasPrefix(path, "components/snapshots/"), "the cluster repository holds the snapshot file %s %s", path, when)
	}
	for name := range snapshotCronJobs {
		assert.Nil(e.T, e.Argo.Object(testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: components.SnapshotNamespace, Name: name}),
			"Argo CD holds the snapshot CronJob %s %s", name, when)
	}
}

func TestSubscribe_AHostingClusterBoundToABackupBucketRendersTheEtcdAndOpenBaoSnapshotCronJobsUnderItsRepositoryAndCommitsNoKeyOfTheBucket(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, hostsPlatform(t), bindBucket)

	obs := presentThroughHooks(t, e)

	assert.Equal(t, contract.Present, obs.State, "the cluster: %s", obs.StatusDetail)
	assert.Contains(t, e.GitHub.RepoFiles(e.Repo()), snapshotsFile)
	for name, of := range snapshotCronJobs {
		want := maps.Clone(e.Bindings[backupBucket])
		want["prefix"] = of + "/" + hel1Sub + "/"
		assert.Equal(t, want, snapshotTarget(e, name), "where the CronJob %s saves its snapshots", name)
	}
	for path, content := range e.GitHub.RepoFiles(e.Repo()) {
		for item, key := range e.BoundSecrets[backupBucket] {
			assert.NotContains(t, content, key, "the cluster repository's %s holds the bucket's %s in the clear", path, item)
		}
	}
}

func TestUpgrade_AHostingClusterOfTheReleaseBeforeBoundToABackupBucketTakesTheSnapshotCronJobsAndRebuildsNothingButItsGateways(t *testing.T) {
	t.Parallel()
	e := builtEarlier(t, hostingOnHel1(t))
	bindBucket(e)
	for name := range snapshotCronJobs {
		require.Nil(t, e.Argo.Object(testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: components.SnapshotNamespace, Name: name}),
			"the cluster of the release before runs the snapshot CronJob %s", name)
	}
	cloud, creates, robotWrites := e.Cloud.Resources(), len(e.Cloud.ServerSpecs), len(e.Robot.Writes())
	old := gatewayServerIDs(e)

	e.SettledUpgrade()

	for name, of := range snapshotCronJobs {
		assert.Equal(t, of+"/"+hel1Sub+"/", snapshotTarget(e, name)["prefix"], "where the CronJob %s saves its snapshots", name)
	}
	assert.Equal(t, withoutResources(cloud, old), withoutResources(e.Cloud.Resources(), gatewayServerIDs(e)), "every Cloud resource but the gateways after the upgrade")
	for _, loc := range controlplane.Locations {
		assert.NotContains(t, old, gatewayIn(e, loc).ID, "the gateway in %s after the upgrade", loc)
	}
	assert.Equal(t, creates+len(controlplane.Locations), len(e.Cloud.ServerSpecs), "servers the upgrade created, one gateway per location")
	assert.Equal(t, robotWrites, len(e.Robot.Writes()), "Robot writes the upgrade made")
}

func TestUpgrade_AClusterOfTheReleaseBeforeThatHostsNoPlatformUpgradesWithNothingBoundAndCommitsNoSnapshotJob(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]robotclustertest.Option{
		"hostsPlatform false":    {withParam(robotcluster.ParamHostsPlatform, "false")},
		"hostsPlatform left out": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := builtEarlier(t, subscribedOnHel1(t, opts...))
			assertNoSnapshotJob(e, "after the subscribe")

			e.SettledUpgrade()

			_, sent := e.Desired().Params[robotcluster.ParamHostsPlatform]
			require.Equal(t, opts != nil, sent, "whether the requests sent hostsPlatform")
			require.Empty(t, e.Desired().Bindings, "the requirements the requests bound")
			assertNoSnapshotJob(e, "after the upgrade")
		})
	}
}
