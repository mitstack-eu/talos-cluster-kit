package robotcluster_test

// A cluster bound to a backup bucket commits the hourly snapshot Jobs with the bucket's key sealed to its Sealed Secrets.

import (
	"testing"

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
	backupBucket          = "scaleway.backup-bucket"
	bucketAccessKey       = "SCWACCESSKEY0123456"
	bucketSecretKey       = "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"
	bucketSecondAccessKey = "SCWACCESSKEY6543210"
)

var snapshotsFile = rollout.ComponentsDir + "/" + components.SnapshotsName + "/manifest.yaml"

func bindBucket(e *robotclustertest.Env, accessKey string) {
	e.Bindings = map[string]map[string]string{backupBucket: {
		"bucket": "mitstack-backups", "bucketRegion": "fr-par", "bucketEndpoint": "https://s3.fr-par.scw.cloud"}}
	e.BoundSecrets = map[string]map[string]string{backupBucket: {"accessKey": accessKey, "secretKey": bucketSecretKey}}
}

// openedBucketKey opens the access and secret key of the committed snapshots with the cluster's Sealed Secrets key,
// which the install committed encrypted to the recipient.
func openedBucketKey(t *testing.T, files map[string]string) (string, string) {
	t.Helper()
	keyPEM := testutil.RecipientDecryptions(t, files[robotcluster.SealedSecretsKeyFile])
	require.Len(t, keyPEM, 1, "the Sealed Secrets key the install committed")
	sealed := testutil.Named(t, testutil.Documents(t, []byte(files[snapshotsFile])), "SealedSecret", components.SnapshotSecret)
	var opened []string
	for _, item := range []string{"accessKey", "secretKey"} {
		value, err := components.Open([]byte(keyPEM[0]), components.SnapshotNamespace, components.SnapshotSecret,
			testutil.Field(t, sealed, "spec", "encryptedData", item).(string))
		require.NoError(t, err, "the cluster's Sealed Secrets opens the %s", item)
		opened = append(opened, string(value))
	}
	return opened[0], opened[1]
}

func TestSnapshots_AClusterHostingThePlatformThatBindsABackupBucketCommitsBothSnapshotJobsWithTheKeySealedToItsSealedSecrets(t *testing.T) {
	e := hostingCluster(t)
	bindBucket(e, bucketAccessKey)

	e.EnsureOrWait("the subscribe that binds a backup bucket")

	files := e.GitHub.RepoFiles(e.Repo())
	require.Contains(t, files, snapshotsFile, "the release carries the snapshots component")
	docs := testutil.Documents(t, []byte(files[snapshotsFile]))
	var cronJobs []string
	for _, c := range testutil.Kind(docs, "CronJob") {
		cronJobs = append(cronJobs, testutil.Field(t, c, "metadata", "name").(string))
		env := testutil.ContainerEnv(t, testutil.Field(t, c, "spec", "jobTemplate", "spec", "template", "spec", "containers", "0"))
		assert.Equal(t, "mitstack-backups", env["MITSTACK_BUCKET"])
		assert.Equal(t, "https://s3.fr-par.scw.cloud", env["MITSTACK_BUCKET_ENDPOINT"])
		assert.Regexp(t, `^(etcd|openbao)/`+rolloutSub+`/$`, env["MITSTACK_SNAPSHOT_PREFIX"], "each Job's prefix names the cluster's subscription")
	}
	assert.ElementsMatch(t, []string{components.EtcdSnapshotJob, components.OpenBaoSnapshotJob}, cronJobs, "a cluster that runs OpenBao saves both")
	access, secret := openedBucketKey(t, files)
	assert.Equal(t, bucketAccessKey, access)
	assert.Equal(t, bucketSecretKey, secret)
	for path, content := range files {
		assert.NotContains(t, content, bucketSecretKey, "the cluster repository's %s holds the bucket's plain secret key", path)
	}
}

func TestSnapshots_ASubscribeAgainWithTheSameKeyCommitsNoChangeAndANewKeySealsItAgain(t *testing.T) {
	e := hostingCluster(t)
	bindBucket(e, bucketAccessKey)
	e.EnsureOrWait("the subscribe that binds a backup bucket")
	committed := e.GitHub.RepoFiles(e.Repo())[snapshotsFile]
	require.NotEmpty(t, committed, "the release carries the snapshots component")
	landed := len(e.GitHub.Landed(e.Repo()))

	e.EnsureOrWait("the subscribe again with the same key")

	assert.Equal(t, committed, e.GitHub.RepoFiles(e.Repo())[snapshotsFile], "the sealed key a release holds stays while the key does")
	assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "a subscribe that changes nothing commits nothing")
	bindBucket(e, bucketSecondAccessKey)
	e.EnsureOrWait("the subscribe with the bucket's new key")
	files := e.GitHub.RepoFiles(e.Repo())
	assert.NotEqual(t, committed, files[snapshotsFile], "a new key is sealed again")
	access, _ := openedBucketKey(t, files)
	assert.Equal(t, bucketSecondAccessKey, access)
}

func TestSnapshots_RefusesABackupBucketTheClusterCannotUse(t *testing.T) {
	for name, tc := range map[string]struct {
		hosting bool
		change  func(e *robotclustertest.Env)
		says    string
	}{
		"a bucket bound to a cluster that hosts no platform, whose key no Sealed Secrets could open": {
			says: "only a cluster that hosts the platform"},
		"a bucket whose key the request does not hand over": {hosting: true,
			change: func(e *robotclustertest.Env) { delete(e.BoundSecrets[backupBucket], "secretKey") }, says: "secretKey"},
		"a bucket whose key holds a character the snapshot Job cannot sign with": {hosting: true,
			change: func(e *robotclustertest.Env) { e.BoundSecrets[backupBucket]["accessKey"] = `SCW"KEY` }, says: "accessKey"},
		"a bucket whose endpoint is no HTTPS address": {hosting: true,
			change: func(e *robotclustertest.Env) {
				e.Bindings[backupBucket]["bucketEndpoint"] = "http://s3.fr-par.scw.cloud"
			}, says: "bucketEndpoint"},
	} {
		t.Run(name, func(t *testing.T) {
			var e *robotclustertest.Env
			if tc.hosting {
				e = hostingCluster(t)
			} else {
				e = standingCluster(t)
			}
			writes := e.Cloud.Writes()
			bindBucket(e, bucketAccessKey)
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
			assert.NotContains(t, e.GitHub.RepoFiles(e.Repo()), snapshotsFile, "a refused subscribe commits no snapshot Job")
		})
	}
}
