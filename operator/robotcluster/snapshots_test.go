package robotcluster_test

// A cluster bound to a backup bucket commits the hourly snapshot Jobs with the bucket's key sealed to its Sealed Secrets.

import (
	"regexp"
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

var snapshotsFile = rollout.ComponentFile(components.SnapshotsName)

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

func TestSnapshots_AClusterHostingThePlatformThatBindsABackupBucketCommitsBothJobsWithTheKeySealedKeepsItForTheSameKeyAndSealsANewKeyAgain(t *testing.T) {
	t.Parallel()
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
	committed := files[snapshotsFile]
	landed := len(e.GitHub.Landed(e.Repo()))

	e.EnsureOrWait("the subscribe again with the same key")

	assert.Equal(t, committed, e.GitHub.RepoFiles(e.Repo())[snapshotsFile], "the sealed key a release holds stays while the key does")
	assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "a subscribe that changes nothing commits nothing")
	bindBucket(e, bucketSecondAccessKey)
	e.EnsureOrWait("the subscribe with the bucket's new key")
	files = e.GitHub.RepoFiles(e.Repo())
	assert.NotEqual(t, committed, files[snapshotsFile], "a new key is sealed again")
	access, _ = openedBucketKey(t, files)
	assert.Equal(t, bucketSecondAccessKey, access)
}

func TestSnapshots_AHeldSealedKeyMissingAnItemOrHoldingAMalformedOneIsSealedAgain(t *testing.T) {
	t.Parallel()
	e := hostingCluster(t)
	bindBucket(e, bucketAccessKey)
	e.EnsureOrWait("the subscribe that binds a backup bucket")

	for name, damage := range map[string]func(string) string{
		"a held key missing its access key": func(m string) string {
			return regexp.MustCompile(`(?m)^ +accessKey: .*\n`).ReplaceAllString(m, "")
		},
		"a held key whose secret key is no sealed value": func(m string) string {
			return regexp.MustCompile(`(?m)^( +secretKey: ).*$`).ReplaceAllString(m, `${1}"not base64!"`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			damaged := damage(e.GitHub.RepoFiles(e.Repo())[snapshotsFile])
			require.NotEqual(t, e.GitHub.RepoFiles(e.Repo())[snapshotsFile], damaged, "the damage changes the held key")
			e.GitHub.Plant(e.Repo(), snapshotsFile, damaged)

			e.EnsureOrWait("the subscribe over the damaged key")

			files := e.GitHub.RepoFiles(e.Repo())
			access, secret := openedBucketKey(t, files)
			assert.Equal(t, bucketAccessKey, access)
			assert.Equal(t, bucketSecretKey, secret)
			landed := len(e.GitHub.Landed(e.Repo()))

			e.EnsureOrWait("the subscribe after the key is sealed again")

			assert.Equal(t, files[snapshotsFile], e.GitHub.RepoFiles(e.Repo())[snapshotsFile], "the key sealed again stays")
			assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "a subscribe after the reseal commits nothing")
		})
	}
}

func TestSnapshots_RefusesABackupBucketTheClusterCannotUse(t *testing.T) {
	t.Parallel()
	// The rows share one standing cluster, which holds the Sealed Secrets certificate a binding let through would seal to.
	e := hostingCluster(t)
	for name, tc := range map[string]struct {
		notHosting bool
		change     func(e *robotclustertest.Env)
		says       string
	}{
		"a bucket bound by a request that hosts no platform, whose key no Sealed Secrets could open": {notHosting: true,
			says: "only a cluster that hosts the platform"},
		"a bucket whose key the request does not hand over": {
			change: func(e *robotclustertest.Env) { delete(e.BoundSecrets[backupBucket], "secretKey") }, says: "secretKey"},
		"a bucket whose key holds a character the snapshot Job cannot sign with": {
			change: func(e *robotclustertest.Env) { e.BoundSecrets[backupBucket]["accessKey"] = `SCW"KEY` }, says: "accessKey"},
		"a bucket whose endpoint is no HTTPS address": {
			change: func(e *robotclustertest.Env) {
				e.Bindings[backupBucket]["bucketEndpoint"] = "http://s3.fr-par.scw.cloud"
			}, says: "bucketEndpoint"},
	} {
		t.Run(name, func(t *testing.T) {
			writes, landed := e.Cloud.Writes(), len(e.GitHub.Landed(e.Repo()))
			bindBucket(e, bucketAccessKey)
			if tc.change != nil {
				tc.change(e)
			}
			if tc.notHosting {
				e.Params[robotcluster.ParamHostsPlatform] = "false"
				t.Cleanup(func() { e.Params[robotcluster.ParamHostsPlatform] = "true" })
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
			assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "a refused subscribe commits nothing")
		})
	}
}
