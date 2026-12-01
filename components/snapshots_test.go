package components_test

// The hourly etcd and OpenBao snapshots a cluster bound to a backup bucket saves there, and the script each Job runs.

import (
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	snapshotSubscription = "sub_0466391a571e"
	snapshotBucket       = "mitstack-backups"
	snapshotRegion       = "fr-par"
	snapshotEndpoint     = "https://s3.fr-par.scw.cloud"
	snapshotAccessKey    = "SCWACCESSKEY0123456"
	snapshotSecretKey    = "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"
	snapshotJWT          = "eyJhbGciOiJSUzI1NiJ9.snapshot-login.signature"
	snapshotToken        = "s.snapshot-client-token"
	etcdSnapshotBytes    = "etcd snapshot bytes"
	openBaoSnapshotBytes = "raft snapshot bytes"
	snapshotKeyDir       = "/var/run/mitstack-backup-bucket"
	snapshotStamp        = "20060102T150405Z"
	day                  = 24 * time.Hour
)

func snapshotTarget(t *testing.T) components.SnapshotTarget {
	t.Helper()
	_, _, certPEM := testutil.SealedSecretsKeyPair(t)
	access, err := components.SealValue(certPEM, components.SnapshotNamespace, components.SnapshotSecret, []byte(snapshotAccessKey))
	require.NoError(t, err)
	secret, err := components.SealValue(certPEM, components.SnapshotNamespace, components.SnapshotSecret, []byte(snapshotSecretKey))
	require.NoError(t, err)
	return components.SnapshotTarget{Bucket: snapshotBucket, Region: snapshotRegion, Endpoint: snapshotEndpoint,
		SealedAccessKey: access, SealedSecretKey: secret, Fingerprint: strings.Repeat("ab", 32)}
}

func snapshotDocs(t *testing.T, set components.Set, target components.SnapshotTarget) []map[string]any {
	t.Helper()
	manifests, err := set.Snapshots(target, snapshotSubscription, testutil.ToolsImage)
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests the snapshots render")
	assert.Equal(t, components.SnapshotsName, manifests[0].Name)
	return testutil.Documents(t, manifests[0].Bytes)
}

func snapshotPod(t *testing.T, docs []map[string]any, cronJob string) map[string]any {
	t.Helper()
	return testutil.Field(t, testutil.Named(t, docs, "CronJob", cronJob), "spec", "jobTemplate", "spec", "template", "spec").(map[string]any)
}

func snapshotContainer(t *testing.T, docs []map[string]any, cronJob string) map[string]any {
	t.Helper()
	return testutil.Field(t, snapshotPod(t, docs, cronJob), "containers", "0").(map[string]any)
}

func cronJobNames(t *testing.T, docs []map[string]any) []string {
	t.Helper()
	var names []string
	for _, c := range testutil.Kind(docs, "CronJob") {
		names = append(names, testutil.Field(t, c, "metadata", "name").(string))
	}
	slices.Sort(names)
	return names
}

func TestSnapshots_ASetRunningOpenBaoRendersAnHourlyEtcdAndOpenBaoJobEachUnderItsPrefixKeepingNinetyDaysAndReadingTheSealedBucketKey(t *testing.T) {
	target := snapshotTarget(t)

	docs := snapshotDocs(t, components.HostingServed(), target)

	assert.Equal(t, []string{components.EtcdSnapshotJob, components.OpenBaoSnapshotJob}, cronJobNames(t, docs))
	for job, prefix := range map[string]string{components.EtcdSnapshotJob: "etcd/" + snapshotSubscription + "/",
		components.OpenBaoSnapshotJob: "openbao/" + snapshotSubscription + "/"} {
		cronJob := testutil.Named(t, docs, "CronJob", job)
		assert.Equal(t, components.SnapshotNamespace, testutil.Field(t, cronJob, "metadata", "namespace"), job)
		assert.Regexp(t, `^[0-5]?[0-9] \* \* \* \*$`, testutil.Field(t, cronJob, "spec", "schedule"), "%s runs once an hour", job)
		assert.Equal(t, "Forbid", testutil.Field(t, cronJob, "spec", "concurrencyPolicy"), "%s never runs twice at once", job)
		assert.Equal(t, snapshotSubscription, testutil.Labels(t, cronJob, "metadata", "labels")["mitstack.dev/subscription"],
			"the node report lists %s with its last success and newest failure", job)
		assert.Equal(t, "talos-cluster-kit", testutil.Labels(t, cronJob, "spec", "jobTemplate", "metadata", "labels")["mitstack.dev/rendered-by"],
			"the node report carries the message of %s's failed pod", job)
		container := snapshotContainer(t, docs, job)
		assert.Equal(t, testutil.ToolsImage, container["image"], job)
		assert.Equal(t, "FallbackToLogsOnError", container["terminationMessagePolicy"], "%s's failure reason is the end of its log", job)
		env := testutil.ContainerEnv(t, container)
		assert.Equal(t, prefix, env["MITSTACK_SNAPSHOT_PREFIX"], "%s writes under its own prefix", job)
		assert.Equal(t, "90", env["MITSTACK_SNAPSHOT_KEEP_DAYS"], "%s deletes its snapshots older than 90 days", job)
		assert.Equal(t, snapshotBucket, env["MITSTACK_BUCKET"], job)
		assert.Equal(t, snapshotRegion, env["MITSTACK_BUCKET_REGION"], job)
		assert.Equal(t, snapshotEndpoint, env["MITSTACK_BUCKET_ENDPOINT"], job)
		assert.Equal(t, snapshotKeyDir, env["MITSTACK_BUCKET_KEY_DIR"], job)
		keyVolume := testutil.Item(t, snapshotPod(t, docs, job), "bucket-key", "volumes")
		assert.Equal(t, components.SnapshotSecret, testutil.Field(t, keyVolume, "secret", "secretName"), "%s reads the bucket's key from the sealed Secret", job)
		assert.Equal(t, snapshotKeyDir, testutil.Field(t, testutil.Item(t, container, "bucket-key", "volumeMounts"), "mountPath"), job)
	}
	sealed := testutil.Named(t, docs, "SealedSecret", components.SnapshotSecret)
	assert.Equal(t, components.SnapshotNamespace, testutil.Field(t, sealed, "metadata", "namespace"))
	assert.Equal(t, map[string]any{"accessKey": target.SealedAccessKey, "secretKey": target.SealedSecretKey},
		testutil.Field(t, sealed, "spec", "encryptedData"), "the bucket's key, sealed to the cluster")
	assert.Equal(t, target.Fingerprint, testutil.Field(t, sealed, "metadata", "annotations", components.SnapshotFingerprintAnnotation),
		"the fingerprint a later rendering keeps the sealed key by")
	assert.Empty(t, testutil.Kind(docs, "Secret"), "the bucket's key reaches the cluster sealed alone")
	assert.Empty(t, testutil.Kind(docs, "ConfigMap"), "the bucket's key never sits in a ConfigMap")
}

func TestSnapshots_ASetRunningNoOpenBaoRendersOnlyTheEtcdJob(t *testing.T) {
	docs := snapshotDocs(t, components.Default(), snapshotTarget(t))

	assert.Equal(t, []string{components.EtcdSnapshotJob}, cronJobNames(t, docs), "a cluster that runs no OpenBao has none to save")
	assert.Empty(t, testutil.Kind(docs, "CiliumNetworkPolicy"), "a cluster that runs no OpenBao opens no flow to it")
}

func TestSnapshots_TheZeroTargetRendersNothing(t *testing.T) {
	manifests, err := components.HostingServed().Snapshots(components.SnapshotTarget{}, snapshotSubscription, testutil.ToolsImage)

	require.NoError(t, err)
	assert.Empty(t, manifests, "a cluster bound to no backup bucket saves no snapshot")
}

func TestSnapshots_RefusesATargetTheJobsCannotRunWith(t *testing.T) {
	for name, tc := range map[string]struct {
		change       func(*components.SnapshotTarget)
		subscription string
		image        string
		says         string
	}{
		"a bucket name S3 does not take":            {change: func(s *components.SnapshotTarget) { s.Bucket = "Backups_Of\nmitstack" }, says: "bucket"},
		"an endpoint over plain HTTP":               {change: func(s *components.SnapshotTarget) { s.Endpoint = "http://s3.fr-par.scw.cloud" }, says: "endpoint"},
		"an endpoint with a path":                   {change: func(s *components.SnapshotTarget) { s.Endpoint = "https://s3.fr-par.scw.cloud/other" }, says: "endpoint"},
		"a region that is no region name":           {change: func(s *components.SnapshotTarget) { s.Region = "fr par" }, says: "region"},
		"no sealed access key":                      {change: func(s *components.SnapshotTarget) { s.SealedAccessKey = "" }, says: "access key"},
		"a sealed secret key that is no base64":     {change: func(s *components.SnapshotTarget) { s.SealedSecretKey = "not base64!" }, says: "secret key"},
		"a fingerprint that is no SHA-256 in hex":   {change: func(s *components.SnapshotTarget) { s.Fingerprint = "abc" }, says: "fingerprint"},
		"a subscription no prefix can hold":         {subscription: "sub/../other", says: "subscription"},
		"a tools image that is not named by digest": {image: "ghcr.io/mitstack-eu/talos-tools:v0.1.0", says: "tools image"},
	} {
		t.Run(name, func(t *testing.T) {
			target := snapshotTarget(t)
			if tc.change != nil {
				tc.change(&target)
			}
			subscription, image := snapshotSubscription, testutil.ToolsImage
			if tc.subscription != "" {
				subscription = tc.subscription
			}
			if tc.image != "" {
				image = tc.image
			}

			_, err := components.HostingServed().Snapshots(target, subscription, image)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.says)
		})
	}
}

func TestSnapshots_TheEtcdJobHoldsTheTalosEtcdBackupRoleAloneAndRunsOnAControlPlaneNode(t *testing.T) {
	docs := snapshotDocs(t, components.HostingServed(), snapshotTarget(t))

	pod := snapshotPod(t, docs, components.EtcdSnapshotJob)

	var talos []map[string]any
	for _, account := range testutil.Kind(docs, "ServiceAccount") {
		if account["apiVersion"] == "talos.dev/v1alpha1" {
			talos = append(talos, account)
		}
	}
	require.Len(t, talos, 1, "the one Talos identity, the etcd Job's")
	assert.Equal(t, components.EtcdSnapshotJob, testutil.Field(t, talos[0], "metadata", "name"))
	assert.Equal(t, []any{"os:etcd:backup"}, testutil.Field(t, talos[0], "spec", "roles"), "the Talos identity may take a snapshot and nothing more")
	assert.Equal(t, components.EtcdSnapshotJob, pod["serviceAccountName"])
	assert.Equal(t, false, pod["automountServiceAccountToken"], "the Job calls no Kubernetes API")
	assert.Equal(t, map[string]any{controlPlaneRole: ""}, pod["nodeSelector"], "talosctl asks the etcd member of the node the pod runs on")
	talosSecrets := testutil.Item(t, pod, "talos-secrets", "volumes")
	assert.Equal(t, components.EtcdSnapshotJob, testutil.Field(t, talosSecrets, "secret", "secretName"), "the talosconfig Talos writes for its identity")
	env := testutil.ContainerEnv(t, snapshotContainer(t, docs, components.EtcdSnapshotJob))
	assert.Equal(t, "etcd", env["MITSTACK_SNAPSHOT_OF"])
}

func TestSnapshots_TheOpenBaoJobLogsInThroughItsOwnRoleAndOpenBaoTakesItsCallsOnTheAPIPortAlone(t *testing.T) {
	docs := snapshotDocs(t, components.HostingServed(), snapshotTarget(t))

	pod := snapshotPod(t, docs, components.OpenBaoSnapshotJob)
	env := testutil.ContainerEnv(t, snapshotContainer(t, docs, components.OpenBaoSnapshotJob))
	policy := testutil.Named(t, docs, "CiliumNetworkPolicy", components.OpenBaoSnapshotJob)

	assert.Equal(t, "openbao", env["MITSTACK_SNAPSHOT_OF"])
	assert.Equal(t, components.OpenBaoSnapshotRole, env["MITSTACK_OPENBAO_ROLE"], "the role OpenBao's init writes for this Job")
	assert.Equal(t, "https://openbao-active.openbao.svc:8200", env["MITSTACK_OPENBAO_ADDR"], "the active member, which takes the snapshot")
	assert.Equal(t, components.OpenBaoSnapshotJob, pod["serviceAccountName"], "the account the role is bound to")
	assert.Equal(t, false, pod["automountServiceAccountToken"], "the login token is the projected one alone")
	login := testutil.Item(t, pod, "openbao-login", "volumes")
	assert.NotNil(t, testutil.Field(t, login, "projected", "sources", "0", "serviceAccountToken"), "a short-lived token for the login")
	assert.Equal(t, "openbao-ca", testutil.Field(t, testutil.Item(t, pod, "openbao-ca", "volumes"), "configMap", "name"), "OpenBao's authority")
	pods := map[string]testutil.CiliumEndpoint{
		"the OpenBao snapshot Job": testutil.Endpoint("mitstack-node", nil, map[string]string{"app.kubernetes.io/name": components.OpenBaoSnapshotJob}),
		"an OpenBao member":        testutil.Endpoint("openbao", nil, map[string]string{"app.kubernetes.io/name": "openbao"}),
		"the node report":          testutil.Endpoint("mitstack-node", nil, map[string]string{"app.kubernetes.io/name": "mitstack-node-report"}),
	}
	assert.Equal(t, []string{"ingress with the OpenBao snapshot Job on 8200/TCP 15008/TCP"}, testutil.Grants(t, policy, pods, "an OpenBao member"),
		"OpenBao takes the snapshot Job's calls on its API port and the mesh's port alone")
	assert.Empty(t, testutil.Grants(t, policy, pods, "the OpenBao snapshot Job"), "the policy limits no flow of the Job itself")
}

// s3Call is one request the fake bucket received.
type s3Call struct {
	Method, Key, Query, Authorization, ContentSHA256 string
}

// fakeBucket is an S3 bucket that keeps objects by key, lists them in key order and refuses a write when told to.
type fakeBucket struct {
	mu      sync.Mutex
	objects map[string]string
	calls   []s3Call
	refuse  bool
}

func newBucket(keys ...string) *fakeBucket {
	b := &fakeBucket{objects: map[string]string{}}
	for _, k := range keys {
		b.objects[k] = "an earlier snapshot"
	}
	return b
}

func (b *fakeBucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/"+snapshotBucket), "/")
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, s3Call{Method: r.Method, Key: key, Query: r.URL.RawQuery,
		Authorization: r.Header.Get("Authorization"), ContentSHA256: r.Header.Get("X-Amz-Content-Sha256")})
	switch {
	case !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential="+snapshotAccessKey+"/"):
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "<Error><Code>SignatureDoesNotMatch</Code></Error>")
	case r.Method == http.MethodPut && b.refuse:
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "<?xml version=\"1.0\"?>\n<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>")
	case r.Method == http.MethodPut:
		b.objects[key] = string(body)
	case r.Method == http.MethodDelete:
		delete(b.objects, key)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet && key == "" && r.URL.Query().Get("list-type") == "2":
		b.list(w, r.URL.Query().Get("prefix"))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (b *fakeBucket) list(w io.Writer, prefix string) {
	var out strings.Builder
	out.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult><Name>" + snapshotBucket + "</Name><IsTruncated>false</IsTruncated>")
	for _, k := range b.keysLocked(prefix) {
		fmt.Fprintf(&out, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", k, len(b.objects[k]))
	}
	out.WriteString("</ListBucketResult>")
	_, _ = io.WriteString(w, out.String())
}

func (b *fakeBucket) keys(prefix string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.keysLocked(prefix)
}

func (b *fakeBucket) keysLocked(prefix string) []string {
	var keys []string
	for k := range b.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}

// fakeOpenBao answers the Kubernetes login of the snapshot role and, to the token it hands out, the raft snapshot.
func fakeOpenBao(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/auth/kubernetes/login":
			var login struct{ Role, JWT string }
			if json.NewDecoder(r.Body).Decode(&login) != nil || login.Role != components.OpenBaoSnapshotRole || login.JWT != snapshotJWT {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = fmt.Fprintf(w, `{"auth":{"client_token":%q}}`, snapshotToken)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sys/storage/raft/snapshot" && r.Header.Get("X-Vault-Token") == snapshotToken:
			_, _ = io.WriteString(w, openBaoSnapshotBytes)
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	}))
}

type snapshotRun struct {
	tools *testutil.Tools
	out   string
	err   error
}

// runSnapshot runs the script of cronJob's container with the container's own variables, but the bucket, OpenBao and
// the mounted files pointed at fakes, and talosctl writing etcd's snapshot to the path it is given.
func runSnapshot(t *testing.T, cronJob string, bucket *fakeBucket) snapshotRun {
	t.Helper()
	container := snapshotContainer(t, snapshotDocs(t, components.HostingServed(), snapshotTarget(t)), cronJob)
	s3 := httptest.NewTLSServer(bucket)
	t.Cleanup(s3.Close)
	bao := fakeOpenBao(t)
	t.Cleanup(bao.Close)
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s3.Certificate().Raw}), 0o600))
	keys := filepath.Join(dir, "bucket-key")
	require.NoError(t, os.Mkdir(keys, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(keys, "accessKey"), []byte(snapshotAccessKey), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(keys, "secretKey"), []byte(snapshotSecretKey), 0o600))
	jwt := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(jwt, []byte(snapshotJWT), 0o600))
	tools := testutil.NewTools(t, map[string]string{"talosctl": `printf '%s' '` + etcdSnapshotBytes + `' > "${@: -1}"`})
	var env []string
	for name, value := range testutil.ContainerEnv(t, container) {
		env = append(env, name+"="+value)
	}
	env = append(env, "HOST_IP=10.0.0.2", "TMPDIR="+dir, "CURL_CA_BUNDLE="+ca, "MITSTACK_BUCKET_ENDPOINT="+s3.URL,
		"MITSTACK_BUCKET_KEY_DIR="+keys, "MITSTACK_OPENBAO_ADDR="+bao.URL, "MITSTACK_OPENBAO_CA="+ca, "MITSTACK_OPENBAO_JWT_FILE="+jwt)
	script := testutil.Field(t, container, "command", "2").(string)

	out, err := testutil.RunBash(t, script, tools.Env(env...))
	return snapshotRun{tools: tools, out: out, err: err}
}

func stampedKey(prefix string, at time.Time) string {
	return prefix + at.UTC().Format(snapshotStamp) + ".snapshot"
}

func TestSnapshotScript_SavesAnEtcdSnapshotUnderItsPrefixSignedWithTheBucketsKeyThenHidesOnlyItsSnapshotsOlderThanNinetyDays(t *testing.T) {
	prefix := "etcd/" + snapshotSubscription + "/"
	now := time.Now()
	expired, kept := stampedKey(prefix, now.Add(-91*day)), stampedKey(prefix, now.Add(-89*day))
	notOurs, otherCluster := prefix+"restore-before-upgrade.db", stampedKey("etcd/sub_0b10c4d1e2f3/", now.Add(-200*day))
	bucket := newBucket(expired, kept, notOurs, otherCluster)

	run := runSnapshot(t, components.EtcdSnapshotJob, bucket)

	require.NoError(t, run.err, run.out)
	calls := run.tools.Calls(t)
	require.Len(t, calls, 1, "talosctl is called once: %v", calls)
	assert.Regexp(t, `^talosctl -n 10\.0\.0\.2 etcd snapshot /\S+$`, calls[0], "talosctl asks the etcd member of the node the pod runs on")
	held := bucket.keys(prefix)
	require.Len(t, held, 3, "the new snapshot, the one younger than 90 days and the object the Job did not write: %v", held)
	saved := held[1]
	assert.Regexp(t, `^`+prefix+`[0-9]{8}T[0-9]{6}Z\.snapshot$`, saved, "the new snapshot, named for when it was taken")
	assert.Equal(t, etcdSnapshotBytes, bucket.objects[saved])
	assert.Equal(t, []string{kept, saved, notOurs}, held, "a snapshot younger than 90 days and an object the Job did not name stay")
	assert.Equal(t, []string{otherCluster}, bucket.keys("etcd/sub_0b10c4d1e2f3/"), "another cluster's prefix is never touched")
	var deletes []s3Call
	for _, c := range bucket.calls {
		assert.Contains(t, c.Authorization, "/"+snapshotRegion+"/s3/aws4_request", "%s %s is signed for the bucket's region", c.Method, c.Key)
		assert.NotEmpty(t, c.ContentSHA256, "%s %s names its payload's hash, as S3 requires", c.Method, c.Key)
		if c.Method == http.MethodDelete {
			deletes = append(deletes, c)
		}
	}
	require.Len(t, deletes, 1, "only the expired snapshot is deleted")
	assert.Equal(t, expired, deletes[0].Key)
	assert.Empty(t, deletes[0].Query, "a plain delete, which the bucket's versioning keeps as a hidden version")
	assert.NotContains(t, run.out, snapshotSecretKey, "the script logged the bucket's secret key")
}

func TestSnapshotScript_SavesAnOpenBaoRaftSnapshotThroughItsKubernetesLoginAndLogsNoKeyOrToken(t *testing.T) {
	prefix := "openbao/" + snapshotSubscription + "/"
	bucket := newBucket()

	run := runSnapshot(t, components.OpenBaoSnapshotJob, bucket)

	require.NoError(t, run.err, run.out)
	held := bucket.keys(prefix)
	require.Len(t, held, 1, "the one snapshot saved")
	assert.Regexp(t, `^`+prefix+`[0-9]{8}T[0-9]{6}Z\.snapshot$`, held[0])
	assert.Equal(t, openBaoSnapshotBytes, bucket.objects[held[0]], "the raft snapshot OpenBao answered to its login's token")
	assert.Empty(t, run.tools.Calls(t), "the OpenBao Job asks Talos nothing")
	for _, secret := range []string{snapshotSecretKey, snapshotJWT, snapshotToken} {
		assert.NotContains(t, run.out, secret, "the script logged a secret")
	}
}

func TestSnapshotScript_FailsNamingTheBucketsAnswerWhenTheBucketRefusesTheWriteAndDeletesNothing(t *testing.T) {
	prefix := "etcd/" + snapshotSubscription + "/"
	expired := stampedKey(prefix, time.Now().Add(-91*day))
	bucket := newBucket(expired)
	bucket.refuse = true

	run := runSnapshot(t, components.EtcdSnapshotJob, bucket)

	require.Error(t, run.err, "a refused write fails the Job, which the node report then names")
	assert.Regexp(t, `the bucket answered 403 to PUT `+prefix+`[0-9]{8}T[0-9]{6}Z\.snapshot: AccessDenied`, run.out,
		"the end of the log, which is the failed pod's message, names the bucket's answer")
	assert.Equal(t, []string{expired}, bucket.keys(prefix), "no snapshot is deleted while none could be saved")
	assert.NotContains(t, run.out, snapshotSecretKey)
}
