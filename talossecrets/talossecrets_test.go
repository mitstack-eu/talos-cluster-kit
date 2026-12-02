package talossecrets_test

// The seal and push CronJobs commit the Talos secrets bundle to the cluster repository only as a PGP message to the recipient.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp/armor"
	"github.com/ProtonMail/go-crypto/openpgp/packet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/talossecrets"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	defaultBranch = "main"
	nodeAddress   = "10.0.1.5"
)

// fakeSSH runs the Git service it is asked for against the bare repository, as GitHub's SSH endpoint does for a deploy
// key it accepts, and refuses one push with GitHub's answer while FAKE_REFUSE_PUSH names a file that does not exist.
const fakeSSH = `service=${*: -1}
case $service in git-receive-pack*)
  if [ -n "${FAKE_REFUSE_PUSH:-}" ] && [ ! -e "$FAKE_REFUSE_PUSH" ]; then
    touch "$FAKE_REFUSE_PUSH"
    echo 'ERROR: Permission to mitstack-eu/shop-cluster.git denied to deploy key' >&2
    exit 1
  fi ;;
esac
exec ${service%% *} "$FAKE_REPO"`

// fakeTalosctl answers the node's configuration and derives the bundle only from a private copy of that configuration,
// as talosctl gen secrets does from a control-plane configuration.
const fakeTalosctl = `case " $* " in
*" get machineconfig v1alpha1 "*)
  if [ -n "${FAKE_TALOS_REFUSES:-}" ]; then echo 'rpc error: code = PermissionDenied desc = not authorized' >&2; exit 1; fi
  cat "$FAKE_RUNNING_CONFIG" ;;
*" gen secrets --from-controlplane-config "*)
  if [ -n "${FAKE_GEN_FAILS:-}" ]; then cat "$FAKE_BUNDLE" >&2; exit 1; fi
  [ "$5 $6" = "-o -" ] || { echo "the bundle goes to a file" >&2; exit 2; }
  [ "$(stat -c %a "$4")" = 600 ] || { echo "the configuration is readable by others" >&2; exit 2; }
  cmp -s "$4" "$FAKE_RUNNING_CONFIG" || { echo "not the running configuration" >&2; exit 2; }
  cat "$FAKE_BUNDLE" ;;
*) echo "unexpected talosctl call" >&2; exit 2 ;;
esac`

// fakeKubectl takes only a merge patch of the one ConfigMap, reading it first as kubectl does, and refuses each verb FAKE_ROLE_VERBS lacks.
const fakeKubectl = `[ "$1 $2 $3 $4 $5 $6 $7 $8" = "patch configmap mitstack-talos-secrets --namespace mitstack-node --type merge --patch-file" ] ||
  { echo "unexpected kubectl call" >&2; exit 2; }
for verb in get patch; do
  [[ $FAKE_ROLE_VERBS == *$verb* ]] || { echo "Error from server (Forbidden): configmaps \"$3\" is forbidden: User \"system:serviceaccount:$5:mitstack-talos-secrets-seal\" cannot $verb resource \"configmaps\"" >&2; exit 1; }
done
jq -s '.[0] * .[1]' "$FAKE_CONFIGMAP" "$9" > "$FAKE_CONFIGMAP.new"
mv "$FAKE_CONFIGMAP.new" "$FAKE_CONFIGMAP"`

// cluster is one hosting cluster's repository, its ConfigMap as the API server and the kubelet's volume hold it, and
// the node configuration its control-plane node runs.
type cluster struct {
	t                     *testing.T
	repo                  string
	configMap, sealedDir  string
	runningConfig, bundle string
	recipient             []byte
	refusedPush           string
	env                   map[string]string
	// git is the body of a fake git, or empty for the real one.
	git string
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	dir := t.TempDir()
	running, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	_, recipient := testutil.Recipient(t)
	c := &cluster{
		t: t, repo: filepath.Join(dir, "shop-cluster.git"), configMap: filepath.Join(dir, "configmap.json"),
		sealedDir: filepath.Join(dir, "sealed"), runningConfig: filepath.Join(dir, "running.yaml"),
		bundle: filepath.Join(dir, "bundle.yaml"), recipient: recipient, env: map[string]string{},
	}
	require.NoError(t, os.Mkdir(c.sealedDir, 0o755))
	require.NoError(t, os.WriteFile(c.runningConfig, running, 0o600))
	require.NoError(t, os.WriteFile(c.bundle, testutil.ReadTestdata(t, "secrets.yaml"), 0o600))
	require.NoError(t, os.WriteFile(c.configMap, []byte(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"mitstack-talos-secrets","namespace":"mitstack-node"}}`), 0o600))
	git(t, "", "init", "--quiet", "--bare", "--initial-branch="+defaultBranch, c.repo)
	git(t, c.repo, "config", "uploadpack.allowFilter", "true") // as GitHub serves every repository
	c.commit("README.md", "# shop-cluster\n")
	return c
}

func git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "user.name=test", "-c", "user.email=test@example.com"}, args...)...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v: %s", args, out)
	return strings.TrimSpace(string(out))
}

// commit puts a file on the repository's default branch as another writer would.
func (c *cluster) commit(name, content string) {
	c.t.Helper()
	work := c.t.TempDir()
	git(c.t, work, "clone", "--quiet", c.repo, ".")
	require.NoError(c.t, os.WriteFile(filepath.Join(work, name), []byte(content), 0o644))
	git(c.t, work, "add", name)
	git(c.t, work, "commit", "--quiet", "-m", "Add "+name)
	git(c.t, work, "push", "--quiet", "origin", "HEAD:"+defaultBranch)
}

func (c *cluster) file() (string, bool) {
	out, err := exec.Command("git", "--git-dir", c.repo, "show", defaultBranch+":"+talossecrets.File).Output()
	return string(out), err == nil
}

func (c *cluster) head() string {
	return git(c.t, "", "--git-dir", c.repo, "rev-parse", defaultBranch)
}

func (c *cluster) history() string {
	return git(c.t, "", "--git-dir", c.repo, "log", "-p", "--format=%B", defaultBranch)
}

func (c *cluster) configMapObject() map[string]any {
	c.t.Helper()
	raw, err := os.ReadFile(c.configMap)
	require.NoError(c.t, err)
	var object map[string]any
	require.NoError(c.t, json.Unmarshal(raw, &object))
	return object
}

// mountConfigMap writes each item of the ConfigMap into the directory both pods mount it at, as the kubelet does.
func (c *cluster) mountConfigMap() {
	c.t.Helper()
	data, _ := c.configMapObject()["data"].(map[string]any)
	for item, value := range data {
		require.NoError(c.t, os.WriteFile(filepath.Join(c.sealedDir, item), []byte(value.(string)), 0o644))
	}
}

func rendered(t *testing.T) []map[string]any {
	t.Helper()
	out, err := talossecrets.Manifests(talossecrets.Inputs{ToolsImage: testutil.ToolsImage, Repository: testutil.InitRepository})
	require.NoError(t, err)
	return testutil.Documents(t, out)
}

func podOf(t *testing.T, docs []map[string]any, cronJob string) map[string]any {
	t.Helper()
	return testutil.Field(t, testutil.Named(t, docs, "CronJob", cronJob), "spec", "jobTemplate", "spec", "template").(map[string]any)
}

// run runs the script of the CronJob's container in its rendered environment, with each path the pod mounts moved
// into the test's directories, and returns its output with every command the fakes logged.
func (c *cluster) run(cronJob string) (string, error) {
	c.t.Helper()
	t := c.t
	container := testutil.Field(t, podOf(t, rendered(t), cronJob), "spec", "containers", "0")
	commands := map[string]string{"ssh": fakeSSH, "talosctl": fakeTalosctl, "kubectl": fakeKubectl}
	if c.git != "" {
		commands["git"] = c.git
	}
	tools := testutil.NewTools(t, commands)
	dir := t.TempDir()
	tmp := filepath.Join(dir, "tmp")
	require.NoError(t, os.Mkdir(tmp, 0o700))
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		return path
	}
	env := testutil.ContainerEnv(t, container)
	maps.Copy(env, map[string]string{
		"PATH": tools.Dir + ":" + os.Getenv("PATH"), "HOME": tools.Dir, "TMPDIR": tmp, "GNUPGHOME": filepath.Join(dir, "gnupg"),
		"MITSTACK_NODE_ADDRESS":     nodeAddress,
		"MITSTACK_SEALED_FILE":      filepath.Join(c.sealedDir, filepath.Base(env["MITSTACK_SEALED_FILE"])),
		"MITSTACK_RECIPIENT_FILE":   write("recipient.asc", c.recipient),
		"TALOSCONFIG":               write("talosconfig", []byte("context: os-admin\n")),
		"MITSTACK_DEPLOY_KEY_FILE":  write("ssh-privatekey", []byte(testutil.WriteKey(t))),
		"MITSTACK_KNOWN_HOSTS_FILE": write("known_hosts", []byte(testutil.GitHubKnownHosts)),
		"FAKE_REPO":                 c.repo, "FAKE_CONFIGMAP": c.configMap, "FAKE_RUNNING_CONFIG": c.runningConfig, "FAKE_BUNDLE": c.bundle,
		"FAKE_REFUSE_PUSH": c.refusedPush, "FAKE_ROLE_VERBS": fmt.Sprint(testutil.Field(t, testutil.Named(t, rendered(t), "Role", talossecrets.SealName), "rules", "0", "verbs")),
	})
	maps.Copy(env, c.env)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", testutil.Field(t, container, "command", "2").(string), cronJob)
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err(), "the script ran past its deadline:\n%s", out)
	left, readErr := os.ReadDir(tmp)
	require.NoError(t, readErr)
	assert.Empty(t, left, "the script left files in its memory-backed work directory")
	return string(out) + strings.Join(tools.Calls(t), "\n"), err
}

func (c *cluster) sealAndPush() (sealed, pushed string) {
	c.t.Helper()
	sealed, err := c.run(talossecrets.SealName)
	require.NoError(c.t, err, sealed)
	c.mountConfigMap()
	pushed, err = c.run(talossecrets.PushName)
	require.NoError(c.t, err, pushed)
	return sealed, pushed
}

func recipients(t *testing.T, message string) (keyIDs []uint64, passphrase bool) {
	t.Helper()
	block, err := armor.Decode(strings.NewReader(message))
	require.NoError(t, err)
	require.Equal(t, "PGP MESSAGE", block.Type)
	packets := packet.NewReader(block.Body)
	for {
		p, err := packets.Next()
		if errors.Is(err, io.EOF) {
			return keyIDs, passphrase
		}
		require.NoError(t, err)
		switch p := p.(type) {
		case *packet.EncryptedKey:
			keyIDs = append(keyIDs, p.KeyId)
		case *packet.SymmetricKeyEncrypted:
			passphrase = true
		case *packet.SymmetricallyEncrypted, *packet.AEADEncrypted:
			return keyIDs, passphrase
		}
	}
}

func assertNoSecret(t *testing.T, where, text string) {
	t.Helper()
	for _, secret := range testutil.SecretValues(t) {
		assert.NotContains(t, text, secret, "%s holds a line of the secrets bundle", where)
	}
}

func TestTalosSecrets_CommitTheBundleTheNodesRunWithAsAPGPMessageToTheRecipientAloneThroughAConfigMapThatHoldsTheMessageAlone(t *testing.T) {
	c := newCluster(t)
	before := c.configMapObject()

	sealed, pushed := c.sealAndPush()

	committed, ok := c.file()
	require.True(t, ok, "the repository holds no %s:\n%s\n%s", talossecrets.File, sealed, pushed)
	assert.Regexp(t, `^-----BEGIN PGP MESSAGE-----\n(?s:.*)\n-----END PGP MESSAGE-----\n$`, committed)
	assert.Equal(t, []string{string(testutil.ReadTestdata(t, "secrets.yaml"))}, testutil.RecipientDecryptions(t, committed),
		"the recipient's key must open the bundle the nodes run with")
	owner, _ := testutil.Recipient(t)
	encryptionKey, found := owner.EncryptionKey(time.Now())
	require.True(t, found)
	keyIDs, passphrase := recipients(t, committed)
	assert.Equal(t, []uint64{encryptionKey.PublicKey.KeyId}, keyIDs, "the message opens with a key other than the recipient's")
	assert.False(t, passphrase, "a passphrase opens the message")
	after := c.configMapObject()
	assert.Equal(t, map[string]any{talossecrets.File: committed}, after["data"], "the ConfigMap holds something beside the message")
	delete(after, "data")
	assert.Equal(t, before, after, "the seal changed the ConfigMap beyond its data")
	assert.Regexp(t, `(?m)^talosctl --talosconfig \S+/talosconfig -e `+nodeAddress+` -n `+nodeAddress+` get machineconfig v1alpha1 -o jsonpath=\{\.spec\}$`, sealed,
		"the seal must read its own node's configuration with the Talos identity it mounts")
	for where, text := range map[string]string{"the seal's output": sealed, "the push's output": pushed, "the repository's history": c.history()} {
		assertNoSecret(t, where, text)
	}
}

func TestTalosSecrets_ASecondRunOfBothJobsCommitsNothingAndReadsNoNodeConfiguration(t *testing.T) {
	c := newCluster(t)
	c.sealAndPush()
	head, configMap := c.head(), c.configMapObject()

	sealed, sealErr := c.run(talossecrets.SealName)
	pushed, pushErr := c.run(talossecrets.PushName)

	require.NoError(t, sealErr, sealed)
	require.NoError(t, pushErr, pushed)
	assert.Contains(t, sealed, "holds the sealed bundle already, so this Job changes nothing")
	assert.NotContains(t, sealed, "talosctl ", "the second seal read the node's configuration")
	assert.NotContains(t, sealed, "kubectl ", "the second seal wrote the ConfigMap")
	assert.Contains(t, pushed, "holds "+talossecrets.File+" already, so this Job changes nothing")
	assert.NotContains(t, pushed, "git-receive-pack", "the second push pushed")
	assert.Equal(t, head, c.head(), "the second run committed")
	assert.Equal(t, configMap, c.configMapObject(), "the second run changed the ConfigMap")
}

func TestTalosSecrets_ThePushOnARepositoryLargerThanItsMemoryDiskCommitsTheFileAlone(t *testing.T) {
	c := newCluster(t)
	c.commit("argocd.yaml", testutil.LargeFile(1))
	c.commit("argocd.yaml", testutil.LargeFile(2))
	c.git = testutil.MemoryDiskGit(t, podOf(t, rendered(t), talossecrets.PushName))
	before := c.head()

	c.sealAndPush()

	assert.Equal(t, "A\t"+talossecrets.File, git(t, "", "--git-dir", c.repo, "diff", "--no-renames", "--name-status", before, defaultBranch),
		"the files the push's commit changed")
}

func TestTalosSecrets_ACloneThatFailsSaysWhatGitPrintedOrThatItPrintedNothing(t *testing.T) {
	for printed, want := range map[string]string{
		"":                               "git printed nothing",
		"fatal: No space left on device": "fatal: No space left on device",
	} {
		t.Run(want, func(t *testing.T) {
			c := newCluster(t)
			c.git = fmt.Sprintf("printf '%%s' '%s' >&2; exit 128", printed)

			out, err := c.run(talossecrets.PushName)

			require.Error(t, err, "the push exited 0 without a clone:\n%s", out)
			assert.Contains(t, out, "cloning the cluster repository failed: "+want)
		})
	}
}

func TestTalosSecrets_LeaveARepositoryThatHoldsTheFileAlreadyWithoutACommit(t *testing.T) {
	c := newCluster(t)
	const theirs = "-----BEGIN PGP MESSAGE-----\nanother writer's\n-----END PGP MESSAGE-----\n"
	c.commit(talossecrets.File, theirs)
	head := c.head()

	_, pushed := c.sealAndPush()

	assert.Equal(t, head, c.head(), "the push committed over the file:\n%s", pushed)
	committed, _ := c.file()
	assert.Equal(t, theirs, committed)
}

func TestTalosSecrets_APushGitHubRefusesFailsNamingGitHubsAnswerAndTheNextRunPushesTheSameMessage(t *testing.T) {
	c := newCluster(t)
	c.refusedPush = filepath.Join(t.TempDir(), "refused")
	sealed, err := c.run(talossecrets.SealName)
	require.NoError(t, err, sealed)
	c.mountConfigMap()
	message := c.configMapObject()["data"].(map[string]any)[talossecrets.File]

	refused, refusedErr := c.run(talossecrets.PushName)
	_, committedAfterRefusal := c.file()
	retried, retriedErr := c.run(talossecrets.PushName)

	require.Error(t, refusedErr, "the push exited 0 when GitHub refused it:\n%s", refused)
	assert.Contains(t, refused, "Permission to mitstack-eu/shop-cluster.git denied to deploy key", "the push hid GitHub's answer")
	assert.False(t, committedAfterRefusal, "the refused push committed")
	require.NoError(t, retriedErr, retried)
	committed, _ := c.file()
	assert.Equal(t, message, committed, "the next run pushed another message")
}

func TestTalosSecrets_ASealThatCannotFinishFailsNamingWhyWritesNothingAndPrintsNoLineOfTheBundle(t *testing.T) {
	cases := map[string]struct {
		env       map[string]string
		recipient []byte
		said      string
	}{
		"the Talos API refusing the node's configuration": {env: map[string]string{"FAKE_TALOS_REFUSES": "1"},
			said: "reading the configuration of " + nodeAddress + " through the Talos API failed: rpc error: code = PermissionDenied"},
		"talosctl failing to derive the bundle and printing it": {env: map[string]string{"FAKE_GEN_FAILS": "1"},
			said: "deriving the secrets bundle from the configuration of " + nodeAddress + " failed with exit 1, so nothing was written"},
		"a recipient key that cannot encrypt": {recipient: testutil.SignOnlyRecipient(t),
			said: "gpg cannot encrypt to the recipient key, so nothing was written"},
		"the API server refusing the ConfigMap write": {env: map[string]string{"FAKE_ROLE_VERBS": "[get]"},
			said: `cannot patch resource "configmaps"`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t)
			c.env = tc.env
			if tc.recipient != nil {
				c.recipient = tc.recipient
			}
			before := c.configMapObject()

			out, err := c.run(talossecrets.SealName)

			require.Error(t, err, "the seal exited 0:\n%s", out)
			assert.Contains(t, out, tc.said)
			assert.Equal(t, before, c.configMapObject(), "the failed seal changed the ConfigMap")
			assertNoSecret(t, "the failed seal's output", out)
		})
	}
}

func TestTalosSecrets_APushCommitsNothingButOneArmoredPGPMessage(t *testing.T) {
	cases := map[string]struct {
		item, said string
	}{
		"an empty ConfigMap": {"", "holds no sealed bundle yet, so there is nothing to commit"},
		"a plain bundle":     {string(testutil.ReadTestdata(t, "secrets.yaml")), "holds something other than one armored PGP message"},
		"a plain bundle inside the armor lines": {"-----BEGIN PGP MESSAGE-----\n" + string(testutil.ReadTestdata(t, "secrets.yaml")) + "-----END PGP MESSAGE-----\n",
			"holds something other than one armored PGP message"},
		"a message followed by a key": {"-----BEGIN PGP MESSAGE-----\nx\n-----END PGP MESSAGE-----\n-----BEGIN PGP PRIVATE KEY BLOCK-----\ny\n-----END PGP MESSAGE-----\n",
			"holds something other than one armored PGP message"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t)
			if tc.item != "" {
				require.NoError(t, os.WriteFile(filepath.Join(c.sealedDir, talossecrets.File), []byte(tc.item), 0o644))
			}
			head := c.head()

			out, err := c.run(talossecrets.PushName)

			require.Error(t, err, "the push exited 0:\n%s", out)
			assert.Contains(t, out, tc.said)
			assert.Equal(t, head, c.head(), "the push committed")
			assertNoSecret(t, "the refusing push's output", out)
		})
	}
}

// volumeSources maps each path a container mounts to the Secret or ConfigMap behind it, as "secret <name>".
func volumeSources(t *testing.T, pod map[string]any) map[string]string {
	t.Helper()
	sources, mounted := map[string]string{}, map[string]string{}
	for _, v := range testutil.Field(t, pod, "spec", "volumes").([]any) {
		for kind, field := range map[string]string{"secret": "secretName", "configMap": "name"} {
			if source, ok := v.(map[string]any)[kind]; ok {
				sources[testutil.Field(t, v, "name").(string)] = kind + " " + testutil.Field(t, source, field).(string)
			}
		}
	}
	for _, m := range testutil.Field(t, pod, "spec", "containers", "0", "volumeMounts").([]any) {
		mounted[testutil.Field(t, m, "mountPath").(string)] = sources[testutil.Field(t, m, "name").(string)]
	}
	return mounted
}

func secretsMounted(mounted map[string]string) []string {
	var secrets []string
	for _, source := range mounted {
		if name, ok := strings.CutPrefix(source, "secret "); ok {
			secrets = append(secrets, name)
		}
	}
	slices.Sort(secrets)
	return secrets
}

func TestManifests_GiveTheSealPodTheTalosIdentityAloneAndThePushPodTheWriteKeyAlone(t *testing.T) {
	docs := rendered(t)

	seal, push := podOf(t, docs, talossecrets.SealName), podOf(t, docs, talossecrets.PushName)

	var identities []map[string]any
	for _, account := range testutil.Kind(docs, "ServiceAccount") {
		if account["apiVersion"] == "talos.dev/v1alpha1" {
			identities = append(identities, account)
		}
	}
	require.Len(t, identities, 1, "the render's Talos identities")
	assert.Equal(t, talossecrets.SealName, testutil.Field(t, identities[0], "metadata", "name"))
	assert.Equal(t, []any{"os:admin"}, testutil.Field(t, identities[0], "spec", "roles"), "the Talos identity's roles")
	sealMounts, pushMounts := volumeSources(t, seal), volumeSources(t, push)
	assert.Equal(t, []string{talossecrets.SealName}, secretsMounted(sealMounts), "the seal pod mounts a Secret beside its Talos identity")
	assert.Equal(t, []string{openbaoinit.DeployKeySecret}, secretsMounted(pushMounts), "the push pod mounts a Secret beside the write key")
	assert.Equal(t, talossecrets.SealName, testutil.Field(t, seal, "spec", "serviceAccountName"))
	assert.Equal(t, talossecrets.PushName, testutil.Field(t, push, "spec", "serviceAccountName"))
	assert.Equal(t, false, testutil.Field(t, push, "spec", "automountServiceAccountToken"), "the push pod carries a Kubernetes token")
	assert.Equal(t, false, testutil.Named(t, docs, "ServiceAccount", talossecrets.PushName)["automountServiceAccountToken"])
	sealEnv, pushEnv := testutil.ContainerEnv(t, testutil.Field(t, seal, "spec", "containers", "0")), testutil.ContainerEnv(t, testutil.Field(t, push, "spec", "containers", "0"))
	for file, want := range map[string]string{
		"TALOSCONFIG":             "secret " + talossecrets.SealName + "/config",
		"MITSTACK_RECIPIENT_FILE": "configMap " + openbaoinit.ConfigMap + "/" + openbaoinit.RecipientItem,
		"MITSTACK_SEALED_FILE":    "configMap " + talossecrets.Name + "/" + talossecrets.File,
	} {
		assert.Equal(t, want, sealMounts[filepath.Dir(sealEnv[file])]+"/"+filepath.Base(sealEnv[file]), "the seal's %s=%s", file, sealEnv[file])
	}
	for file, want := range map[string]string{
		"MITSTACK_DEPLOY_KEY_FILE":  "secret " + openbaoinit.DeployKeySecret + "/" + openbaoinit.DeployKeyItem,
		"MITSTACK_KNOWN_HOSTS_FILE": "configMap " + openbaoinit.ConfigMap + "/" + openbaoinit.KnownHostsItem,
		"MITSTACK_SEALED_FILE":      "configMap " + talossecrets.Name + "/" + talossecrets.File,
	} {
		assert.Equal(t, want, pushMounts[filepath.Dir(pushEnv[file])]+"/"+filepath.Base(pushEnv[file]), "the push's %s=%s", file, pushEnv[file])
	}
	assert.Equal(t, "ssh://git@ssh.github.com:443/"+testutil.InitRepository+".git", pushEnv["MITSTACK_REPOSITORY_URL"])
	assert.Equal(t, map[string]any{"node-role.kubernetes.io/control-plane": ""}, testutil.Field(t, seal, "spec", "nodeSelector"),
		"only a control-plane node's configuration holds the bundle")
}

func TestManifests_LetTheSealAccountReadAndPatchItsOneConfigMapAndNeitherAccountReadASecret(t *testing.T) {
	docs := rendered(t)

	roles, bindings := testutil.Kind(docs, "Role"), testutil.Kind(docs, "RoleBinding")

	assert.Empty(t, slices.Concat(testutil.Kind(docs, "ClusterRole"), testutil.Kind(docs, "ClusterRoleBinding")), "the render grants a cluster-wide role")
	require.Len(t, roles, 1)
	assert.Equal(t, []any{map[string]any{
		"apiGroups": []any{""}, "resources": []any{"configmaps"}, "resourceNames": []any{talossecrets.Name}, "verbs": []any{"get", "patch"},
	}}, roles[0]["rules"], "the seal account's rules")
	require.Len(t, bindings, 1)
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": talossecrets.SealName, "namespace": openbaoinit.DeployKeyNamespace}},
		bindings[0]["subjects"], "the role is bound to an account beside the seal's")
	assert.Equal(t, testutil.Field(t, roles[0], "metadata", "name"), testutil.Field(t, bindings[0], "roleRef", "name"))
}

func TestManifests_RenderAConfigMapWithNoDataSoAnApplyNeverEmptiesTheSealedMessage(t *testing.T) {
	docs := rendered(t)

	configMap := testutil.Named(t, docs, "ConfigMap", talossecrets.Name)

	assert.NotContains(t, configMap, "data")
	assert.Equal(t, openbaoinit.DeployKeyNamespace, testutil.Field(t, configMap, "metadata", "namespace"))
}

func TestManifests_RefuseInputsTheCronJobsCannotRunWith(t *testing.T) {
	cases := map[string]struct {
		in   talossecrets.Inputs
		want string
	}{
		"a tools image named by tag alone": {talossecrets.Inputs{ToolsImage: "ghcr.io/x/tools:v1", Repository: testutil.InitRepository}, "tools image"},
		"a repository with no owner":       {talossecrets.Inputs{ToolsImage: testutil.ToolsImage, Repository: "shop-cluster"}, `repository "shop-cluster" is not owner/name`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := talossecrets.Manifests(tc.in)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
