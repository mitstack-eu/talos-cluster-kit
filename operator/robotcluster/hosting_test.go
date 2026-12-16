package robotcluster_test

// A cluster that hosts the platform seals its deploy keys and its own keys to the recipient and outputs them only as
// PGP messages, and every file of a cluster's repository is read whole up to a bound.

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"io"
	"log"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/talossecrets"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
	"golang.org/x/crypto/ssh"
)

// hostingOnHel1 is subscribedOnHel1 on a cluster that hosts the platform.
func hostingOnHel1(t *testing.T) *robotclustertest.Env {
	t.Helper()
	return subscribedOnHel1(t, hostsPlatform(t))
}

// zippedFile is the gzipped file of the cloud-config userData writes at a path ending in suffix.
func zippedFile(t *testing.T, userData, suffix string) []byte {
	t.Helper()
	var config struct {
		WriteFiles []struct{ Path, Content string } `yaml:"write_files"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(strings.TrimPrefix(userData, "#cloud-config\n")), &config))
	for _, f := range config.WriteFiles {
		if strings.HasSuffix(f.Path, suffix) {
			return gzippedText(t, f.Content)
		}
	}
	require.FailNow(t, "the user data writes no file ending in "+suffix)
	return nil
}

func gzippedText(t *testing.T, encoded string) []byte {
	t.Helper()
	zipped, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(t, err)
	r, err := gzip.NewReader(bytes.NewReader(zipped))
	require.NoError(t, err)
	plain, err := io.ReadAll(r)
	require.NoError(t, err)
	return plain
}

func servedHosting(t *testing.T, e *robotclustertest.Env) []map[string]any {
	t.Helper()
	return testutil.Documents(t, zippedFile(t, e.Cloud.SpecFor(t, controlplane.RoleServing).UserData, "/hosting.yaml"))
}

// openedDeployKeys is each item of the Secrets the served hosting manifests seal, opened with the Sealed Secrets key.
func openedDeployKeys(t *testing.T, e *robotclustertest.Env) map[string]string {
	t.Helper()
	sealedKey, ok := e.GitHub.RepoFiles(e.Repo())[robotcluster.SealedSecretsKeyFile]
	require.True(t, ok, "the repository holds no %s", robotcluster.SealedSecretsKeyFile)
	keyPEM := testutil.RecipientDecryptions(t, sealedKey)
	require.Len(t, keyPEM, 1)
	opened := map[string]string{}
	for _, doc := range testutil.Kind(servedHosting(t, e), "KubeInlineManifestConfig") {
		for _, manifest := range testutil.Documents(t, []byte(doc["manifest"].(string))) {
			secret := testutil.Unseal(t, []byte(keyPEM[0]), manifest)
			for item, value := range secret.Data {
				opened[secret.Namespace+"/"+secret.Name+"/"+item] = value
			}
		}
	}
	return opened
}

func authorizedKey(t *testing.T, privatePEM string) string {
	t.Helper()
	signer, err := ssh.ParsePrivateKey([]byte(privatePEM))
	require.NoError(t, err)
	return strings.TrimSpace(string(ssh.MarshalAuthorizedKey(signer.PublicKey())))
}

func TestSubscribe_ArgoCDOnAHostingClusterPostsItsVerdictsToThePlatformWithTheEnrolmentsToken(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)

	var writable []any
	for _, manifest := range e.BuiltManifests() {
		for _, role := range testutil.Kind(testutil.Documents(t, manifest), "Role") {
			if testutil.Field(t, role, "metadata", "namespace") != "argocd" {
				continue
			}
			for _, rule := range testutil.Field(t, role, "rules").([]any) {
				names, _ := rule.(map[string]any)["resourceNames"].([]any)
				writable = append(writable, names...)
			}
		}
	}
	assert.Equal(t, []any{"argocd-notifications-secret"}, writable, "the Secrets the enrolment may write in argocd")
	argocd := testutil.Manifest(t, "argocd", components.Default().Served)
	assert.Contains(t, robotclustertest.GatewayCloudConfig(t, e.Cloud.SpecFor(t, controlplane.RoleGateway).UserData), argocd.TalosName()+".yaml "+argocd.SHA256()+" ",
		"the Argo CD the gateway serves")
	var service struct {
		URL string `yaml:"url"`
	}
	for _, cm := range testutil.Kind(testutil.Documents(t, argocd.Bytes), "ConfigMap") {
		if testutil.Field(t, cm, "metadata", "name") == "argocd-notifications-cm" {
			webhook, _ := testutil.Field(t, cm, "data", "service.webhook.mitstack").(string)
			require.NoError(t, yaml.Unmarshal([]byte(webhook), &service))
		}
	}
	assert.Equal(t, "$platform-url/v1/gitops-notifications", service.URL, "where the served Argo CD posts its verdicts")
}

func TestSubscribe_HostsThePlatformWithAWriteAndAReadOnlyDeployKeyTheInstallCreatedAndSealed(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)
	plane := e.Plane()

	keys := e.GitHub.DeployKeys(e.Repo())
	require.Len(t, keys, 2, "deploy keys on the cluster repository")
	opened := openedDeployKeys(t, e)
	write := opened[components.DeployKeyNamespace+"/"+components.DeployKeySecret+"/"+components.DeployKeyItem]
	read := opened[components.RepositoryCredentialNamespace+"/"+components.RepositoryCredentialName+"/"+components.RepositoryCredentialItem]
	assert.Equal(t, []robotcluster.DeployKey{
		{ID: keys[0].ID, Title: robotcluster.WriteKeyTitle, Key: authorizedKey(t, write), ReadOnly: false},
		{ID: keys[1].ID, Title: robotcluster.ReadKeyTitle, Key: authorizedKey(t, read), ReadOnly: true},
	}, keys, "each deploy key's public half on GitHub, beside the private half the cluster opens")
	require.Equal(t, 1, e.Installed(), "installs")
	assert.True(t, e.RenderedWorker().AppsOnWorkers, "Traefik and the apps run on the worker, and only OpenBao's members on the control plane")
	ingress := e.Cloud.OnlyLoadBalancer(t, plane.RoleSelector(controlplane.RoleIngress))
	assert.Equal(t, []string{"10.0.1.2"}, ingress.TargetIPs, "the ingress load balancer's address targets")
	assert.Empty(t, ingress.TargetSelectors, "the ingress load balancer's label targets")
	assert.Equal(t, []string{plane.RoleSelector(controlplane.RoleNode)}, e.Cloud.OnlyLoadBalancer(t, plane.RoleSelector(controlplane.RoleAPI)).TargetSelectors,
		"the API load balancer's label targets")
	files := e.GitHub.RepoFiles(e.Repo())
	for _, name := range []string{robotcluster.SealKeyFile, robotcluster.SealedSecretsKeyFile, robotcluster.SealedSecretsCertFile} {
		assert.Contains(t, files, name, "the install committed no %s", name)
	}
}

func TestSubscribe_AHostingInstallReplacesTheDeployKeysAnEarlierInstallLeft(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, hostsPlatform(t))
	e.EnsureOrWait("the first subscribe")
	e.GitHub.AddDeployKey(e.Repo(), robotcluster.DeployKey{Title: robotcluster.WriteKeyTitle, Key: "ssh-ed25519 AAAA stale"})
	e.GitHub.AddDeployKey(e.Repo(), robotcluster.DeployKey{Title: "the owner's own key", Key: "ssh-ed25519 AAAA owner", ReadOnly: true})

	require.NoError(t, e.Converge())

	var titles []string
	for _, k := range e.GitHub.DeployKeys(e.Repo()) {
		titles = append(titles, k.Title)
		assert.NotEqual(t, "ssh-ed25519 AAAA stale", k.Key, "the stale key outlived the install")
	}
	assert.ElementsMatch(t, []string{"the owner's own key", robotcluster.WriteKeyTitle, robotcluster.ReadKeyTitle}, titles)
}

func TestObserve_AHostingClusterOutputsItsKeysOnlyAsPGPMessagesToTheRecipient(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)
	obs := e.Observe()
	files := e.GitHub.RepoFiles(e.Repo())

	assert.Equal(t, files[robotcluster.OpenBaoInitFile], obs.Outputs["openbaoInit"])
	certificate := files[robotcluster.SealedSecretsCertFile]
	assert.Equal(t, certificate, obs.Outputs["sealedSecretsCertificate"])
	assert.Contains(t, certificate, "-----BEGIN CERTIFICATE-----")
	sealKey := testutil.RecipientDecryptions(t, obs.Outputs["openbaoSealKey"])
	require.Len(t, sealKey, 1, "openbaoSealKey holds one PGP message")
	sealedSecretsKey := testutil.RecipientDecryptions(t, obs.Outputs["sealedSecretsKey"])
	require.Len(t, sealedSecretsKey, 1, "sealedSecretsKey holds one PGP message")
	assert.Contains(t, sealedSecretsKey[0], "PRIVATE KEY", "sealedSecretsKey opens to the Sealed Secrets key")
	var served string
	for _, doc := range testutil.Kind(servedHosting(t, e), "KubeInlineManifestConfig") {
		if testutil.ManifestName(doc["name"].(string)) == "mitstack-openbao-seal-key" {
			served = doc["manifest"].(string)
		}
	}
	assert.Contains(t, served, "key: "+sealKey[0], "openbaoSealKey opens to the seal key the cluster unseals with")
	for name, value := range obs.Outputs {
		assert.NotContains(t, value, sealKey[0], "the output %s holds the plain seal key", name)
		assert.NotContains(t, value, sealedSecretsKey[0], "the output %s holds the plain Sealed Secrets key", name)
	}
}

var pgpMessage = regexp.MustCompile(`(?s)-----BEGIN PGP MESSAGE-----\n.*?-----END PGP MESSAGE-----\n`)

// messageKeys lists the key id of each public-key session key packet in message, and "a passphrase" for each symmetric
// one, as gpg lists the packets without opening them.
func messageKeys(t *testing.T, message string) []string {
	t.Helper()
	cmd := exec.Command("gpg", "--batch", "--homedir", t.TempDir(), "--list-only", "--list-packets")
	cmd.Stdin = strings.NewReader(message)
	out, err := cmd.Output()
	require.NoError(t, err, "gpg --list-packets")
	var keys []string
	for line := range strings.SplitSeq(string(out), "\n") {
		if _, id, ok := strings.Cut(line, ":pubkey enc packet:"); ok {
			_, keyID, _ := strings.Cut(id, "keyid ")
			keys = append(keys, strings.TrimSpace(keyID))
		}
		if strings.HasPrefix(line, ":symkey enc packet:") {
			keys = append(keys, "a passphrase")
		}
	}
	return keys
}

func TestSubscribe_AHostingClustersTalosSecretsCronJobsCommitTheFourthRecoveryFileAndTheTwoKeysTheBlockWritesAreEncryptedToTheRecipientAlone(t *testing.T) {
	t.Parallel()
	e := hostingOnHel1(t)
	obs := e.Observe()
	files := e.GitHub.RepoFiles(e.Repo())

	for _, name := range []string{talossecrets.SealName, talossecrets.PushName} {
		assert.NotNil(t, e.Argo.Object(testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: components.DeployKeyNamespace, Name: name}),
			"Argo CD holds no CronJob %s", name)
	}
	var recovery []string
	for name := range files {
		if strings.HasSuffix(name, ".asc") && !strings.Contains(name, "/") {
			recovery = append(recovery, name)
		}
	}
	assert.ElementsMatch(t, []string{robotcluster.SealKeyFile, robotcluster.SealedSecretsKeyFile, robotcluster.OpenBaoInitFile, robotcluster.TalosSecretsFile}, recovery,
		"the .asc files at the top of the cluster repository")
	owner, _ := testutil.Recipient(t)
	for _, name := range []string{robotcluster.SealKeyFile, robotcluster.SealedSecretsKeyFile} {
		messages := pgpMessage.FindAllString(files[name], -1)
		require.NotEmpty(t, messages, "%s holds no PGP message", name)
		for i, m := range messages {
			assert.Equal(t, []string{owner.Subkeys[0].PublicKey.KeyIdString()}, messageKeys(t, m), "the keys message %d of %s opens with", i, name)
		}
	}
	assert.Equal(t, files[robotcluster.TalosSecretsFile], obs.Outputs["talosSecrets"], "the cluster's talosSecrets output")
}

func TestObserve_AHostingClusterIsUnknownUntilOpenBaosInitFileIsCommitted(t *testing.T) {
	t.Parallel()
	e := onHel1Server(t, hostsPlatform(t), func(e *robotclustertest.Env) { e.NoOpenBaoInit = true })
	e.SettleHooks(func() bool { return e.Installed() == 1 })
	require.Equal(t, 1, e.Installed(), "the settle ended before the worker was written")
	e.Progress()

	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State)
	assert.Contains(t, obs.StatusDetail, "holds no "+robotcluster.OpenBaoInitFile+" yet")
}

func TestNoSecretLeak_TheDeployKeysPrivateHalvesAppearOnlySealed(t *testing.T) {
	var logs bytes.Buffer
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	e := hostingOnHel1(t)
	obs := e.Observe()

	opened := openedDeployKeys(t, e)
	privates := map[string]string{}
	for _, item := range []string{
		components.DeployKeyNamespace + "/" + components.DeployKeySecret + "/" + components.DeployKeyItem,
		components.RepositoryCredentialNamespace + "/" + components.RepositoryCredentialName + "/" + components.RepositoryCredentialItem,
	} {
		require.Contains(t, opened[item], "OPENSSH PRIVATE KEY", "the cluster opens no private key at %s", item)
		privates[item] = opened[item]
	}
	values := func(m map[string]string) string { return strings.Join(slices.Collect(maps.Values(m)), "\n") }
	var seen []string
	for _, a := range e.Answers() {
		seen = append(seen, a.Detail, values(a.Outputs))
		for _, r := range a.Resources {
			if r.Observe != nil {
				seen = append(seen, r.Observe.StatusDetail, values(r.Observe.Outputs))
			}
		}
	}
	seen = append(seen, logs.String(), obs.StatusDetail, values(obs.Outputs), values(e.GitHub.RepoFiles(e.Repo())),
		robotclustertest.GatewayCloudConfig(t, e.Cloud.SpecFor(t, controlplane.RoleGateway).UserData), e.Cloud.SpecFor(t, controlplane.RoleBuilder).UserData)
	for item, private := range privates {
		body := strings.Join(strings.Split(private, "\n")[1:4], "\n")
		for _, s := range seen {
			assert.NotContains(t, s, body, "the private half of %s leaked", item)
		}
	}
}

func TestSubscribe_RefusesAHostingClusterWithoutARecipientItCanEncryptTo(t *testing.T) {
	t.Parallel()
	for name, recipient := range map[string]string{"none": "", "not a key": "not a key", "a key that cannot encrypt": string(testutil.SignOnlyRecipient(t))} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, hostsPlatform(t), withParam(robotcluster.ParamRecipient, recipient))

			err := e.Ensure()

			require.Error(t, err)
			assert.Contains(t, err.Error(), robotcluster.ParamRecipient)
			assert.Zero(t, e.Changes(), "a refused request changed something")
		})
	}
}

func TestObserve_AHostingClustersRepositoryIsPresentOnlyWithBothDeployKeysAtTheirAccess(t *testing.T) {
	t.Parallel()
	observe := func(e *robotclustertest.Env) contract.Observation {
		obs, err := e.Cluster.Observers()[robotcluster.ResourceRepository].ObserveResource(t.Context(),
			contract.ResourceRef{Name: robotcluster.ResourceRepository, Desired: e.Desired()})
		require.NoError(t, err)
		return obs
	}
	marked := func(e *robotclustertest.Env) {
		e.GitHub.Mark(e.Repo(), clusterrepo.Mark(robotclustertest.Block, hel1Sub)...)
	}
	for _, c := range []struct {
		name   string
		keys   []robotcluster.DeployKey
		state  contract.State
		detail string
	}{
		{name: "no key", state: contract.Absent, detail: robotcluster.WriteKeyTitle},
		{name: "only the write key", keys: []robotcluster.DeployKey{{Title: robotcluster.WriteKeyTitle}}, state: contract.Absent, detail: robotcluster.ReadKeyTitle},
		{name: "a read-only write key", keys: []robotcluster.DeployKey{{Title: robotcluster.WriteKeyTitle, ReadOnly: true}, {Title: robotcluster.ReadKeyTitle, ReadOnly: true}},
			state: contract.Absent, detail: "read-only"},
		{name: "a read key that can write", keys: []robotcluster.DeployKey{{Title: robotcluster.WriteKeyTitle}, {Title: robotcluster.ReadKeyTitle}},
			state: contract.Absent, detail: robotcluster.ReadKeyTitle},
		{name: "both keys at their access", keys: []robotcluster.DeployKey{{Title: robotcluster.WriteKeyTitle}, {Title: robotcluster.ReadKeyTitle, ReadOnly: true}},
			state: contract.Present},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := onHel1Server(t, hostsPlatform(t))
			marked(e)
			for _, k := range c.keys {
				k.Key = "ssh-ed25519 AAAA " + k.Title
				e.GitHub.AddDeployKey(e.Repo(), k)
			}

			obs := observe(e)

			assert.Equal(t, c.state, obs.State, obs.StatusDetail)
			assert.Contains(t, obs.StatusDetail, c.detail)
		})
	}
	t.Run("a cluster that hosts no platform", func(t *testing.T) {
		t.Parallel()
		e := onHel1Server(t)
		marked(e)

		assert.Equal(t, contract.Present, observe(e).State, "a repository without deploy keys")
	})
}

const rolloutFile = "cluster/machine-config-fsn1.yaml"

// clusterAccess reads e's cluster repository through the kit's own GitHub calls.
func clusterAccess(e *robotclustertest.Env) *clusterrepo.Access {
	return &clusterrepo.Access{
		Client: e.Config.GitHubClient("", robotclustertest.GitHubToken),
		Repo:   clusterrepo.For(robotclustertest.Owner, robotclustertest.App),
	}
}

// machineConfigText is size bytes of YAML, as a rollout file holds.
func machineConfigText(size int) string {
	line := "machine:\n  install:\n    disk: /dev/sda\n"
	return strings.Repeat(line, size/len(line)+1)[:size]
}

func TestReadFileAt_ReadsTheRolloutFileOfTheSizeRunnerPool2sValidateReads(t *testing.T) {
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	want := machineConfigText(46656)
	e.GitHub.Plant(e.Repo(), rolloutFile, want)

	got, found, err := robotcluster.ReadFileAt(t.Context(), clusterAccess(e), rolloutFile, "")

	require.NoError(t, err, "reading the 46,656-byte %s", rolloutFile)
	assert.True(t, found, "whether main holds %s", rolloutFile)
	assert.True(t, got == want, "the text read is the file: %d bytes read of %d", len(got), len(want))
}

func TestReadFileAt_ReadsAFileWhoseContentsAnswerPasses64KiBOnMainAndAtACommit(t *testing.T) {
	const callLimit = 64 << 10
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	want := machineConfigText(48 << 10)
	e.GitHub.Plant(e.Repo(), rolloutFile, want)
	access := clusterAccess(e)
	_, answer, err := access.CallLimited(t.Context(), http.MethodGet, "/repos/"+e.Repo()+"/contents/"+rolloutFile, nil, 1<<20)
	require.NoError(t, err)
	require.Greater(t, len(answer), callLimit, "the contents answer in GitHub's default media type")

	for name, ref := range map[string]string{"on main": "", "at main's head": e.GitHub.Head(e.Repo())} {
		t.Run(name, func(t *testing.T) {
			got, found, err := robotcluster.ReadFileAt(t.Context(), access, rolloutFile, ref)

			require.NoError(t, err, "reading %s at ref %q", rolloutFile, ref)
			assert.True(t, found, "whether ref %q holds %s", ref, rolloutFile)
			assert.True(t, got == want, "the text read at ref %q is the file: %d bytes read of %d", ref, len(got), len(want))
		})
	}
}

func TestReadFileAt_AFilePastTheReadsBoundIsAnErrorNamingThePathAndTheBoundAndSayingTheAnswerWasCutShort(t *testing.T) {
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	e.GitHub.Plant(e.Repo(), rolloutFile, machineConfigText(robotclustertest.ContentsLimit+1))

	_, _, err := robotcluster.ReadFileAt(t.Context(), clusterAccess(e), rolloutFile, "")

	require.Error(t, err, "reading a file of %d bytes", robotclustertest.ContentsLimit+1)
	assert.Contains(t, err.Error(), rolloutFile)
	assert.Contains(t, err.Error(), strconv.Itoa(robotclustertest.ContentsLimit))
	assert.Contains(t, err.Error(), "cut short")
}

func TestReadFileAt_APathTheRepositoryLacksIsNotFoundWithNoError(t *testing.T) {
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)

	got, found, err := robotcluster.ReadFileAt(t.Context(), clusterAccess(e), rolloutFile, "")

	require.NoError(t, err, "reading %s, which the repository lacks", rolloutFile)
	assert.False(t, found, "whether main holds %s", rolloutFile)
	assert.Empty(t, got)
}
