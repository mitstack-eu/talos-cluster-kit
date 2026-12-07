package components_test

// The hourly Job that logs in to OpenBao as its own service account and keeps it at the kit's declared policies and
// roles, and the sealed root token the owner's step hands it once.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/pem"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const setupRootToken = "s.setup-test-root-token"

func setupDocs(t *testing.T) []map[string]any {
	t.Helper()
	manifests, err := components.HostingServed().OpenBaoSetup(snapshotSubscription, testutil.InitRepository, testutil.ToolsImage)
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests the setup renders")
	assert.Equal(t, components.OpenBaoSetupName, manifests[0].Name)
	return testutil.Documents(t, manifests[0].Bytes)
}

// mountedFrom maps each mount path of container to the kind and name of the volume's source, as "secret <name>".
func mountedFrom(t *testing.T, pod, container map[string]any) map[string]string {
	t.Helper()
	sources, mounted := map[string]string{}, map[string]string{}
	for _, v := range testutil.Field(t, pod, "volumes").([]any) {
		for kind, field := range map[string]string{"secret": "secretName", "configMap": "name"} {
			if source, ok := v.(map[string]any)[kind]; ok {
				sources[testutil.Field(t, v, "name").(string)] = kind + " " + testutil.Field(t, source, field).(string)
			}
		}
	}
	for _, m := range container["volumeMounts"].([]any) {
		mounted[testutil.Field(t, m, "mountPath").(string)] = sources[testutil.Field(t, m, "name").(string)]
	}
	return mounted
}

func TestOpenBaoSetup_ASetRunningOpenBaoRendersAnHourlyJobLoggingInAsItsServiceAccountThatMountsTheOpenedRootTokenWhenThereIsOne(t *testing.T) {
	docs := setupDocs(t)

	cronJob := testutil.Named(t, docs, "CronJob", components.OpenBaoSetupName)
	pod := testutil.Field(t, cronJob, "spec", "jobTemplate", "spec", "template", "spec").(map[string]any)
	container := testutil.Field(t, pod, "containers", "0").(map[string]any)
	env := testutil.ContainerEnv(t, container)
	assert.Equal(t, openbaoinit.DeployKeyNamespace, testutil.Field(t, cronJob, "metadata", "namespace"))
	assert.Equal(t, "@hourly", testutil.Field(t, cronJob, "spec", "schedule"))
	assert.Equal(t, "Replace", testutil.Field(t, cronJob, "spec", "concurrencyPolicy"), "the setup never runs twice at once, and a run stuck on a lost node holds back no later run")
	assert.Equal(t, snapshotSubscription, testutil.Labels(t, cronJob, "metadata", "labels")["mitstack.dev/subscription"],
		"the node report lists the setup with its last success and newest failure")
	assert.Equal(t, "talos-cluster-kit", testutil.Labels(t, cronJob, "spec", "jobTemplate", "metadata", "labels")["mitstack.dev/rendered-by"],
		"the node report carries the message of the setup's failed pod")
	assert.Equal(t, openbaoinit.SetupServiceAccount, pod["serviceAccountName"], "the account the setup role binds")
	assert.Equal(t, testutil.ToolsImage, container["image"])
	assert.Equal(t, "FallbackToLogsOnError", container["terminationMessagePolicy"], "the setup's failure reason is the end of its log")
	assert.Equal(t, openbaoinit.SetupRole, env["MITSTACK_OPENBAO_SETUP_ROLE"])
	assert.JSONEq(t, openbaoinit.Declared(), env["MITSTACK_OPENBAO_DECLARED"], "the declaration the setup keeps OpenBao at")
	assert.Equal(t, components.RepositorySSHURL(testutil.InitRepository), env["MITSTACK_REPOSITORY_URL"])
	assert.Equal(t, openbaoinit.RootTokenFile, env["MITSTACK_ROOT_TOKEN_PATH"])
	assert.Equal(t, openbaoinit.CertificateFile, env["MITSTACK_CERTIFICATE_PATH"])
	mounted := mountedFrom(t, pod, container)
	for variable, want := range map[string]string{
		"MITSTACK_DEPLOY_KEY_FILE":  "secret " + openbaoinit.DeployKeySecret + "/" + openbaoinit.DeployKeyItem,
		"MITSTACK_KNOWN_HOSTS_FILE": "configMap mitstack-openbao-init/known_hosts",
		"MITSTACK_RECIPIENT_FILE":   "configMap mitstack-openbao-init/recipient.asc",
		"MITSTACK_OPENBAO_CA":       "configMap openbao-ca/ca.crt",
		"MITSTACK_ROOT_TOKEN_FILE":  "secret " + openbaoinit.RootTokenSecret + "/" + openbaoinit.RootTokenItem,
	} {
		assert.Equal(t, want, mounted[filepath.Dir(env[variable])]+"/"+filepath.Base(env[variable]), "%s=%s", variable, env[variable])
	}
	rootToken := testutil.Item(t, pod, "root-token", "volumes")
	assert.Equal(t, true, testutil.Field(t, rootToken, "secret", "optional"), "the setup runs before and after the owner's step")
	jwt := testutil.Item(t, pod, "openbao-token", "volumes")
	assert.Equal(t, filepath.Base(env["MITSTACK_OPENBAO_JWT_FILE"]),
		testutil.Field(t, jwt, "projected", "sources", "0", "serviceAccountToken", "path"), "the service account token the setup logs in with")
	assert.Empty(t, testutil.Kind(docs, "Secret"), "the setup renders no Secret")
	assert.Empty(t, testutil.Kind(docs, "ConfigMap"), "the setup reads the init Job's ConfigMap and renders none")
}

func TestOpenBaoSetup_ASetRunningNoOpenBaoRendersNoSetupJob(t *testing.T) {
	manifests, err := components.Default().OpenBaoSetup(snapshotSubscription, testutil.InitRepository, testutil.ToolsImage)

	require.NoError(t, err)
	assert.Empty(t, manifests, "a cluster that hosts no platform runs no OpenBao to set up")
}

func TestOpenBaoSetup_RefusesInputsTheJobCannotRunWith(t *testing.T) {
	for name, tc := range map[string]struct {
		subscription, repository, image, want string
	}{
		"a subscription a label cannot carry": {"sub 1", testutil.InitRepository, testutil.ToolsImage, `subscription "sub 1"`},
		"a repository with no owner":          {snapshotSubscription, "shop-cluster", testutil.ToolsImage, `repository "shop-cluster" is not owner/name`},
		"a tools image named by tag alone":    {snapshotSubscription, testutil.InitRepository, "ghcr.io/x/tools:v1", "tools image"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := components.HostingServed().OpenBaoSetup(tc.subscription, tc.repository, tc.image)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestSealRootToken_SealsTheTokenSoOnlyTheSetupJobsSecretOpensItAndNamesTheCertificateItWasSealedTo(t *testing.T) {
	_, keyPEM, certPEM := testutil.SealedSecretsKeyPair(t)

	sealed, err := components.SealRootToken(certPEM, []byte(setupRootToken))

	require.NoError(t, err)
	docs := testutil.Documents(t, sealed)
	require.Len(t, docs, 1, "the documents the sealed root token holds")
	doc := testutil.Named(t, docs, "SealedSecret", openbaoinit.RootTokenSecret)
	assert.Equal(t, openbaoinit.DeployKeyNamespace, testutil.Field(t, doc, "metadata", "namespace"))
	block, _ := pem.Decode(certPEM)
	sum := sha256.Sum256(block.Bytes)
	assert.Equal(t, hex.EncodeToString(sum[:]), testutil.Field(t, doc, "metadata", "annotations", openbaoinit.SealedToAnnotation),
		"the certificate the setup Job compares with the repository's")
	value := testutil.Field(t, doc, "spec", "encryptedData", openbaoinit.RootTokenItem).(string)
	opened, err := components.Open(keyPEM, openbaoinit.DeployKeyNamespace, openbaoinit.RootTokenSecret, value)
	require.NoError(t, err)
	assert.Equal(t, setupRootToken, string(opened))
	_, err = components.Open(keyPEM, openbaoinit.DeployKeyNamespace, openbaoinit.DeployKeySecret, value)
	assert.Error(t, err, "another Secret in the namespace opens the root token")
	assert.NotContains(t, string(sealed), setupRootToken, "the manifest holds the root token in the clear")
}

func TestSealRootToken_RefusesATokenOrCertificateItCannotSeal(t *testing.T) {
	_, _, certPEM := testutil.SealedSecretsKeyPair(t)
	for name, tc := range map[string]struct {
		certificate []byte
		token, want string
	}{
		"an empty token":               {certPEM, "", "the root token is empty"},
		"a token holding a space":      {certPEM, "s.root token", "the root token holds a character"},
		"a certificate that is no PEM": {[]byte("not a certificate"), setupRootToken, "certificate"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := components.SealRootToken(tc.certificate, []byte(tc.token))

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
