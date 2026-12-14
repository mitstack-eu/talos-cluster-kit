package talosclusterkit

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
	"golang.org/x/mod/modfile"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// engineModule is the nested module that runs external-secrets' own template engine, kept apart so the kit's go.mod
// carries none of it.
const (
	engineModule        = "externalsecrets"
	engineRuntimeModule = "github.com/external-secrets/external-secrets/runtime"
	engineImage         = "ghcr.io/external-secrets/external-secrets:"
	engineTest          = "^TestRenderTheKitsCasesThroughTheEngine$"
	casesEnv            = "EXTERNAL_SECRET_CASES"
	resultsEnv          = "EXTERNAL_SECRET_RESULTS"
	// generatedPassword stands in for what a Password generator hands an ExternalSecret.
	generatedPassword = "Gen3rated0Passw0rd4Te5tsOnly0042"
	// storedValue stands in for what a SecretStore hands an ExternalSecret.
	storedValue = `{"auths":{}}`
)

type engineCase struct {
	Source         string            `json:"source"`
	ExternalSecret map[string]any    `json:"externalSecret"`
	Data           map[string]string `json:"data"`
}

type engineResult struct {
	Source string            `json:"source"`
	Name   string            `json:"name"`
	Data   map[string]string `json:"data"`
	Error  string            `json:"error"`
}

var (
	engineOnce    sync.Once
	engineResults []engineResult
	engineErr     error
)

// renderedThroughTheEngine runs every ExternalSecret the kit renders through the engine once per process.
func renderedThroughTheEngine(t *testing.T) []engineResult {
	t.Helper()
	cases := externalSecretCases(t)
	engineOnce.Do(func() { engineResults, engineErr = runEngine(cases) })
	require.NoError(t, engineErr)
	require.Len(t, engineResults, len(cases), "the engine returned a result per ExternalSecret")
	return engineResults
}

func externalSecretCases(t *testing.T) []engineCase {
	t.Helper()
	docs := append(renderedDocs(t), signatureLoginDocs(t)...)
	var cases []engineCase
	for _, d := range docs {
		if d.doc["kind"] != "ExternalSecret" {
			continue
		}
		cases = append(cases, engineCase{Source: d.String(), ExternalSecret: d.doc, Data: engineInputs(t, d, docs)})
	}
	require.NotEmpty(t, cases, "the kit renders ExternalSecrets")
	return cases
}

// signatureLoginDocs is the signature policy for a private registry, whose pull Secret copies the rendered set holds none of.
func signatureLoginDocs(t *testing.T) []renderedDoc {
	t.Helper()
	manifests, err := components.SignaturePolicy(privateSigners, "")
	require.NoError(t, err)
	var docs []renderedDoc
	for _, m := range manifests {
		for _, doc := range testutil.Documents(t, m.Bytes) {
			docs = append(docs, renderedDoc{doc, "signature policy for a private registry"})
		}
	}
	return docs
}

// engineInputs is the data map the controller hands the template: each key a SecretStore or a Password generator gives.
func engineInputs(t *testing.T, es renderedDoc, docs []renderedDoc) map[string]string {
	t.Helper()
	inputs := map[string]string{}
	if data, ok := testutil.Field(t, es.doc, "spec").(map[string]any)["data"].([]any); ok {
		for _, item := range data {
			inputs[item.(map[string]any)["secretKey"].(string)] = storedValue
		}
	}
	dataFrom, _ := testutil.Field(t, es.doc, "spec").(map[string]any)["dataFrom"].([]any)
	for _, item := range dataFrom {
		generator, ok := item.(map[string]any)["sourceRef"].(map[string]any)["generatorRef"].(map[string]any)
		require.True(t, ok, "%s: only a generatorRef in dataFrom has keys this test can name", es)
		require.Equal(t, "Password", generator["kind"], "%s: only a Password generator's keys are known to this test", es)
		for _, key := range passwordKeys(t, es, generator["name"].(string), docs) {
			inputs[key] = generatedPassword
		}
	}
	return inputs
}

func passwordKeys(t *testing.T, es renderedDoc, name string, docs []renderedDoc) []string {
	t.Helper()
	namespace := testutil.Field(t, es.doc, "metadata", "namespace")
	for _, d := range docs {
		metadata := d.doc["metadata"].(map[string]any)
		if d.doc["kind"] != "Password" || metadata["name"] != name || metadata["namespace"] != namespace {
			continue
		}
		keys, ok := testutil.Field(t, d.doc, "spec").(map[string]any)["secretKeys"].([]any)
		if !ok {
			return []string{"password"}
		}
		out := make([]string, len(keys))
		for i, k := range keys {
			out[i] = k.(string)
		}
		return out
	}
	require.Failf(t, "no Password generator", "%s names Password %s/%s, which the kit does not render", es, namespace, name)
	return nil
}

func runEngine(cases []engineCase) ([]engineResult, error) {
	dir, err := os.MkdirTemp("", "external-secret-cases")
	if err != nil {
		return nil, fmt.Errorf("making a directory for the engine's cases: %w", err)
	}
	defer os.RemoveAll(dir)
	casesPath, resultsPath := filepath.Join(dir, "cases.json"), filepath.Join(dir, "results.json")
	raw, err := json.Marshal(cases)
	if err != nil {
		return nil, fmt.Errorf("encoding the engine's cases: %w", err)
	}
	if err := os.WriteFile(casesPath, raw, 0o600); err != nil {
		return nil, fmt.Errorf("writing the engine's cases: %w", err)
	}
	cmd := exec.Command(goTool(), "test", "-tags", "enginecases", "-count=1", "-run", engineTest, ".")
	cmd.Dir = engineModule
	cmd.Env = append(os.Environ(), casesEnv+"="+casesPath, resultsEnv+"="+resultsPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("go test in %s: %w\n%s", engineModule, err, out)
	}
	raw, err = os.ReadFile(resultsPath)
	if err != nil {
		return nil, fmt.Errorf("reading the engine's results: %w", err)
	}
	var results []engineResult
	if err := json.Unmarshal(raw, &results); err != nil {
		return nil, fmt.Errorf("decoding the engine's results: %w", err)
	}
	return results, nil
}

// goTool is the go command that runs this test, which the go command names through GOROOT.
func goTool() string {
	if root := os.Getenv("GOROOT"); root != "" {
		return filepath.Join(root, "bin", "go")
	}
	return "go"
}

func TestExternalSecretTemplates_EveryOneTheKitRendersRendersThroughExternalSecretsOwnEngine(t *testing.T) {
	results := renderedThroughTheEngine(t)

	for _, r := range results {
		assert.Empty(t, r.Error, "%s: the external-secrets controller refuses this ExternalSecret's template", r.Source)
		assert.NotEmpty(t, r.Data, "%s: the Secret the controller writes holds no data", r.Source)
	}
}

func TestExternalSecretTemplates_HarborsRegistryLoginIsABcryptHtpasswdLineForItsGeneratedPassword(t *testing.T) {
	results := renderedThroughTheEngine(t)

	var registry *engineResult
	for i := range results {
		if results[i].Name == "harbor-registry-credentials" {
			registry = &results[i]
		}
	}
	require.NotNil(t, registry, "the kit renders the ExternalSecret harbor-registry-credentials")
	require.Empty(t, registry.Error)
	assert.Equal(t, generatedPassword, registry.Data["REGISTRY_PASSWD"], "Harbor's core logs in to its registry with the generated password")
	user, hash, found := strings.Cut(registry.Data["REGISTRY_HTPASSWD"], ":")
	require.True(t, found, "REGISTRY_HTPASSWD = %q; want user:hash", registry.Data["REGISTRY_HTPASSWD"])
	assert.Equal(t, "harbor_registry_user", user, "the user Harbor's core logs in to its registry as")
	assert.NoError(t, bcrypt.CompareHashAndPassword([]byte(hash), []byte(generatedPassword)),
		"Harbor's registry accepts only a bcrypt htpasswd line, which must match the generated password")
}

func TestExternalSecretTemplates_TheEngineIsTheReleaseTheClusterRuns(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(engineModule, "go.mod"))
	require.NoError(t, err)
	mod, err := modfile.Parse("go.mod", raw, nil)
	require.NoError(t, err)

	tags := map[string]bool{}
	tag := regexp.MustCompile(regexp.QuoteMeta(engineImage) + `([^@"\s]+)`)
	for _, manifest := range renderedManifests(t) {
		for _, m := range tag.FindAllSubmatch(manifest, -1) {
			tags[string(m[1])] = true
		}
	}
	var pinned string
	for _, r := range mod.Require {
		if r.Mod.Path == engineRuntimeModule {
			require.NotEmpty(t, r.Syntax.Suffix, "the %s require names its release in a comment", engineRuntimeModule)
			pinned = strings.TrimSpace(strings.TrimPrefix(r.Syntax.Suffix[0].Token, "//"))
		}
	}

	require.Len(t, tags, 1, "the kit runs one external-secrets release: %v", tags)
	for running := range tags {
		assert.Equal(t, running, pinned, "the engine module's %s require names the release the cluster runs in its comment", engineRuntimeModule)
	}
}
