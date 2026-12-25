// Each exception links an upstream proof and names a finding on a file the kit still renders, probes with or ships.
package talosclusterkit

import (
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

type settingsException struct {
	Rule    string `yaml:"rule"`
	Object  string `yaml:"object"`
	Reason  string `yaml:"reason"`
	Proof   string `yaml:"proof"`
	Expires string `yaml:"expires"`
}

// The probe the node report dry-runs to prove Pod Security refuses a privileged pod; it never runs.
const refusedAdmissionProbe = "report/admission/pod-security-restricted.yaml"

// reviewedExceptions are the rule and file of each high or critical settings finding the owner reviewed, keyed on
// the Trivy rule that reports it.
var reviewedExceptions = [][2]string{
	{"trivy:KSV-0005", "components/cilium/cilium.yaml"},
	{"trivy:KSV-0005", "components/istio/istio-cni.yaml"},
	{"trivy:KSV-0005", "components/istio/ztunnel.yaml"},
	{"trivy:KSV-0041", "components/cert-manager/cert-manager.yaml"},
	{"trivy:KSV-0056", "components/cert-manager/cert-manager.yaml"},
	{"trivy:KSV-0017", refusedAdmissionProbe},
}

// definedValueExceptions key each finding on a value an upstream specification defines to the text its rendered manifest
// must hold, or to none for Go source, whose package's own tests prove the value it sends or checks.
var definedValueExceptions = map[[2]string]string{
	{"gitleaks:generic-api-key", "components/harbor/harbor.yaml"}:                     "checksum/secret",
	{"semgrep:kit.security.semgrep.go.go-weak-hash", "packagecache/npm.go"}:           "",
	{"semgrep:kit.security.semgrep.go.go-weak-hash", "cmd/scratch-cluster/harbor.go"}: "",
}

func securityExceptions(t *testing.T) []settingsException {
	t.Helper()
	raw, err := os.ReadFile("security/exceptions.yaml")
	require.NoError(t, err, "the kit keeps its reviewed exceptions in security/exceptions.yaml, the file the Go template's gates read")
	var file struct {
		Exceptions []settingsException `yaml:"exceptions"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &file))
	return file.Exceptions
}

func TestSecurityExceptions_HoldOnlyTheReviewedSettingsAndTheValuesUpstreamDefinesEachProvenUpstream(t *testing.T) {
	var held [][2]string
	for _, e := range securityExceptions(t) {
		held = append(held, [2]string{e.Rule, e.Object})
		assert.NotContains(t, e.Proof, "github.com/mitstack-eu/", "%s on %s links an upstream proof, not mitstack's own", e.Rule, e.Object)
	}

	assert.ElementsMatch(t, slices.AppendSeq(slices.Clone(reviewedExceptions), maps.Keys(definedValueExceptions)), held,
		"no Go module, image or other finding is excepted")
}

func TestSecurityExceptions_EachNamesAFileTheKitStillRendersProbesWithOrHoldsTheDefinedValueIn(t *testing.T) {
	var rendered []string
	for _, set := range []components.Set{components.Default(), components.HostingServed()} {
		for _, m := range slices.Concat(set.Served, set.Inline) {
			rendered = append(rendered, m.Path)
		}
	}
	require.NotEmpty(t, rendered)

	for _, e := range securityExceptions(t) {
		raw, _ := os.ReadFile(e.Object)
		value, defined := definedValueExceptions[[2]string{e.Rule, e.Object}]
		switch {
		case e.Object == refusedAdmissionProbe:
			assert.NotEmpty(t, raw, "the node report's refused probe %s is still in the kit", e.Object)
		case defined:
			assert.NotEmpty(t, raw, "%s on %s names a file the kit still ships", e.Rule, e.Object)
			if value != "" {
				assert.Contains(t, string(raw), value, "%s on %s still holds the value its proof defines", e.Rule, e.Object)
			}
		default:
			assert.Contains(t, rendered, e.Object, "%s on %s names a file a component set renders", e.Rule, e.Object)
		}
	}
}

// Each probe breaks only the rule it proves admission refuses, so the settings scan finds nothing else in it.
func TestAdmissionProbes_EachProbeRunsItsContainersOnAReadOnlyRootFilesystem(t *testing.T) {
	probes, err := filepath.Glob("report/admission/*.yaml")
	require.NoError(t, err)
	require.Contains(t, probes, refusedAdmissionProbe)

	type podSpec struct {
		Containers []struct {
			Name            string `yaml:"name"`
			SecurityContext struct {
				ReadOnlyRootFilesystem bool `yaml:"readOnlyRootFilesystem"`
			} `yaml:"securityContext"`
		} `yaml:"containers"`
	}
	for _, probe := range probes {
		raw, err := os.ReadFile(probe)
		require.NoError(t, err)
		var object struct {
			Spec struct {
				podSpec  `yaml:",inline"`
				Template struct {
					Spec podSpec `yaml:"spec"`
				} `yaml:"template"`
			} `yaml:"spec"`
		}
		require.NoError(t, yaml.Unmarshal(raw, &object))
		containers := slices.Concat(object.Spec.Containers, object.Spec.Template.Spec.Containers)

		require.NotEmpty(t, containers, "%s is a pod or a workload with containers", probe)
		for _, c := range containers {
			assert.True(t, c.SecurityContext.ReadOnlyRootFilesystem, "%s runs container %s on a read-only root filesystem", probe, c.Name)
		}
	}
}

// The template refuses a settings exception expiring more than a year ahead, so each is reviewed again every year.
func TestSecurityExceptions_EachGivesItsReasonAnHTTPSProofAndAnExpiryWithinAYear(t *testing.T) {
	today := time.Now().UTC().Truncate(24 * time.Hour)

	for _, e := range securityExceptions(t) {
		assert.NotEmpty(t, e.Reason, "%s on %s says why", e.Rule, e.Object)
		proof, err := url.Parse(e.Proof)
		assert.True(t, err == nil && proof.Scheme == "https" && proof.Host != "", "%s on %s links its proof over https: %q", e.Rule, e.Object, e.Proof)
		expires, err := time.Parse(time.DateOnly, e.Expires)
		require.NoError(t, err, "%s on %s expires on a YYYY-MM-DD date", e.Rule, e.Object)
		assert.False(t, expires.Before(today), "%s on %s expired on %s", e.Rule, e.Object, e.Expires)
		assert.False(t, expires.After(today.AddDate(1, 0, 0)), "%s on %s expires %s, more than a year ahead", e.Rule, e.Object, e.Expires)
	}
}
