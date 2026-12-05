package externalsecrets

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	esv1 "github.com/external-secrets/external-secrets/apis/externalsecrets/v1"
	"github.com/external-secrets/external-secrets/runtime/template"
)

// The kit's root test writes the cases to casesEnv and reads the results from resultsEnv.
const (
	casesEnv   = "EXTERNAL_SECRET_CASES"
	resultsEnv = "EXTERNAL_SECRET_RESULTS"
)

type engineCase struct {
	Source         string            `json:"source"`
	ExternalSecret json.RawMessage   `json:"externalSecret"`
	Data           map[string]string `json:"data"`
}

type engineResult struct {
	Source      string            `json:"source"`
	Name        string            `json:"name"`
	Type        string            `json:"type"`
	Data        map[string]string `json:"data"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	Error       string            `json:"error"`
}

// TestRenderTheKitsCasesThroughTheEngine renders each ExternalSecret the kit's root test hands over as the controller's ApplyTemplate does.
func TestRenderTheKitsCasesThroughTheEngine(t *testing.T) {
	casesPath, resultsPath := os.Getenv(casesEnv), os.Getenv(resultsEnv)
	require.NotEmpty(t, casesPath, "%s is unset: the kit's root test TestExternalSecretTemplates runs this one", casesEnv)
	require.NotEmpty(t, resultsPath, "%s is unset: the kit's root test TestExternalSecretTemplates runs this one", resultsEnv)
	raw, err := os.ReadFile(casesPath)
	require.NoError(t, err)
	var cases []engineCase
	require.NoError(t, json.Unmarshal(raw, &cases))

	results := make([]engineResult, 0, len(cases))
	for _, c := range cases {
		results = append(results, render(c))
	}

	out, err := json.Marshal(results)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(resultsPath, out, 0o600))
}

func render(c engineCase) engineResult {
	result := engineResult{Source: c.Source}
	var es esv1.ExternalSecret
	if err := yaml.UnmarshalStrict(c.ExternalSecret, &es); err != nil {
		result.Error = fmt.Sprintf("the ExternalSecret does not decode as external-secrets.io/v1: %v", err)
		return result
	}
	result.Name = es.Name
	secret, err := applyTemplate(&es, bytesOf(c.Data))
	if err != nil {
		result.Error = err.Error()
		return result
	}
	result.Type = string(secret.Type)
	result.Data = stringsOf(secret.Data)
	result.Labels = secret.Labels
	result.Annotations = secret.Annotations
	return result
}

// applyTemplate follows the controller's ApplyTemplate for a Secret it creates, which holds no templateFrom.
func applyTemplate(es *esv1.ExternalSecret, dataMap map[string][]byte) (*corev1.Secret, error) {
	secret := &corev1.Secret{Data: map[string][]byte{}}
	secret.Labels, secret.Annotations = map[string]string{}, map[string]string{}
	tpl := es.Spec.Target.Template
	if tpl == nil {
		maps.Insert(secret.Data, maps.All(dataMap))
		return secret, nil
	}
	defaultAsTheCRDDoes(tpl)
	if err := esv1.ValidateSecretTemplate(tpl); err != nil {
		return nil, fmt.Errorf("the template is invalid: %w", err)
	}
	if len(tpl.TemplateFrom) > 0 {
		return nil, fmt.Errorf("the template reads templateFrom, which this test cannot fetch")
	}
	if tpl.Type != "" {
		secret.Type = tpl.Type
	}
	if tpl.MergePolicy == esv1.MergePolicyMerge || len(tpl.Data) == 0 {
		maps.Insert(secret.Data, maps.All(dataMap))
	}
	execute, err := template.EngineForVersion(tpl.EngineVersion)
	if err != nil {
		return nil, fmt.Errorf("no engine for version %q: %w", tpl.EngineVersion, err)
	}
	targets := []struct {
		name      string
		templates map[string]string
	}{
		{esv1.TemplateTargetData, tpl.Data},
		{esv1.TemplateTargetLabels, tpl.Metadata.Labels},
		{esv1.TemplateTargetAnnotations, tpl.Metadata.Annotations},
	}
	for _, target := range targets {
		err := execute(bytesOf(target.templates), dataMap, esv1.TemplateScopeValues, target.name, secret, esv1.ExternalSecretDecodeNone)
		if err != nil {
			return nil, fmt.Errorf("executing the %s template: %w", target.name, err)
		}
	}
	return secret, nil
}

// defaultAsTheCRDDoes sets the defaults the ExternalSecret CRD's schema gives an unset template field.
func defaultAsTheCRDDoes(tpl *esv1.ExternalSecretTemplate) {
	if tpl.EngineVersion == "" {
		tpl.EngineVersion = esv1.TemplateEngineV2
	}
	if tpl.MergePolicy == "" {
		tpl.MergePolicy = esv1.MergePolicyReplace
	}
}

func bytesOf(m map[string]string) map[string][]byte {
	out := make(map[string][]byte, len(m))
	for k, v := range m {
		out[k] = []byte(v)
	}
	return out
}

func stringsOf(m map[string][]byte) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = string(v)
	}
	return out
}
