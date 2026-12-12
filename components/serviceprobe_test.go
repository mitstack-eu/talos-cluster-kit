package components_test

// The objects a cluster keeps refreshing so its node report can tell whether External Secrets, cert-manager and Sealed
// Secrets work.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func serviceProbe(t *testing.T) []map[string]any {
	t.Helper()
	manifests, err := components.HostingServed().ServiceProbe()
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests the probe renders")
	docs := testutil.Documents(t, manifests[0].Bytes)
	for _, doc := range testutil.Kind(docs, "Secret") {
		assert.Fail(t, "a Secret in the cluster repository", "%v", doc["metadata"])
	}
	return docs
}

func minutes(t *testing.T, doc any, path ...string) float64 {
	t.Helper()
	length, err := time.ParseDuration(testutil.Field(t, doc, path...).(string))
	require.NoError(t, err)
	return length.Minutes()
}

func TestServiceProbe_RenewsATestCertificateEveryQuarterOfAnHourAndCopiesItsPublicHalfEveryFiveMinutes(t *testing.T) {
	docs := serviceProbe(t)

	certificate := testutil.Kind(docs, "Certificate")[0]
	issuer := testutil.Kind(docs, "Issuer")[0]
	assert.Equal(t, map[string]any{"selfSigned": map[string]any{}}, issuer["spec"], "no other authority has to answer for a renewal")
	assert.Equal(t, testutil.Field(t, issuer, "metadata", "name"), testutil.Field(t, certificate, "spec", "issuerRef", "name"))
	assert.InDelta(t, 15, minutes(t, certificate, "spec", "duration")-minutes(t, certificate, "spec", "renewBefore"), 0, "minutes from one issue to the next")
	assert.EqualValues(t, 1, testutil.Field(t, certificate, "spec", "revisionHistoryLimit"), "the finished requests kept")

	copied, store := testutil.Kind(docs, "ExternalSecret")[0], testutil.Kind(docs, "SecretStore")[0]
	assert.InDelta(t, 5, minutes(t, copied, "spec", "refreshInterval"), 0, "minutes between two refreshes")
	assert.Equal(t, testutil.Field(t, store, "metadata", "name"), testutil.Field(t, copied, "spec", "secretStoreRef", "name"))
	assert.Equal(t, components.ServiceProbeNamespace, testutil.Field(t, store, "spec", "provider", "kubernetes", "remoteNamespace"))
	data := testutil.Field(t, copied, "spec", "data").([]any)
	require.Len(t, data, 1, "what the copy holds")
	assert.Equal(t, map[string]any{"key": testutil.Field(t, certificate, "spec", "secretName"), "property": "tls.crt"}, testutil.Field(t, data[0], "remoteRef"))
}

func TestServiceProbe_GrantsTheReportAListOfItsOwnObjectsAndTheCopysReaderTheTestCertificateAlone(t *testing.T) {
	docs := serviceProbe(t)

	grants := map[any]any{}
	for _, binding := range testutil.Kind(docs, "RoleBinding") {
		subjects := testutil.Field(t, binding, "subjects").([]any)
		require.Len(t, subjects, 1)
		role := testutil.Named(t, docs, "Role", testutil.Field(t, binding, "roleRef", "name").(string))
		account := testutil.Field(t, subjects[0], "namespace").(string) + "/" + testutil.Field(t, subjects[0], "name").(string)
		grants[account] = testutil.Field(t, role, "rules")
	}

	reader := testutil.Field(t, testutil.Kind(docs, "SecretStore")[0], "spec", "provider", "kubernetes", "auth", "serviceAccount", "name").(string)
	assert.Equal(t, map[any]any{
		"mitstack-node/mitstack-node-report": []any{
			map[string]any{"apiGroups": []any{"cert-manager.io"}, "resources": []any{"certificates"}, "verbs": []any{"list"}},
			map[string]any{"apiGroups": []any{"bitnami.com"}, "resources": []any{"sealedsecrets"}, "verbs": []any{"list"}}},
		components.ServiceProbeNamespace + "/" + reader: []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"},
			"resourceNames": []any{testutil.Field(t, testutil.Kind(docs, "Certificate")[0], "spec", "secretName")}, "verbs": []any{"get"}}},
	}, grants)
	assert.Empty(t, testutil.Kind(docs, "ClusterRole"), "a grant beyond the probe's namespace")
	for _, doc := range docs {
		if doc["kind"] != "Namespace" {
			assert.Equal(t, components.ServiceProbeNamespace, testutil.Field(t, doc, "metadata", "namespace"), "%v %v", doc["kind"], doc["metadata"])
		}
	}
}

func TestServiceProbe_AProbeThatFailsDegradesNoArgoCDApplicationSoTheClusterStillSettles(t *testing.T) {
	docs := serviceProbe(t)

	for _, kind := range []string{"Certificate", "SecretStore", "ExternalSecret", "Issuer"} {
		probed := testutil.Kind(docs, kind)
		require.Len(t, probed, 1, kind)
		assert.Equal(t, "true", testutil.Labels(t, probed[0], "metadata", "annotations")["argocd.argoproj.io/ignore-healthcheck"], kind)
	}
}

func TestServiceProbe_ASetRunningNoOpenBaoRendersNone(t *testing.T) {
	manifests, err := components.Default().ServiceProbe()

	require.NoError(t, err)
	assert.Empty(t, manifests)
}
