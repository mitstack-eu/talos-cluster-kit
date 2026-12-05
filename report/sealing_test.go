package report_test

// A cluster that holds a token sealed to it reports the public certificate its Sealed Secrets controller seals to, and
// the operator takes that certificate only from a report of the cluster's own subscription.

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func sealedSecretsDocuments(t *testing.T) []map[string]any {
	t.Helper()
	for _, m := range components.HostingServed().Served {
		if m.Name == "sealed-secrets" {
			return testutil.Documents(t, m.Bytes)
		}
	}
	require.FailNow(t, "the kit serves no sealed-secrets manifest")
	return nil
}

// proxiedService is the Service proxy's name for the kit's Sealed Secrets Service, carrying its one port's name, since
// the API server finds no endpoint for an empty port name when the Service's port is named.
func proxiedService(t *testing.T) string {
	t.Helper()
	ports := testutil.Field(t, testutil.Named(t, sealedSecretsDocuments(t), "Service", "sealed-secrets-controller"), "spec", "ports").([]any)
	require.Len(t, ports, 1, "the controller's Service has one port")
	name, _ := ports[0].(map[string]any)["name"].(string)
	return "http:sealed-secrets-controller:" + name
}

func sealingCertificateRead(t *testing.T) string {
	t.Helper()
	return "get --raw /api/v1/namespaces/kube-system/services/" + proxiedService(t) + "/proxy/v1/cert.pem"
}

func TestReport_ReadsTheCertificateThroughAProxyNameTheControllersRoleGrantsEveryAuthenticatedReader(t *testing.T) {
	docs := sealedSecretsDocuments(t)
	const role = "sealed-secrets-controller-service-proxier"

	granted := false
	for _, r := range testutil.Field(t, testutil.Named(t, docs, "Role", role), "rules").([]any) {
		rule := r.(map[string]any)
		granted = granted || slices.Contains(rule["resources"].([]any), any("services/proxy")) &&
			slices.Contains(rule["resourceNames"].([]any), any(proxiedService(t))) && slices.Contains(rule["verbs"].([]any), any("get"))
	}
	assert.True(t, granted, "the Role grants a get on the proxy name the report reads through")
	binding := testutil.Named(t, docs, "RoleBinding", role)
	assert.Equal(t, role, testutil.Field(t, binding, "roleRef", "name"))
	assert.Contains(t, testutil.Field(t, binding, "subjects"), any(map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Group", "name": "system:authenticated"}))
}

func sealingCertificate(t *testing.T) string {
	t.Helper()
	_, certPEM, err := components.NewSealedSecretsKeyPair(time.Now())
	require.NoError(t, err)
	return string(certPEM)
}

func TestManifests_AsksTheReportForTheSealingCertificateOnlyWhenTheClusterSealsToIt(t *testing.T) {
	for _, sealing := range []bool{true, false} {
		in := inputs(reportURL)
		in.SealingCertificate = sealing
		rendered, err := report.Manifests(in)
		require.NoError(t, err)
		_, _, container := cronJob(t, rendered, "mitstack-node-report")

		env := testutil.ContainerEnv(t, container)

		if sealing {
			assert.Equal(t, "true", env["READ_SEALING_CERTIFICATE"])
		} else {
			assert.NotContains(t, env, "READ_SEALING_CERTIFICATE")
		}
	}
}

func TestReport_CarriesTheSealedSecretsControllersPublicCertificateWhenAsked(t *testing.T) {
	cert := sealingCertificate(t)
	answer := "printf '%s' '" + cert + "'"

	tools, posted, out, err := runReport(t, kubectlWith(sealingCertificateRead(t), answer), "READ_SEALING_CERTIFICATE=true")

	require.NoError(t, err, out)
	assert.Contains(t, tools.Calls(t), "kubectl "+sealingCertificateRead(t))
	assert.Equal(t, cert, posted.body["sealingCertificate"], "the certificate as the controller serves it")
	assert.NotContains(t, posted.body, "sealingCertificateUnread")
	assert.NotContains(t, string(posted.raw), "PRIVATE KEY", "the report carries no key")
}

func TestReport_ReadsNoSealingCertificateForAClusterThatSealsNothingToItself(t *testing.T) {
	tools, posted, out, err := runReport(t, kubectlWith(sealingCertificateRead(t), "exit 1"))

	require.NoError(t, err, out)
	assert.NotContains(t, tools.Calls(t), "kubectl "+sealingCertificateRead(t), "no read the cluster was not asked for")
	assert.NotContains(t, posted.body, "sealingCertificate")
	assert.NotContains(t, posted.body, "sealingCertificateUnread")
}

func TestReport_SaysWhyItCarriesNoSealingCertificateWhenTheReadGivesNone(t *testing.T) {
	for name, tc := range map[string]struct {
		answer string
		says   []string
	}{
		"a Service the proxy finds no endpoint of": {`echo 'Error from server (ServiceUnavailable): no endpoints available for service "sealed-secrets-controller"' >&2; exit 1`,
			[]string{"exit status 1", `no endpoints available for service "sealed-secrets-controller"`}},
		"an answer that is no PEM certificate":           {"printf '%s' '<html>proxy error</html>'", []string{"not one PEM certificate"}},
		"an answer holding a private key beside the PEM": {"printf '%s' '-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----\n'", []string{"not one PEM certificate"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, posted, out, err := runReport(t, kubectlWith(sealingCertificateRead(t), tc.answer), "READ_SEALING_CERTIFICATE=true")

			require.NoError(t, err, out)
			assert.NotContains(t, posted.body, "sealingCertificate")
			why, _ := posted.body["sealingCertificateUnread"].(string)
			for _, said := range tc.says {
				assert.Contains(t, why, said, "the report says why it carries no certificate")
			}
			assert.NotContains(t, string(posted.raw), "PRIVATE KEY")
			assert.NotContains(t, string(posted.raw), "proxy error", "the reason never quotes the answer")
		})
	}
}

func readOf(t *testing.T, body map[string]any) report.Read {
	t.Helper()
	data, err := json.Marshal(body)
	require.NoError(t, err)
	return report.Read{Body: data, At: time.Now()}
}

func TestRead_SealingCertificateComesOnlyFromAReportOfTheClustersOwnSubscription(t *testing.T) {
	cert := sealingCertificate(t)

	own, err := readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab", "sealingCertificate": cert}).SealingCertificate("sub_0123456789ab")
	require.NoError(t, err)
	assert.Equal(t, cert, string(own))

	other, err := readOf(t, map[string]any{"subscriptionId": "sub_ffffffffffff", "sealingCertificate": cert}).SealingCertificate("sub_0123456789ab")
	require.Error(t, err, "a report naming another subscription never gives the certificate a token is sealed to")
	assert.Nil(t, other)
	assert.Contains(t, err.Error(), "sub_ffffffffffff")

	unnamed, err := readOf(t, map[string]any{"sealingCertificate": cert}).SealingCertificate("sub_0123456789ab")
	require.Error(t, err, "a report that names no subscription gives no certificate")
	assert.Nil(t, unnamed)

	none, err := readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab"}).SealingCertificate("sub_0123456789ab")
	require.NoError(t, err)
	assert.Nil(t, none, "a report without the certificate gives none")

	_, err = readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab", "sealingCertificate": strings.Repeat("x", 40)}).SealingCertificate("sub_0123456789ab")
	require.Error(t, err, "text that is no X.509 certificate is refused")
}

func TestRead_WhyNoSealingCertificateComesOnlyFromAReportOfTheClustersOwnSubscription(t *testing.T) {
	const why = `the read of the controller's certificate ended with exit status 1: no endpoints available for service "sealed-secrets-controller"`

	assert.Equal(t, why, readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab", "sealingCertificateUnread": why}).SealingCertificateUnread("sub_0123456789ab"))
	assert.Empty(t, readOf(t, map[string]any{"subscriptionId": "sub_ffffffffffff", "sealingCertificateUnread": why}).SealingCertificateUnread("sub_0123456789ab"),
		"another subscription's reason is not this cluster's")
	assert.Empty(t, readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab"}).SealingCertificateUnread("sub_0123456789ab"))
}
