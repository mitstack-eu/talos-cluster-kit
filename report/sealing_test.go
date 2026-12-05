package report_test

// A cluster that holds a token sealed to it reports the public certificate its Sealed Secrets controller seals to, and
// the operator takes that certificate only from a report of the cluster's own subscription.

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const sealingCertificateRead = "get --raw /api/v1/namespaces/kube-system/services/http:sealed-secrets-controller:/proxy/v1/cert.pem"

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

	tools, posted, out, err := runReport(t, kubectlWith(sealingCertificateRead, answer), "READ_SEALING_CERTIFICATE=true")

	require.NoError(t, err, out)
	assert.Contains(t, tools.Calls(t), "kubectl "+sealingCertificateRead)
	assert.Equal(t, cert, posted.body["sealingCertificate"], "the certificate as the controller serves it")
	assert.NotContains(t, string(posted.raw), "PRIVATE KEY", "the report carries no key")
}

func TestReport_CarriesNoSealingCertificateWhenNotAskedOrWhenTheAnswerIsNoCertificate(t *testing.T) {
	for name, tc := range map[string]struct {
		answer string
		env    []string
	}{
		"a cluster that seals nothing to itself":         {"exit 1", nil},
		"a controller that has no certificate yet":       {"echo 'Error from server (ServiceUnavailable): no endpoints available' >&2; exit 1", []string{"READ_SEALING_CERTIFICATE=true"}},
		"an answer that is no PEM certificate":           {"printf '%s' '<html>proxy error</html>'", []string{"READ_SEALING_CERTIFICATE=true"}},
		"an answer holding a private key beside the PEM": {"printf '%s' '-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----\n'", []string{"READ_SEALING_CERTIFICATE=true"}},
	} {
		t.Run(name, func(t *testing.T) {
			tools, posted, out, err := runReport(t, kubectlWith(sealingCertificateRead, tc.answer), tc.env...)

			require.NoError(t, err, out)
			assert.Nil(t, posted.body["sealingCertificate"])
			assert.NotContains(t, string(posted.raw), "PRIVATE KEY")
			if tc.env == nil {
				assert.NotContains(t, tools.Calls(t), "kubectl "+sealingCertificateRead, "no read the cluster was not asked for")
			}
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
