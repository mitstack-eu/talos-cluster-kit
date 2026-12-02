// openbao-seal-root seals the root token it reads on stdin to a cluster's Sealed Secrets certificate.
package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const rootToken = "s.seal-command-root-token"

func certificateFile(t *testing.T, certPEM []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), openbaoinit.CertificateFile)
	require.NoError(t, os.WriteFile(path, certPEM, 0o600))
	return path
}

func TestRun_WritesTheTokenOnStdinSealedToTheCertificateWithoutItsTrailingNewline(t *testing.T) {
	_, keyPEM, certPEM := testutil.SealedSecretsKeyPair(t)
	var stdout, stderr bytes.Buffer

	code := run([]string{"--certificate", certificateFile(t, certPEM)}, strings.NewReader(rootToken+"\n"), &stdout, &stderr)

	require.Equal(t, exitSealed, code, "the exit code; stderr: %s", stderr.String())
	doc := testutil.Named(t, testutil.Documents(t, stdout.Bytes()), "SealedSecret", openbaoinit.RootTokenSecret)
	value := testutil.Field(t, doc, "spec", "encryptedData", openbaoinit.RootTokenItem).(string)
	opened, err := components.Open(keyPEM, openbaoinit.DeployKeyNamespace, openbaoinit.RootTokenSecret, value)
	require.NoError(t, err)
	assert.Equal(t, rootToken, string(opened), "the token Sealed Secrets opens")
	assert.NotContains(t, stdout.String()+stderr.String(), rootToken, "the command printed the root token")
}

func TestRun_RefusesAMissingCertificateOrToken(t *testing.T) {
	_, _, certPEM := testutil.SealedSecretsKeyPair(t)
	for name, tc := range map[string]struct {
		args  []string
		stdin string
		code  int
		want  string
	}{
		"no certificate named":  {nil, rootToken, exitUsage, "--certificate"},
		"an unknown argument":   {[]string{"--certificate", certificateFile(t, certPEM), "extra"}, rootToken, exitUsage, "extra"},
		"a certificate missing": {[]string{"--certificate", filepath.Join(t.TempDir(), "absent.crt")}, rootToken, exitFailed, "absent.crt"},
		"nothing on stdin":      {[]string{"--certificate", certificateFile(t, certPEM)}, "", exitFailed, "the root token is empty"},
		"two lines on stdin":    {[]string{"--certificate", certificateFile(t, certPEM)}, rootToken + "\n" + rootToken + "\n", exitFailed, "the root token holds a character"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer

			code := run(tc.args, strings.NewReader(tc.stdin), &stdout, &stderr)

			assert.Equal(t, tc.code, code, "the exit code; stderr: %s", stderr.String())
			assert.Contains(t, stderr.String(), tc.want)
			assert.Empty(t, stdout.String(), "the command wrote a manifest it refused")
			assert.NotContains(t, stderr.String(), rootToken, "the command printed the root token")
		})
	}
}
