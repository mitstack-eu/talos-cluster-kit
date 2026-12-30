package robotclustertest

import (
	"bytes"
	"compress/gzip"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/require"
)

// GzippedText is the text encoded holds, gzipped and in base64.
func GzippedText(t *testing.T, encoded string) []byte {
	t.Helper()
	zipped, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(t, err)
	r, err := gzip.NewReader(bytes.NewReader(zipped))
	require.NoError(t, err)
	plain, err := io.ReadAll(r)
	require.NoError(t, err)
	return plain
}

// PlainUserData is userData with the gzipped kit part of a gateway's user data opened after it.
func PlainUserData(t *testing.T, userData string) string {
	t.Helper()
	if _, part, gzipped := strings.Cut(userData, "Content-Type: application/gzip"); gzipped {
		_, body, _ := strings.Cut(part, "\r\n\r\n")
		body, _, _ = strings.Cut(body, "\r\n--")
		return userData + "\n" + string(GzippedText(t, strings.Join(strings.Fields(body), "")))
	}
	return userData
}

// VerifiesUnderTheKeptCA answers why gateway gw does not prove itself under the CA the block keeps, by which every node knows it.
func (e *Env) VerifiesUnderTheKeptCA(gw controlplane.Server) error {
	e.T.Helper()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(e.Own[robotcluster.OwnGatewayCACert])) {
		return errors.New("the kept CA certificate is no PEM certificate")
	}
	var lines []string
	for line := range strings.SplitSeq(PlainUserData(e.T, e.Cloud.UserData[gw.ID]), "\n") {
		lines = append(lines, strings.TrimSpace(line))
	}
	rest := []byte(strings.Join(lines, "\n"))
	address := net.ParseIP(controlplane.GatewayAddresses[gw.Location])
	for {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			return errors.New("no certificate in the user data names " + address.String())
		}
		leaf, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !slices.ContainsFunc(leaf.IPAddresses, address.Equal) {
			continue
		}
		_, err = leaf.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: e.Now})
		return err
	}
}
