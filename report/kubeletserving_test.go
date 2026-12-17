// The report reads each node's kubelet serving certificate as verified only when the cluster's authority signs it for the node's address.
package report_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// kubelet starts a TLS server serving a certificate the authority signs for address, answering every call 401 as a
// kubelet answers an anonymous one, and returns its port.
func (a authority) kubelet(t *testing.T, address string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(3), IPAddresses: []net.IP{net.ParseIP(address)}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	require.NoError(t, err)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	t.Cleanup(server.Close)
	_, port, err := net.SplitHostPort(server.Listener.Addr().String())
	require.NoError(t, err)
	return port
}

func TestReport_ReadsEachNodesKubeletVerifiedOnlyWhenItServesACertificateTheClusterAuthoritySignsForTheNodesAddressAndSaysWhyNot(t *testing.T) {
	cluster, other := newAuthority(t), newAuthority(t)
	ports := map[string]string{"10.0.0.5": cluster.kubelet(t, "10.0.0.5"), "10.0.0.6": other.kubelet(t, "10.0.0.6"), "10.0.0.7": closedPort(t).port}
	nodes := fmt.Sprintf(`jq '.items[0].metadata.labels["node-role.kubernetes.io/control-plane"] = "" `+
		`| .items[0].metadata.annotations["mitstack.dev/verifies-kubelets"] = "true" `+
		`| .items[1].metadata.labels["node-role.kubernetes.io/control-plane"] = "" `+
		`| .items[0].status.daemonEndpoints.kubeletEndpoint.Port = %s | .items[1].status.daemonEndpoints.kubeletEndpoint.Port = %s `+
		`| .items[2].status.daemonEndpoints.kubeletEndpoint.Port = %s' testdata/nodes.json`, ports["10.0.0.5"], ports["10.0.0.6"], ports["10.0.0.7"])
	curl, err := exec.LookPath("curl")
	require.NoError(t, err)
	onLoopback := map[string]string{}
	for address := range ports {
		onLoopback[`*"https://`+address+`:"*`] = "exec '" + curl + "' --connect-to '" + address + "::127.0.0.1:' \"$@\""
	}
	caFile := cluster.file(t)

	tools, posted, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{nodesRead: nodes}), "curl": answeringTraefik(t, onLoopback)},
		"KUBELET_CA_FILE="+caFile)

	require.NoError(t, err, out)
	got := map[string][]any{}
	for _, node := range posted.body["nodes"].([]any) {
		n := node.(map[string]any)
		var exitStatus any
		if failed, ok := testutil.Field(t, n, "kubeletServing").(map[string]any)["error"].(map[string]any); ok {
			exitStatus = failed["exitStatus"]
		}
		got[n["name"].(string)] = []any{n["controlPlane"], n["verifiesKubelets"], testutil.Field(t, n, "kubeletServing", "verified"), exitStatus}
	}
	assert.Equal(t, map[string][]any{
		"poc-talos4-cp1": {true, true, true, nil},
		"poc-talos4-cp2": {true, false, false, float64(60)},
		"poc-talos4-cp3": {false, false, false, float64(7)},
	}, got, "each node's control-plane role, its API server's setting, and its kubelet verified or curl's exit status")
	assert.True(t, strings.HasPrefix(testutil.Field(t, posted.body, "nodes", "1", "kubeletServing", "error", "message").(string), "curl: (60) "),
		"a certificate another authority signs is named by curl's own message")
	var called []string
	for _, call := range tools.Calls(t) {
		args := strings.Fields(call)
		if args[0] != "curl" || !strings.Contains(call, "https://10.0.0.") {
			continue
		}
		called = append(called, args[len(args)-1])
		assert.Equal(t, caFile, flagValue(args, "--cacert"), "the authority a kubelet call checks the certificate against: %q", args)
		assert.Equal(t, "5", flagValue(args, "--max-time"), "a kubelet call gives up after five seconds: %q", args)
		assert.False(t, slices.ContainsFunc(args, skipsVerification), "a kubelet call that accepts any certificate: %q", args)
	}
	assert.ElementsMatch(t, []string{"https://10.0.0.5:" + ports["10.0.0.5"] + "/healthz", "https://10.0.0.6:" + ports["10.0.0.6"] + "/healthz",
		"https://10.0.0.7:" + ports["10.0.0.7"] + "/healthz"}, called, "one call to each node's kubelet at its address and the port it names")
}
