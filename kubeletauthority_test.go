//go:build apiserver

// An API server run with the arguments the kit renders for a cluster whose every kubelet reads verified reaches a
// kubelet serving a certificate the cluster's authority signed, and refuses one another authority signed.
package talosclusterkit

import (
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestAPIServer_WithTheRenderedArgumentsReadsLogsThroughAKubeletTheClustersAuthoritySignedAndRefusesOneAnotherAuthoritySigned(t *testing.T) {
	server := startAPIServer(t, renderedAPIServerFlags(t)...)
	loopback := netip.MustParseAddr("127.0.0.1")
	signed, err := server.ca.Issue(loopback, time.Now(), time.Hour)
	require.NoError(t, err)
	other, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{loopback})
	require.NoError(t, err)
	foreign, err := other.Issue(loopback, time.Now(), time.Hour)
	require.NoError(t, err)
	server.standInNode(t, "signed-node", "10250", "on-signed-node", kubeletCertificate{leaf: signed.Cert, key: signed.Key})
	server.standInNode(t, "foreign-node", "10251", "on-foreign-node", kubeletCertificate{leaf: foreign.Cert, key: foreign.Key})

	signedLogs, signedErr := server.adminCommand(nil, "logs", "on-signed-node").CombinedOutput()
	foreignLogs, foreignErr := server.adminCommand(nil, "logs", "on-foreign-node").CombinedOutput()

	require.NoError(t, signedErr, "%s", signedLogs)
	assert.Equal(t, standInLogLine("on-signed-node"), string(signedLogs), "the log the kubelet the cluster's authority signed serves")
	require.Error(t, foreignErr, "kubectl logs through a kubelet another authority signed printed %s", foreignLogs)
	assert.Contains(t, string(foreignLogs), "x509: certificate signed by unknown authority")
	assert.NotContains(t, string(foreignLogs), standInLogLine("on-foreign-node"), "the log of a kubelet another authority signed")
}

// renderedAPIServerFlags is each argument the kit renders for a control-plane node's API server in a cluster whose
// every kubelet reads verified, as a flag.
func renderedAPIServerFlags(t *testing.T) []string {
	t.Helper()
	cluster := testutil.NewCluster(t)
	cluster.VerifiesKubelets = true
	rendered, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	configs := testutil.Kind(testutil.Documents(t, rendered), "KubeAPIServerConfig")
	require.Len(t, configs, 1, "the API server's configuration")
	args, ok := configs[0]["extraArgs"].(map[string]any)
	require.True(t, ok, "the rendered API server takes no argument: %v", configs[0])
	var flags []string
	for name, value := range args {
		flags = append(flags, fmt.Sprintf("--%s=%v", name, value))
	}
	return flags
}

// standInNode registers a node at 127.0.0.1 whose kubelet answers on port serving certificate, and a pod on it whose
// one container's log that kubelet serves.
func (s *apiServer) standInNode(t *testing.T, node, port, pod string, certificate kubeletCertificate) {
	t.Helper()
	s.startKubelet(t, certificate, port, map[string][]byte{"containerLogs/default/" + pod + "/app": []byte(standInLogLine(pod))})
	s.admin(t, []byte(fmt.Sprintf(`{apiVersion: v1, kind: ServiceAccount, metadata: {name: default, namespace: default}}
---
{apiVersion: v1, kind: Node, metadata: {name: %s}}
---
{apiVersion: v1, kind: Pod, metadata: {name: %s, namespace: default},
 spec: {nodeName: %s, automountServiceAccountToken: false, containers: [{name: app, image: registry.k8s.io/pause:3.10}]}}
`, node, pod, node)), "apply", "-f", "-")
	s.admin(t, nil, "patch", "node", node, "--subresource=status", "--type=merge", "-p",
		fmt.Sprintf(`{"status":{"addresses":[{"type":"InternalIP","address":"127.0.0.1"}],"daemonEndpoints":{"kubeletEndpoint":{"Port":%s}}}}`, port))
}

func standInLogLine(pod string) string {
	return "a line " + pod + "'s container wrote\n"
}
