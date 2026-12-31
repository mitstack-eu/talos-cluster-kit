package components_test

// The route keeper a cluster runs beside its autoscaler: one pod on each control-plane node, which may read the
// Hetzner token and take its lock, and reach the gateways and the API server alone.

import (
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func routeKeeperDocs(t *testing.T) []map[string]any {
	t.Helper()
	manifest, err := components.RouteKeeper(components.RouteKeeperInputs{
		Selector: "mitstack.dev/subscription=sub_0123",
		Gateways: []netip.Addr{netip.MustParseAddr("10.0.0.2"), netip.MustParseAddr("10.0.0.248")},
	}, testutil.ToolsImage)
	require.NoError(t, err)
	return testutil.Documents(t, manifest.Bytes)
}

func TestRouteKeeper_RunsOnEachControlPlaneNodeWithNoPrivilegeAndAReadOnlyRoot(t *testing.T) {
	workloads := testutil.Workloads(t, routeKeeperDocs(t))

	require.Len(t, workloads, 1)
	keeper := workloads[0]
	assert.Equal(t, "DaemonSet", keeper.Kind, "a pod on each node its placement admits")
	assert.True(t, testutil.RunsOnControlPlane(keeper.Spec()), "the keeper runs on the control plane alone")
	assert.Equal(t, "system-cluster-critical", keeper.Spec()["priorityClassName"])
	for _, shared := range []string{"hostNetwork", "hostPID", "hostIPC"} {
		assert.NotContains(t, keeper.Spec(), shared)
	}
	container := testutil.Item(t, keeper.Template, components.RouteKeeperName, "spec", "containers")
	assert.Equal(t, testutil.ToolsImage, container["image"])
	assert.Equal(t, map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "runAsNonRoot": true,
		"runAsUser": 65532, "capabilities": map[string]any{"drop": []any{"ALL"}}}, container["securityContext"])
}

func TestRouteKeeper_MayGetTheTokensOneSecretAndTakeItsOneLeaseAndNothingElse(t *testing.T) {
	docs := routeKeeperDocs(t)

	assert.Empty(t, testutil.Kind(docs, "ClusterRoleBinding"))
	assert.Empty(t, testutil.Kind(docs, "ClusterRole"))
	role := testutil.Named(t, docs, "Role", components.RouteKeeperName)
	assert.Equal(t, components.AutoscalerNamespace, testutil.Field(t, role, "metadata", "namespace"))
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"}, "resourceNames": []any{components.AutoscalerSecret}, "verbs": []any{"get"}},
		map[string]any{"apiGroups": []any{"coordination.k8s.io"}, "resources": []any{"leases"}, "resourceNames": []any{components.RouteKeeperName}, "verbs": []any{"get", "update"}},
		map[string]any{"apiGroups": []any{"coordination.k8s.io"}, "resources": []any{"leases"}, "verbs": []any{"create"}},
	}, role["rules"], "a create names no object Kubernetes could limit it to")
	assert.Equal(t, []string{components.AutoscalerNamespace + "/" + components.RouteKeeperName},
		testutil.SecretReaders(t, docs, components.AutoscalerNamespace, components.AutoscalerSecret))
	assert.Len(t, testutil.Kind(docs, "RoleBinding"), 1)
}

func TestRouteKeeper_ReachesTheGatewaysCloudAPIPortAndTheAPIServerAlone(t *testing.T) {
	docs := routeKeeperDocs(t)
	policy := testutil.Named(t, docs, "CiliumNetworkPolicy", components.RouteKeeperName)
	keeper := testutil.Workloads(t, docs)[0]
	pods := map[string]testutil.CiliumEndpoint{
		"the keeper":  testutil.Endpoint(components.AutoscalerNamespace, nil, testutil.Labels(t, keeper.Template, "metadata", "labels")),
		"another pod": testutil.Endpoint(components.AutoscalerNamespace, nil, map[string]string{"app": "another"}),
	}

	assert.Equal(t, []string{
		"egress to CIDR 10.0.0.2/32 on 8443/TCP",
		"egress to CIDR 10.0.0.248/32 on 8443/TCP",
		"egress to entity kube-apiserver on 6443/TCP",
	}, testutil.Grants(t, policy, pods, "the keeper"))
	assert.Empty(t, testutil.Grants(t, policy, pods, "another pod"))
}

func TestRouteKeeperLeaves_DeniesTheKeepersPodsAloneTheOneGatewaysCloudAPIPortUnderTheNameOfItsFile(t *testing.T) {
	gateway := netip.MustParseAddr("10.0.0.248")

	leaves, err := components.RouteKeeperLeaves(gateway)

	require.NoError(t, err)
	docs := testutil.Documents(t, leaves)
	require.Len(t, docs, 1)
	assert.Equal(t, "cluster/"+testutil.Field(t, docs[0], "metadata", "name").(string)+".yaml", components.RouteKeeperLeavesPath(gateway))
	assert.Equal(t, components.AutoscalerNamespace, testutil.Field(t, docs[0], "metadata", "namespace"))
	assert.Equal(t, map[string]any{
		"endpointSelector": testutil.Field(t, testutil.Kind(routeKeeperDocs(t), "CiliumNetworkPolicy")[0], "spec", "endpointSelector"),
		"egressDeny": []any{map[string]any{"toCIDR": []any{"10.0.0.248/32"},
			"toPorts": []any{map[string]any{"ports": []any{map[string]any{"port": "8443", "protocol": "TCP"}}}}}},
	}, docs[0]["spec"], "a deny, which Cilium puts above the keeper's own allow of that gateway")
}

func TestIsRouteKeeperLeavesPath_TellsTheFilesTheKeepersLeaveAGatewayByFromEveryOther(t *testing.T) {
	for path, want := range map[string]bool{
		components.RouteKeeperLeavesPath(netip.MustParseAddr("10.0.0.2")): true,
		"cluster/component-route-keeper.yaml":                             false,
		"cluster/route-keeper-leaves-.yaml":                               false,
		"components/route-keeper-leaves-10-0-0-2.yaml":                    false,
		"cluster/route-keeper-leaves-10-0-0-2/manifest.yaml":              false,
	} {
		assert.Equal(t, want, components.IsRouteKeeperLeavesPath(path), path)
	}
}

func TestRouteKeeper_RefusesAClusterWithoutASecondGateway(t *testing.T) {
	_, err := components.RouteKeeper(components.RouteKeeperInputs{Selector: "a=b", Gateways: []netip.Addr{netip.MustParseAddr("10.0.0.2")}}, testutil.ToolsImage)

	assert.ErrorContains(t, err, "second gateway")
}
