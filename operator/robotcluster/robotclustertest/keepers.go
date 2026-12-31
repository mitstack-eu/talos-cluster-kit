package robotclustertest

import (
	"slices"
	"strings"

	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// RunRouteKeepers has each report list a route keeper on every control-plane node, and has the keepers move the default
// route off a gateway once Argo CD applied a policy that denies them it, to the first other in location order.
func RunRouteKeepers(e *Env) { e.keepers = true }

func (e *Env) reportRouteKeepers(report map[string]any) {
	if !e.keepers {
		return
	}
	pods, _ := report["pods"].([]map[string]any)
	pods = slices.Clone(pods)
	for i, node := range e.ByRole(controlplane.RoleNode) {
		pods = append(pods, map[string]any{
			"namespace": components.AutoscalerNamespace, "name": components.RouteKeeperName + "-x2x7" + string(rune('b'+i)), "ownerKind": "DaemonSet",
			"node": node.Name, "phase": "Running", "containers": []map[string]any{{"name": components.RouteKeeperName, "state": "running"}},
		})
	}
	report["pods"] = pods
}

func (e *Env) playRouteKeepers() {
	if !e.keepers {
		return
	}
	for _, network := range e.Cloud.Networks {
		route, routed := controlplane.DefaultRouteOf(*network)
		policy := "route-keeper-leaves-" + strings.ReplaceAll(route.Gateway, ".", "-")
		if !routed || e.Argo.Object(testutil.ObjectRef{Group: "cilium.io", Kind: "CiliumNetworkPolicy", Namespace: components.AutoscalerNamespace, Name: policy}) == nil {
			continue
		}
		for _, loc := range controlplane.Locations {
			to := controlplane.GatewayAddresses[loc]
			if to == route.Gateway || !slices.ContainsFunc(e.ByRole(controlplane.RoleGateway), func(gw controlplane.Server) bool {
				return gw.Location == loc && gw.Status == controlplane.ServerRunning
			}) {
				continue
			}
			_, err := controlplane.RouteVia(e.T.Context(), e.Cloud, network.ID, route, to)
			require.NoError(e.T, err, "the route keepers' move to %s", to)
			e.RouteLeft = append(e.RouteLeft, "cluster/"+policy+".yaml")
			break
		}
	}
}
