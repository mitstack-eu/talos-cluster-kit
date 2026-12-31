package components

import (
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
)

const (
	// RouteKeeperName names the keeper of the cluster's default route: its DaemonSet, its account and its lock's Lease.
	RouteKeeperName = "route-keeper"
	// CloudAPIHost is the host of Hetzner's Cloud API, to which alone each gateway passes on its CloudAPIPort, so a pod
	// reaches it through a gateway that is up while the default route names one that is not.
	CloudAPIHost = "api.hetzner.cloud"
	CloudAPIPort = 8443
)

const apiServerPort = 6443

// RouteKeeperInputs name the one network whose default route the keeper moves, and the gateways it moves it between.
type RouteKeeperInputs struct {
	// Selector finds the cluster's network in its Hetzner project by label.
	Selector string
	Gateways []netip.Addr
}

// RouteKeeper renders a keeper for each control-plane node, which reads the Hetzner token from AutoscalerSecret.
func RouteKeeper(in RouteKeeperInputs, toolsImage string) (Manifest, error) {
	if err := in.validate(toolsImage); err != nil {
		return Manifest{}, err
	}
	docs, err := encodeDocuments(in.documents(toolsImage))
	if err != nil {
		return Manifest{}, fmt.Errorf("encoding the route keeper's manifest: %w", err)
	}
	return Manifest{Name: RouteKeeperName, Path: "components/route-keeper/route-keeper.yaml", Bytes: docs}, nil
}

// leavesPrefix opens the name of each policy RouteKeeperLeaves renders, which the gateway's address ends, and
// leavesFilePrefix that of its file, in the directory the cluster's own Application applies and prunes.
const (
	leavesPrefix     = RouteKeeperName + "-leaves-"
	leavesFilePrefix = "cluster/" + leavesPrefix
)

func dashed(gateway netip.Addr) string { return strings.ReplaceAll(gateway.String(), ".", "-") }

// RouteKeeperLeaves renders the policy that denies every route keeper, of an earlier release too, the gateway's
// CloudAPIPort, so the keepers move the default route off it as off a lost one while it still serves the cluster.
func RouteKeeperLeaves(gateway netip.Addr) ([]byte, error) {
	docs, err := encodeDocuments([]map[string]any{{
		"apiVersion": "cilium.io/v2", "kind": "CiliumNetworkPolicy", "metadata": autoscalerMeta(leavesPrefix+dashed(gateway), AutoscalerNamespace),
		"spec": map[string]any{
			"endpointSelector": routeKeeperEndpoints(),
			"egressDeny":       []map[string]any{{"toCIDR": []string{hostCIDR(gateway)}, "toPorts": tcpPort(CloudAPIPort)}},
		},
	}})
	if err != nil {
		return nil, fmt.Errorf("encoding the policy that keeps the route keepers off %s: %w", gateway, err)
	}
	return docs, nil
}

// RouteKeeperLeavesPath is where the cluster repository holds that policy.
func RouteKeeperLeavesPath(gateway netip.Addr) string {
	return leavesFilePrefix + dashed(gateway) + ".yaml"
}

// IsRouteKeeperLeavesPath reports whether path is one RouteKeeperLeavesPath gives.
func IsRouteKeeperLeavesPath(path string) bool {
	name, inDir := strings.CutPrefix(path, leavesFilePrefix)
	address, isYAML := strings.CutSuffix(name, ".yaml")
	_, err := netip.ParseAddr(strings.ReplaceAll(address, "-", "."))
	return inDir && isYAML && err == nil
}

func routeKeeperEndpoints() map[string]any {
	return map[string]any{"matchLabels": map[string]string{"k8s:app.kubernetes.io/name": RouteKeeperName}}
}

func hostCIDR(address netip.Addr) string {
	return netip.PrefixFrom(address, address.BitLen()).String()
}

func (in RouteKeeperInputs) validate(toolsImage string) error {
	var errs []error
	if in.Selector == "" {
		errs = append(errs, errors.New("the route keeper names no label selector, so it cannot tell the cluster's network from another"))
	}
	if len(in.Gateways) < 2 {
		errs = append(errs, errors.New("the route keeper has no second gateway to move the default route to"))
	}
	if err := check.DigestRef(toolsImage); err != nil {
		errs = append(errs, fmt.Errorf("the route keeper's image: %w", err))
	}
	return errors.Join(errs...)
}

func (in RouteKeeperInputs) documents(toolsImage string) []map[string]any {
	gateways, cidrs := make([]string, 0, len(in.Gateways)), make([]string, 0, len(in.Gateways))
	for _, gateway := range in.Gateways {
		gateways = append(gateways, gateway.String())
		cidrs = append(cidrs, hostCIDR(gateway))
	}
	selector := map[string]string{"app.kubernetes.io/name": RouteKeeperName}
	pod := controlPlanePod(RouteKeeperName, []map[string]any{{
		"name": RouteKeeperName, "image": toolsImage, "command": []string{RouteKeeperName},
		"args":      []string{"--selector", in.Selector, "--gateways", strings.Join(gateways, ",")},
		"resources": autoscalerResources("10m", "32Mi", "64Mi"),
	}}, nil)
	pod["priorityClassName"] = "system-cluster-critical"
	return []map[string]any{
		autoscalerAccount(RouteKeeperName),
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": autoscalerMeta(RouteKeeperName, AutoscalerNamespace), "rules": []map[string]any{
			{"apiGroups": []string{""}, "resources": []string{"secrets"}, "resourceNames": []string{AutoscalerSecret}, "verbs": []string{"get"}},
			{"apiGroups": []string{"coordination.k8s.io"}, "resources": []string{"leases"}, "resourceNames": []string{RouteKeeperName}, "verbs": []string{"get", "update"}},
			{"apiGroups": []string{"coordination.k8s.io"}, "resources": []string{"leases"}, "verbs": []string{"create"}},
		}},
		autoscalerBinding("RoleBinding", RouteKeeperName, AutoscalerNamespace),
		{"apiVersion": "cilium.io/v2", "kind": "CiliumNetworkPolicy", "metadata": autoscalerMeta(RouteKeeperName, AutoscalerNamespace), "spec": map[string]any{
			"endpointSelector": routeKeeperEndpoints(),
			"egress": []map[string]any{
				{"toCIDR": cidrs, "toPorts": tcpPort(CloudAPIPort)},
				{"toEntities": []string{"kube-apiserver"}, "toPorts": tcpPort(apiServerPort)},
			},
		}},
		{"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": autoscalerMeta(RouteKeeperName, AutoscalerNamespace), "spec": map[string]any{
			"selector": map[string]any{"matchLabels": selector},
			"template": map[string]any{"metadata": map[string]any{"labels": selector}, "spec": pod},
		}},
	}
}

func tcpPort(port int) []map[string]any {
	return []map[string]any{{"ports": []map[string]string{{"port": strconv.Itoa(port), "protocol": "TCP"}}}}
}
