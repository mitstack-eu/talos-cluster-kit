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

// apiServerPort is the port each control-plane node's Kubernetes API listens on.
const apiServerPort = 6443

// RouteKeeperInputs name the one network whose default route the keeper moves, and the gateways it moves it between.
type RouteKeeperInputs struct {
	// Selector finds the cluster's network in its Hetzner project by label.
	Selector string
	Gateways []netip.Addr
}

// RouteKeeper renders one keeper on each control-plane node, of which the one holding the Lease moves the route. It
// reads the autoscaler's token through the Kubernetes API, so only a cluster that runs the autoscaler can run it.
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
		cidrs = append(cidrs, netip.PrefixFrom(gateway, gateway.BitLen()).String())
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
			"endpointSelector": map[string]any{"matchLabels": map[string]string{"k8s:app.kubernetes.io/name": RouteKeeperName}},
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
