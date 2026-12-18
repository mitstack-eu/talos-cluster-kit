package testutil

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// CiliumEndpoint is a pod as Cilium labels it: its own labels under k8s:, its namespace's under io.cilium.k8s.namespace.labels.
type CiliumEndpoint map[string]string

func Endpoint(namespace string, namespaceLabels, podLabels map[string]string) CiliumEndpoint {
	e := CiliumEndpoint{"k8s:io.kubernetes.pod.namespace": namespace}
	for k, v := range namespaceLabels {
		e["k8s:io.cilium.k8s.namespace.labels."+k] = v
	}
	for k, v := range podLabels {
		e["k8s:"+k] = v
	}
	return e
}

// SelectedBy evaluates matchLabels and the Exists operator, the only selector forms the kit's policies use.
func (e CiliumEndpoint) SelectedBy(t *testing.T, selector any) bool {
	t.Helper()
	labels, _ := Field(t, selector, "matchLabels").(map[string]any)
	for k, v := range labels {
		if e[k] != v {
			return false
		}
	}
	expressions, _ := Field(t, selector, "matchExpressions").([]any)
	for _, x := range expressions {
		require.Equal(t, "Exists", Field(t, x, "operator"), "the policy uses an operator this test does not evaluate")
		if _, has := e[Field(t, x, "key").(string)]; !has {
			return false
		}
	}
	return true
}

func ports(t *testing.T, rule map[string]any) string {
	t.Helper()
	var got []string
	toPorts, _ := rule["toPorts"].([]any)
	for _, tp := range toPorts {
		for _, p := range Field(t, tp, "ports").([]any) {
			got = append(got, fmt.Sprintf("%v/%v", Field(t, p, "port"), Field(t, p, "protocol")))
		}
		if l7, _ := Field(t, tp, "rules").(map[string]any); l7["dns"] != nil {
			got = append(got, "through the DNS proxy")
		}
	}
	return strings.Join(got, " ")
}

// peerFields are the keys by which a Cilium rule names its peers; a rule with none of them reaches every peer.
var peerFields = []string{"toEntities", "fromEntities", "toEndpoints", "fromEndpoints", "toFQDNs", "toCIDR", "toCIDRSet", "fromNodes", "toNodes"}

// specs are a policy's rules, under spec or specs, and none for a pod outside a namespaced policy's namespace.
func specs(t *testing.T, policy map[string]any, pod CiliumEndpoint) []any {
	t.Helper()
	if ns, _ := Field(t, policy, "metadata", "namespace").(string); ns != "" && pod["k8s:io.kubernetes.pod.namespace"] != ns {
		return nil
	}
	if spec, ok := policy["spec"].(map[string]any); ok {
		return []any{spec}
	}
	return ListOf(policy["specs"])
}

// Grants lists what a Cilium policy allows endpoints[pod], as "<direction> with <peer> on <ports>", "<direction> to
// entity <entity>" or, once the rule limits its ports, "<direction> to entity <entity> on <ports>", "<direction> from
// entity <entity> on <ports>", "<direction> from nodes <labels> on <ports>",
// "egress to <DNS name or pattern> on <ports>", "egress to CIDR <range> on <ports>" or "<direction> with any peer on
// <ports>".
func Grants(t *testing.T, policy map[string]any, endpoints map[string]CiliumEndpoint, pod string) []string {
	t.Helper()
	var got []string
	for _, spec := range specs(t, policy, endpoints[pod]) {
		if !endpoints[pod].SelectedBy(t, Field(t, spec, "endpointSelector")) {
			continue
		}
		for direction, peers := range map[string]string{"egress": "toEndpoints", "ingress": "fromEndpoints"} {
			rules, _ := Field(t, spec, direction).([]any)
			for _, rule := range rules {
				r := rule.(map[string]any)
				entities, _ := r["toEntities"].([]any)
				for _, entity := range entities {
					grant := fmt.Sprintf("%s to entity %v", direction, entity)
					if limited := ports(t, r); limited != "" {
						grant += " on " + limited
					}
					got = append(got, grant)
				}
				for _, entity := range ListOf(r["fromEntities"]) {
					got = append(got, fmt.Sprintf("%s from entity %v on %s", direction, entity, ports(t, r)))
				}
				for _, nodes := range ListOf(r["fromNodes"]) {
					got = append(got, fmt.Sprintf("%s from nodes %v on %s", direction, Field(t, nodes, "matchLabels"), ports(t, r)))
				}
				names, _ := r["toFQDNs"].([]any)
				for _, name := range names {
					fqdn := Field(t, name, "matchName")
					if fqdn == nil {
						fqdn = Field(t, name, "matchPattern")
					}
					got = append(got, fmt.Sprintf("egress to %v on %s", fqdn, ports(t, r)))
				}
				cidrs, _ := r["toCIDR"].([]any)
				for _, set := range ListOf(r["toCIDRSet"]) {
					cidrs = append(cidrs, Field(t, set, "cidr"))
				}
				for _, cidr := range cidrs {
					got = append(got, fmt.Sprintf("egress to CIDR %v on %s", cidr, ports(t, r)))
				}
				if !slices.ContainsFunc(peerFields, func(k string) bool { _, has := r[k]; return has }) {
					got = append(got, fmt.Sprintf("%s with any peer on %s", direction, ports(t, r)))
				}
				selectors, _ := r[peers].([]any)
				for _, s := range selectors {
					for peer, e := range endpoints {
						if e.SelectedBy(t, s) {
							got = append(got, fmt.Sprintf("%s with %s on %s", direction, peer, ports(t, r)))
						}
					}
				}
			}
		}
	}
	slices.Sort(got)
	return slices.Compact(got)
}

// ListOf is v as a list, or nil when v is no list.
func ListOf(v any) []any {
	l, _ := v.([]any)
	return l
}
