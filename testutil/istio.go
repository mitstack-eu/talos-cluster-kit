package testutil

import (
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// istioRootNamespace is the namespace whose AuthorizationPolicies bind the workloads of every namespace.
const istioRootNamespace = "istio-system"

// Denies evaluates a DENY AuthorizationPolicy for a call from principal to port, reading the ports, notPorts,
// principals and notPrincipals forms the kit's policies use, where a rule denies when every condition it names holds.
// The principal "" is a call that presents no workload identity, which no principals list matches, "*" included.
func Denies(t *testing.T, policy map[string]any, principal string, port int) bool {
	t.Helper()
	require.Equal(t, "DENY", Field(t, policy, "spec", "action"))
	return matches(t, policy, principal, port)
}

// Pod is the namespace and labels of a workload an AuthorizationPolicy may select.
type Pod struct {
	Namespace string
	Labels    map[string]string
}

// MeshAdmits evaluates AuthorizationPolicies as Istio does for a call from principal to port of pod: any DENY that
// selects the pod and matches refuses it, and once any ALLOW selects the pod, only a call one of them matches passes.
func MeshAdmits(t *testing.T, policies []map[string]any, pod Pod, principal string, port int) bool {
	t.Helper()
	var allows []map[string]any
	for _, policy := range policies {
		if !selects(t, policy, pod) {
			continue
		}
		switch action := Field(t, policy, "spec", "action"); action {
		case "DENY":
			if matches(t, policy, principal, port) {
				return false
			}
		case "ALLOW":
			allows = append(allows, policy)
		default:
			require.Failf(t, "an action the evaluator does not read", "%v", action)
		}
	}
	return len(allows) == 0 || slices.ContainsFunc(allows, func(p map[string]any) bool { return matches(t, p, principal, port) })
}

func selects(t *testing.T, policy map[string]any, pod Pod) bool {
	t.Helper()
	namespace := Field(t, policy, "metadata", "namespace")
	if namespace != istioRootNamespace && namespace != pod.Namespace {
		return false
	}
	spec := Field(t, policy, "spec").(map[string]any)
	selector, _ := spec["selector"].(map[string]any)
	labels, _ := selector["matchLabels"].(map[string]any)
	for key, value := range labels {
		if pod.Labels[key] != value {
			return false
		}
	}
	return true
}

// matches reports whether any rule of policy holds for the call, where a rule holds when every condition it names does.
func matches(t *testing.T, policy map[string]any, principal string, port int) bool {
	t.Helper()
	has := func(list any, value string) bool { l, _ := list.([]any); return slices.Contains(l, any(value)) }
	for _, rule := range Field(t, policy, "spec", "rules").([]any) {
		r := rule.(map[string]any)
		if to, ok := r["to"]; ok {
			op := Field(t, to, "0", "operation").(map[string]any)
			if ports, ok := op["ports"]; ok && !has(ports, strconv.Itoa(port)) {
				continue
			}
			if has(op["notPorts"], strconv.Itoa(port)) {
				continue
			}
		}
		if from, ok := r["from"]; ok {
			source := Field(t, from, "0", "source").(map[string]any)
			if has(source["notPrincipals"], principal) {
				continue
			}
			if principals, ok := source["principals"]; ok && (principal == "" || !has(principals, principal) && !has(principals, "*")) {
				continue
			}
		}
		return true
	}
	return false
}
