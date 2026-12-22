// The Collector's cluster copy, judged against the namespaces, policies and releases the rest of the kit renders.
package talosclusterkit

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	clusterCopy         = "mitstack-telemetry-cluster"
	clusterCopyIdentity = "cluster.local/ns/mitstack-telemetry/sa/" + clusterCopy
)

func telemetryOf(t *testing.T, set components.Set, export components.TelemetryExport) components.Manifest {
	t.Helper()
	manifests, err := set.TelemetryCollector(export, "sub_0123456789ab")
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests the telemetry Collector renders")
	return manifests[0]
}

// rightsOf are the resources and verbs the ClusterRoles docs bind to account, a namespace/name, let it use.
func rightsOf(t *testing.T, docs []map[string]any, account string) []string {
	t.Helper()
	var rights []string
	for _, binding := range testutil.Kind(docs, "ClusterRoleBinding") {
		if !slices.ContainsFunc(testutil.ListOf(binding["subjects"]), func(s any) bool {
			return fmt.Sprint(testutil.Field(t, s, "namespace"), "/", testutil.Field(t, s, "name")) == account
		}) {
			continue
		}
		role := testutil.Named(t, docs, "ClusterRole", testutil.Field(t, binding, "roleRef", "name").(string))
		for _, rule := range role["rules"].([]any) {
			for _, resource := range testutil.Field(t, rule, "resources").([]any) {
				rights = append(rights, fmt.Sprint(testutil.Field(t, rule, "apiGroups"), " ", resource, " ", testutil.Field(t, rule, "verbs")))
			}
		}
	}
	return rights
}

func TestTelemetryCollector_EachCopysAccountHoldsOnlyTheRightsItsReceiversUse(t *testing.T) {
	docs := testutil.Documents(t, telemetryOf(t, components.Default(), testutil.TelemetryExport()).Bytes)
	want := []string{"[events.k8s.io] events [list watch]", "[autoscaling] horizontalpodautoscalers [get list watch]",
		"[batch] cronjobs [get list watch]", "[batch] jobs [get list watch]"}
	for _, resource := range []string{"daemonsets", "deployments", "replicasets", "statefulsets"} {
		want = append(want, "[apps] "+resource+" [get list watch]")
	}
	for _, resource := range []string{"events", "namespaces", "nodes", "persistentvolumeclaims", "persistentvolumes", "pods", "replicationcontrollers", "resourcequotas", "services"} {
		want = append(want, "[] "+resource+" [get list watch]")
	}

	assert.ElementsMatch(t, []string{"[] namespaces [get list watch]", "[] pods [get list watch]", "[] nodes/pods [get]", "[] nodes/stats [get]"},
		rightsOf(t, docs, "kube-system/mitstack-telemetry"), "what the node copy's kubelet_stats and k8s_attributes read")
	assert.ElementsMatch(t, want, rightsOf(t, docs, "mitstack-telemetry/"+clusterCopy), "what the cluster copy's receivers read, and no node's kubelet")
}

// Kubernetes refuses a pod its namespace's Pod Security level does not admit, and Kyverno one outside the mesh or without the app label.
func TestManifests_TheClusterCopysPodMeetsEveryRuleItsNamespaceIsHeldTo(t *testing.T) {
	copyOfCluster := testutil.Named(t, testutil.Documents(t, telemetryOf(t, components.Default(), testutil.TelemetryExport()).Bytes), "Deployment", clusterCopy)
	pod := testutil.Field(t, copyOfCluster, "spec", "template", "spec").(map[string]any)
	security := testutil.Field(t, pod, "containers", "0", "securityContext").(map[string]any)
	namespace := testutil.Field(t, copyOfCluster, "metadata", "namespace")

	assert.NotContains(t, policySkips(t, podPolicy(t, "mitstack-require-mesh")), namespace, "Kyverno keeps the namespace in the mesh")
	assert.NotContains(t, pod, "hostNetwork", "a pod on the node's network joins no mesh")
	assert.NotEmpty(t, testutil.Labels(t, copyOfCluster, "spec", "template", "metadata", "labels")["mitstack.dev/app"], "the label mitstack-require-app-label asks of a pod")
	assert.Equal(t, "RuntimeDefault", testutil.Field(t, pod, "securityContext", "seccompProfile", "type"))
	assert.Equal(t, []any{true, false, map[string]any{"drop": []any{"ALL"}}},
		[]any{security["runAsNonRoot"], security["allowPrivilegeEscalation"], security["capabilities"]}, "what the restricted level asks of a container")
	assert.NotContains(t, fmt.Sprint(pod["volumes"]), "hostPath", "a volume the restricted level refuses")
}

func TestTelemetryCollector_TheClusterCopyReachesTheAPIServerItsScrapeTargetsAndItsBackendAlone(t *testing.T) {
	named := func(name string) map[string]string { return map[string]string{"app.kubernetes.io/name": name} }
	instance := map[string]string{"cnpg.io/cluster": "shared", "cnpg.io/podRole": "instance"}
	pods := map[string]testutil.CiliumEndpoint{
		"the node copy":                        testutil.Endpoint("kube-system", nil, named("mitstack-telemetry-node")),
		"Argo CD's application controller":     testutil.Endpoint("argocd", nil, named("argocd-application-controller")),
		"Argo CD's server":                     testutil.Endpoint("argocd", nil, named("argocd-server")),
		"OpenBao":                              testutil.Endpoint("openbao", nil, named("openbao")),
		"the guard":                            testutil.Endpoint(components.EgressGuardNamespace, nil, named(components.EgressGuardName)),
		"a database instance":                  testutil.Endpoint("app-pg", map[string]string{"mitstack.dev/database-slice": "true"}, instance),
		"an instance outside a database slice": testutil.Endpoint("app-b2", nil, instance),
		"an app pod":                           testutil.Endpoint("app-a1", nil, map[string]string{"mitstack.dev/app": "shop"}),
		"cluster DNS":                          testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
	}
	always := []string{
		"egress to entity kube-apiserver",
		"egress with Argo CD's application controller on 8082/TCP 15008/TCP",
		"egress with a database instance on 9187/TCP 15008/TCP",
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
	}
	hosting := append(slices.Clone(always), "egress with OpenBao on 9101/TCP 15008/TCP", "egress with the guard on 4751/TCP 15008/TCP")
	for _, tc := range []struct {
		name          string
		set           components.Set
		metrics, logs string
		backends      []string
		want          []string
		ports         []int
	}{
		{"a cluster that hosts none", components.Default(), "https://metrics.example.com", "https://logs.example.com",
			[]string{"egress to metrics.example.com on 443/TCP", "egress to logs.example.com on 443/TCP"}, always, []int{8082, 9187}},
		{"a cluster that hosts the platform", components.HostingServed(), "https://metrics.example.com", "https://logs.example.com",
			[]string{"egress to metrics.example.com on 443/TCP", "egress to logs.example.com on 443/TCP"}, hosting, []int{4751, 8082, 9101, 9187}},
		{"one backend on a port of its own", components.Default(), "https://otlp.example.com:4318", "https://otlp.example.com:4318",
			[]string{"egress to otlp.example.com on 4318/TCP"}, always, []int{8082, 9187}},
		{"a backend at an address, which no name rule matches", components.Default(), "https://192.0.2.7", "https://192.0.2.7",
			[]string{"egress to CIDR 192.0.2.7/32 on 443/TCP"}, always, []int{8082, 9187}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			export := testutil.TelemetryExport()
			export.MetricsEndpoint, export.LogsEndpoint = tc.metrics+"/v1/metrics", tc.logs+"/v1/logs"
			docs := testutil.Documents(t, telemetryOf(t, tc.set, export).Bytes)
			copyOfCluster := testutil.Named(t, docs, "Deployment", clusterCopy)
			pods["the cluster copy"] = testutil.Endpoint(testutil.Field(t, copyOfCluster, "metadata", "namespace").(string), nil,
				testutil.Labels(t, copyOfCluster, "spec", "template", "metadata", "labels"))
			flows := testutil.Named(t, docs, "CiliumClusterwideNetworkPolicy", "mitstack-telemetry-flows")
			scrapes := testutil.Named(t, docs, "AuthorizationPolicy", "mitstack-telemetry-scrapes")

			assert.ElementsMatch(t, append(tc.backends, tc.want...), testutil.Grants(t, flows, pods, "the cluster copy"), "no rule admits a caller")
			assert.Empty(t, testutil.Grants(t, flows, pods, "the node copy"), "the node copy's flows stay the hosting set's")
			assert.Equal(t, "istio-system", testutil.Field(t, scrapes, "metadata", "namespace"), "a policy outside Istio's root namespace binds only its own")
			var opened []int
			for _, port := range []int{4750, 4751, 5432, 8000, 8080, 8082, 8200, 8201, 9101, 9187} {
				if !testutil.Denies(t, scrapes, clusterCopyIdentity, port) {
					opened = append(opened, port)
				}
				assert.False(t, testutil.Denies(t, scrapes, "cluster.local/ns/app-a1/sa/default", port), "another identity's call to %d is no matter of this policy", port)
			}
			assert.Equal(t, tc.ports, opened, "the ports the cluster copy's identity opens in the mesh, where Cilium sees 15008 alone")
		})
	}
}

// collectorOfV0257 is the part of v0.257.0's render an upgrade changes: the cluster copy and its configuration, by name
// alone, and the core rule of the role every copy shared.
const collectorOfV0257 = `
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: mitstack-telemetry}
rules:
  - apiGroups: [""]
    resources: [events, namespaces, nodes, persistentvolumeclaims, persistentvolumes, pods, replicationcontrollers, resourcequotas, services]
    verbs: [get, list, watch]
---
apiVersion: v1
kind: ConfigMap
metadata: {name: mitstack-telemetry-cluster, namespace: kube-system}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: mitstack-telemetry-cluster, namespace: kube-system}
`

func TestRelease_AnUpgradeFromV0257LeavesNoClusterCopyOfTheCollectorInKubeSystemNorTheRightsOnlyItUsed(t *testing.T) {
	collector := telemetryOf(t, components.Default(), testutil.TelemetryExport())
	old := collector
	old.Bytes = []byte(collectorOfV0257)
	c := testutil.BuildCluster(t)
	copies := func() (found []string) {
		for _, namespace := range []string{"kube-system", "mitstack-telemetry"} {
			for _, ref := range []testutil.ObjectRef{{Group: "apps", Kind: "Deployment"}, {Kind: "ConfigMap"}} {
				ref.Namespace, ref.Name = namespace, clusterCopy
				if c.Object(ref) != nil {
					found = append(found, namespace+" "+ref.Kind)
				}
			}
		}
		return found
	}
	release := func(m components.Manifest) {
		files, err := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: "https://github.com/acme/shop-cluster", Components: []components.Manifest{m}}.Files("acme/shop-cluster")
		require.NoError(t, err)
		for _, f := range files {
			c.Commit(map[string][]byte{f.Path: f.Bytes})
		}
		c.Sync()
	}

	release(old)
	require.Equal(t, []string{"kube-system Deployment", "kube-system ConfigMap"}, copies(), "what ran before the upgrade")
	release(collector)

	assert.Equal(t, []string{"mitstack-telemetry Deployment", "mitstack-telemetry ConfigMap"}, copies(), "a second copy would send each series twice")
	role := c.Object(testutil.ObjectRef{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "mitstack-telemetry"})
	assert.False(t, strings.Contains(fmt.Sprint(role["rules"]), "replicationcontrollers"), "a right only the cluster copy used stays with the node copy")
}
