package components_test

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// generatedPeers is the policy the database peers generator writes for one Cluster, as its Kyverno test pins it.
func generatedPeers(t *testing.T, file string) map[string]any {
	t.Helper()
	data, err := os.ReadFile("admission/tests/mitstack-generate-database-peers/" + file)
	require.NoError(t, err)
	return testutil.Documents(t, data)[0]
}

// The Kyverno CLI refuses a file holding anything but policies, so its test reads the generator's policy document alone.
func TestMesh_RendersTheDatabasePeersGeneratorTheKyvernoTestReads(t *testing.T) {
	var policy string
	for _, doc := range strings.Split(string(manifest(t, "mitstack-generate-database-peers").Bytes), "\n---\n") {
		if testutil.Documents(t, []byte(doc))[0]["kind"] == "GeneratingPolicy" {
			policy = strings.TrimPrefix(doc, "---\n")
		}
	}

	testutil.Golden(t, "admission/tests/mitstack-generate-database-peers/policy.yaml", []byte(strings.TrimSuffix(policy, "\n")+"\n"))
}

func TestMesh_AdmitsADatabasesOwnInstancesTheOperatorAndTheNodeReportAloneOnAnInstancesManagerPortAndKeepsTheReportOffItsOtherPorts(t *testing.T) {
	docs := testutil.Documents(t, manifest(t, "mitstack-mesh-cloudnative-pg").Bytes)
	policies := []map[string]any{
		testutil.Named(t, docs, "AuthorizationPolicy", "mitstack-database-instance-ports"),
		testutil.Named(t, docs, "AuthorizationPolicy", "mitstack-database-instance-callers"),
		generatedPeers(t, "generated-app-shop.yaml"),
		generatedPeers(t, "generated-app-blog.yaml"),
	}
	instance := func(namespace, cluster string) testutil.Pod {
		return testutil.Pod{Namespace: namespace, Labels: map[string]string{"cnpg.io/cluster": cluster, "cnpg.io/podRole": "instance"}}
	}
	shop, ungenerated := instance("app-shop", "postgres"), instance("app-new", "postgres")
	operator, slice := "cluster.local/ns/cnpg-system/sa/cloudnative-pg", "cluster.local/ns/app-a1/sa/default"
	report, beside := "cluster.local/ns/mitstack-node/sa/mitstack-node-report", "cluster.local/ns/mitstack-node/sa/default"
	collector, besideCollector := clusterCopyIdentity, "cluster.local/ns/mitstack-telemetry/sa/default"
	sibling, otherDatabase, sameNamespace := "cluster.local/ns/app-shop/sa/postgres", "cluster.local/ns/app-blog/sa/orders", "cluster.local/ns/app-shop/sa/default"

	for _, p := range policies[:2] {
		assert.Equal(t, "istio-system", testutil.Field(t, p, "metadata", "namespace"), "a policy outside Istio's root namespace binds only its own")
	}
	for _, c := range []struct {
		pod       testutil.Pod
		principal string
		port      int
		admitted  bool
		why       string
	}{
		{shop, sibling, 8000, true, "a sibling instance of the same database checking the instance manager"},
		{shop, sibling, 5432, true, "a sibling instance of the same database replicating from Postgres"},
		{shop, sibling, 9187, false, "a sibling instance calling the metrics port"},
		{shop, otherDatabase, 8000, false, "an instance of another database calling the instance manager"},
		{shop, sameNamespace, 8000, false, "a pod under another account in the database's namespace calling the instance manager"},
		{shop, sameNamespace, 5432, true, "a pod under another account in the database's namespace calling Postgres"},
		{shop, slice, 8000, false, "a slice's call to the instance manager"},
		{shop, slice, 5432, true, "a slice's call to Postgres"},
		{shop, operator, 8000, true, "the operator's call to the instance manager"},
		{shop, operator, 9187, false, "a call to a port the slice policy does not name"},
		{shop, report, 8000, true, "the node report's call to the instance manager's status"},
		{shop, report, 5432, false, "the node report's call to Postgres"},
		{shop, report, 9187, false, "the node report's call to the metrics port"},
		{shop, collector, 9187, true, "the Collector's cluster copy reading the metrics port"},
		{shop, collector, 8000, false, "the Collector's cluster copy calling the instance manager"},
		{shop, collector, 9188, false, "the Collector's cluster copy calling a port no policy names"},
		{shop, besideCollector, 9187, false, "another account in the Collector's namespace calling the metrics port"},
		{shop, slice, 9187, false, "a slice's call to the metrics port"},
		{shop, "", 9187, false, "a call to the metrics port without a workload identity"},
		{ungenerated, collector, 9187, true, "the Collector's cluster copy reading a database with no generated policy yet"},
		{shop, beside, 8000, false, "another identity in the node report's namespace calling the instance manager"},
		{ungenerated, "cluster.local/ns/app-new/sa/postgres", 8000, false, "a sibling of a database whose policy is not generated yet, refused as before"},
		{ungenerated, operator, 8000, true, "the operator's call to an instance whose database has no generated policy yet"},
	} {
		assert.Equal(t, c.admitted, testutil.MeshAdmits(t, policies, c.pod, c.principal, c.port), c.why)
	}
}

// ztunnel 1.32.1 shares the 10 seconds it gives a connection evenly among its tries, and Linux sends a lost first packet
// again after 1 second, so five tries of 2 seconds each outlast one lost packet.
func TestMesh_ZtunnelTriesFourMorePodsOfAServiceWhenOneTakesNoConnection(t *testing.T) {
	daemonSet := namedDocument(t, manifest(t, "ztunnel"), "DaemonSet", "ztunnel")

	assert.Contains(t, testutil.Field(t, daemonSet, "spec", "template", "spec", "containers", "0", "env"),
		map[string]any{"name": "OUTBOUND_CONNECT_MAX_RETRIES", "value": "4"}, "a call to a Service's address would fail with the one pod ztunnel tried")
}

// Argo CD v3.5.5 applies the objects of one kind in one wave at the same time, so name order puts no policy first.
func TestMesh_SyncsTheInstanceCallersAWaveBeforeTheInstancePortsDenyWhoseRulesNoLongerNameThem(t *testing.T) {
	docs := testutil.Documents(t, manifest(t, "mitstack-mesh-cloudnative-pg").Bytes)
	wave := func(name string) int {
		return testutil.SyncWave(t, testutil.Named(t, docs, "AuthorizationPolicy", name))
	}
	assert.Less(t, wave("mitstack-database-instance-callers"), wave("mitstack-database-instance-ports"),
		"the deny drops its 8000 rule only once the ALLOW naming 8000's callers exists")
}

func TestMesh_LetsKyvernoWriteEachDatabasesPeerPolicyAndReadTheClustersItIsWrittenFor(t *testing.T) {
	generator := manifest(t, "mitstack-generate-database-peers")
	role := namedDocument(t, generator, "ClusterRole", "mitstack-kyverno-generate-database-peers")

	assert.Equal(t, "true", testutil.Field(t, role, "metadata", "labels", "rbac.kyverno.io/aggregate-to-background-controller"),
		"the role joins the background controller's, which writes what a GeneratingPolicy generates")
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{"security.istio.io"}, "resources": []any{"authorizationpolicies"},
			"verbs": []any{"create", "delete", "get", "list", "patch", "update", "watch"}},
		map[string]any{"apiGroups": []any{"postgresql.cnpg.io"}, "resources": []any{"clusters"}, "verbs": []any{"get", "list", "watch"}},
	}, testutil.Field(t, role, "rules"))
	namedDocument(t, generator, "GeneratingPolicy", "mitstack-generate-database-peers")

	reports := namedDocument(t, generator, "ClusterRole", "mitstack-kyverno-report-database-peers")
	assert.Equal(t, "true", testutil.Field(t, reports, "metadata", "labels", "rbac.kyverno.io/aggregate-to-reports-controller"),
		"Kyverno reads a GeneratingPolicy ready only once its reports controller may read what the policy matches")
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{"postgresql.cnpg.io"}, "resources": []any{"clusters"}, "verbs": []any{"get", "list", "watch"}},
	}, testutil.Field(t, reports, "rules"), "the reports controller reads the clusters and writes no peer policy")
}
