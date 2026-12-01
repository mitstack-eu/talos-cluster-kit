package components_test

import (
	"os"
	"strconv"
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
		{shop, beside, 8000, false, "another identity in the node report's namespace calling the instance manager"},
		{ungenerated, "cluster.local/ns/app-new/sa/postgres", 8000, false, "a sibling of a database whose policy is not generated yet, refused as before"},
		{ungenerated, operator, 8000, true, "the operator's call to an instance whose database has no generated policy yet"},
	} {
		assert.Equal(t, c.admitted, testutil.MeshAdmits(t, policies, c.pod, c.principal, c.port), c.why)
	}
}

// Argo CD v3.5.5 applies the objects of one kind in one wave at the same time, so name order puts no policy first.
func TestMesh_SyncsTheInstanceCallersAWaveBeforeTheInstancePortsDenyWhoseRulesNoLongerNameThem(t *testing.T) {
	docs := testutil.Documents(t, manifest(t, "mitstack-mesh-cloudnative-pg").Bytes)
	wave := func(name string) int {
		doc := testutil.Named(t, docs, "AuthorizationPolicy", name)
		annotations, _ := testutil.Field(t, doc, "metadata").(map[string]any)["annotations"].(map[string]any)
		value, ok := annotations["argocd.argoproj.io/sync-wave"].(string)
		if !ok {
			return 0
		}
		n, err := strconv.Atoi(value)
		require.NoError(t, err)
		return n
	}
	assert.Less(t, wave("mitstack-database-instance-callers"), wave("mitstack-database-instance-ports"),
		"the deny drops its 8000 rule only once the ALLOW naming 8000's callers exists")
}

func TestMesh_LetsKyvernoWriteEachDatabasesPeerPolicyAndReadTheClustersItIsWrittenFor(t *testing.T) {
	role := namedDocument(t, manifest(t, "mitstack-database-peers-access"), "ClusterRole", "mitstack-kyverno-database-peers")

	assert.Equal(t, "true", testutil.Field(t, role, "metadata", "labels", "rbac.kyverno.io/aggregate-to-background-controller"),
		"the role joins the background controller's, which writes what a GeneratingPolicy generates")
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{"security.istio.io"}, "resources": []any{"authorizationpolicies"},
			"verbs": []any{"create", "delete", "get", "list", "patch", "update", "watch"}},
		map[string]any{"apiGroups": []any{"postgresql.cnpg.io"}, "resources": []any{"clusters"}, "verbs": []any{"get", "list", "watch"}},
	}, testutil.Field(t, role, "rules"))
	assert.Equal(t, "GeneratingPolicy", testutil.Field(t, testutil.Documents(t, manifest(t, "mitstack-generate-database-peers").Bytes)[0], "kind"),
		"the default set carries the generator")

	reports := namedDocument(t, manifest(t, "mitstack-database-peers-access"), "ClusterRole", "mitstack-kyverno-database-reports")
	assert.Equal(t, "true", testutil.Field(t, reports, "metadata", "labels", "rbac.kyverno.io/aggregate-to-reports-controller"),
		"Kyverno reads a GeneratingPolicy ready only once its reports controller may read what the policy matches")
	assert.Equal(t, []any{
		map[string]any{"apiGroups": []any{"postgresql.cnpg.io"}, "resources": []any{"clusters"}, "verbs": []any{"get", "list", "watch"}},
	}, testutil.Field(t, reports, "rules"), "the reports controller reads the clusters and writes no peer policy")
}
