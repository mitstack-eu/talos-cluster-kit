package rollout_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const (
	repository = "acme/shop-cluster"
	// address is where a cluster that hosts no platform has Argo CD read its repository, and sshAddress where a hosting
	// cluster does.
	address    = "https://github.com/" + repository
	sshAddress = "ssh://git@ssh.github.com:443/" + repository + ".git"
)

var (
	flows      = testutil.ObjectRef{Group: "cilium.io", Kind: "CiliumClusterwideNetworkPolicy", Name: "mitstack-hosting-flows"}
	ssm        = testutil.ObjectRef{Group: "cilium.io", Kind: "CiliumNetworkPolicy", Namespace: "external-secrets", Name: "mitstack-external-secrets-ssm"}
	reportJob  = testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: "mitstack-node", Name: "mitstack-node-report"}
	reportRole = testutil.ObjectRef{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "mitstack-node-report"}
	dropped    = testutil.ObjectRef{Kind: "Namespace", Name: "local-path-storage"}
)

func defaultManifest(t *testing.T, name string) components.Manifest {
	t.Helper()
	i := slices.IndexFunc(components.Default().Inline, func(m components.Manifest) bool { return m.Name == name })
	require.GreaterOrEqual(t, i, 0, "the default set's inline manifest %s", name)
	return components.Default().Inline[i]
}

// nodeReport is the node report's manifest as a release renders it, posting to url.
func nodeReport(t *testing.T, url string) components.Manifest {
	t.Helper()
	out, err := report.Manifests(report.Inputs{URL: url, ListsURL: "https://api.mitstack.dev/v1/cluster-report-lists", SubscriptionID: "sub_0123456789ab", ToolsImage: testutil.ToolsImage,
		ProofScript: "echo report-proof\n", GatewayCA: testutil.GatewayTLS(t).CA})
	require.NoError(t, err)
	return components.Manifest{Name: "mitstack-node-report", Path: "report/report.yaml", Bytes: out}
}

// firstRelease carries the hosting flows, the node report and local-path's namespace.
func firstRelease(t *testing.T) rollout.Release {
	t.Helper()
	return rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{
		components.HostingPolicies()[0], nodeReport(t, "https://api.mitstack.dev/v1/cluster-reports"), defaultManifest(t, "local-path-provisioner-namespace"),
	}}
}

// secondRelease changes the report's endpoint, adds the database slices' flows and drops local-path's namespace.
func secondRelease(t *testing.T) rollout.Release {
	t.Helper()
	return rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{
		components.HostingPolicies()[0], nodeReport(t, "https://api.mitstack.dev/v2/cluster-reports"), defaultManifest(t, "mitstack-database-slices"),
	}}
}

// builtOnV0460 is a cluster Talos built from the first release's manifests, whose repository holds what v0.46.0's
// rollout committed for the hosting policies alone, synced.
func builtOnV0460(t *testing.T) *testutil.Cluster {
	t.Helper()
	var built [][]byte
	for _, m := range firstRelease(t).Components {
		built = append(built, m.Bytes)
	}
	c := testutil.BuildCluster(t, built...)
	committed := map[string][]byte{}
	for _, path := range rollout.LegacyFiles {
		data, err := os.ReadFile(filepath.Join("testdata", "v0.46.0", path))
		require.NoError(t, err)
		committed[path] = data
	}
	c.Commit(committed)
	c.Sync()
	return c
}

// upgrade commits release as a block does, its files with what it retires taken out in the same commit.
func upgrade(t *testing.T, c *testutil.Cluster, release rollout.Release) []rollout.File {
	t.Helper()
	files, err := release.Files(repository)
	require.NoError(t, err)
	retired, err := release.Retired(c.Files())
	require.NoError(t, err)
	committed := map[string][]byte{}
	for _, path := range retired {
		committed[path] = nil
	}
	for _, f := range files {
		committed[f.Path] = f.Bytes
	}
	c.Commit(committed)
	return files
}

func readBack(t *testing.T, c *testutil.Cluster, release rollout.Release) rollout.Reading {
	t.Helper()
	reading, err := release.ReadBack(c.Report())
	require.NoError(t, err)
	return reading
}

// stated is the document a manifest states under ref.
func stated(t *testing.T, manifest []byte, ref testutil.ObjectRef) map[string]any {
	t.Helper()
	return testutil.Named(t, testutil.Documents(t, manifest), ref.Kind, ref.Name)
}

func applications(t *testing.T, c *testutil.Cluster) []string {
	t.Helper()
	var body struct {
		ArgoCD struct {
			Applications []struct{ Name string } `json:"applications"`
		} `json:"argocd"`
	}
	require.NoError(t, json.Unmarshal(c.Report(), &body))
	var names []string
	for _, app := range body.ArgoCD.Applications {
		names = append(names, app.Name)
	}
	return names
}

func TestRelease_UpgradesAClusterV0460BuiltGivingEachComponentItsApplicationAndTakingOutTheHostingRoutesFiles(t *testing.T) {
	c := builtOnV0460(t)
	release := firstRelease(t)
	report := release.Components[1].Bytes

	files := upgrade(t, c, release)
	c.Sync()
	reading := readBack(t, c, release)

	var paths []string
	for _, f := range files {
		paths = append(paths, f.Path)
	}
	assert.ElementsMatch(t, paths, c.Files(), "the repository after the upgrade, with v0.46.0's hosting files taken out")
	assert.Empty(t, reading.Problem, "the read-back after Argo CD synced the release")
	assert.Subset(t, reading.Applied, []string{reportJob.String(), reportRole.String(), flows.String()}, "the objects read back")
	assert.Equal(t, stated(t, report, reportJob), c.Object(reportJob), "the report's CronJob the cluster's API serves")
	assert.Equal(t, stated(t, components.HostingPolicies()[0].Bytes, flows), c.Object(flows), "the hosting flows, which the release adopts")
	assert.NotContains(t, applications(t, c), "mitstack-hosting", "the Applications once v0.46.0's is pruned")
	assert.Contains(t, applications(t, c), "component-mitstack-node-report", "the Applications once the release is synced")
}

func TestRelease_ASecondUpgradeChangesTheReportAddsAComponentPrunesTheOneItDropsAndReadsTheSetBack(t *testing.T) {
	c := builtOnV0460(t)
	upgrade(t, c, firstRelease(t))
	c.Sync()
	next := secondRelease(t)
	databaseSlices := testutil.ObjectRef{Group: "cilium.io", Kind: "CiliumClusterwideNetworkPolicy", Name: "mitstack-database-slices"}

	upgrade(t, c, next)
	stale := readBack(t, c, next)
	c.Sync()
	reading := readBack(t, c, next)

	assert.NotEmpty(t, stale.Problem, "the read-back before Argo CD synced the release")
	assert.Empty(t, reading.Problem, "the read-back after Argo CD synced the release")
	assert.Equal(t, stated(t, next.Components[1].Bytes, reportJob), c.Object(reportJob), "the changed report's CronJob the cluster's API serves")
	assert.NotNil(t, c.Object(databaseSlices), "the added component's policy the cluster's API serves")
	assert.Nil(t, c.Object(dropped), "the dropped component's namespace the cluster's API serves")
	assert.NotContains(t, reading.Applied, dropped.String(), "the objects read back")
	assert.NotContains(t, applications(t, c), "component-local-path-provisioner-namespace", "the Applications once the dropped one is pruned")
}

func TestRelease_GivesARunningClusterTheBarmanCloudPluginThroughAnApplicationOfItsOwnThatAppliesNoObjectButThePlugins(t *testing.T) {
	database := []byte("apiVersion: postgresql.cnpg.io/v1\nkind: Cluster\nmetadata:\n  name: shared\n  namespace: app-pg\nspec:\n  instances: 2\n")
	running := testutil.ObjectRef{Group: "postgresql.cnpg.io", Kind: "Cluster", Namespace: "app-pg", Name: "shared"}
	c := testutil.BuildCluster(t, database)
	upgrade(t, c, firstRelease(t))
	c.Sync()
	plugin := testutil.Manifest(t, "plugin-barman-cloud", components.HostingServed().Served)
	next := firstRelease(t)
	next.Components = append(next.Components, plugin)
	deployment := testutil.ObjectRef{Group: "apps", Kind: "Deployment", Namespace: "cnpg-system", Name: "plugin-barman-cloud"}
	service := testutil.ObjectRef{Kind: "Service", Namespace: "cnpg-system", Name: "barman-cloud"}
	objectStores := testutil.ObjectRef{Group: "apiextensions.k8s.io", Kind: "CustomResourceDefinition", Name: "objectstores.barmancloud.cnpg.io"}
	serverCertificate := testutil.ObjectRef{Group: "cert-manager.io", Kind: "Certificate", Namespace: "cnpg-system", Name: "barman-cloud-server"}

	upgrade(t, c, next)
	stale := readBack(t, c, next)
	c.Sync()
	reading := readBack(t, c, next)

	assert.Contains(t, stale.Problem, "component-plugin-barman-cloud", "the read-back before Argo CD synced the plugin")
	assert.Empty(t, reading.Problem, "the read-back after Argo CD synced the plugin")
	assert.Contains(t, applications(t, c), "component-plugin-barman-cloud", "the Applications once the release is synced")
	assert.Subset(t, reading.Applied, []string{deployment.String(), service.String(), objectStores.String(), serverCertificate.String()}, "the objects read back")
	assert.Equal(t, stated(t, plugin.Bytes, deployment), c.Object(deployment), "the plugin's Deployment the cluster's API serves")
	assert.Equal(t, testutil.Documents(t, database)[0], c.Object(running), "a Cluster that ran before the release, which no Application of the release states")
}

func TestRelease_ReadsNothingBackBeforeArgoCDComparedAReleaseThatOnlyChangesAComponent(t *testing.T) {
	c := builtOnV0460(t)
	upgrade(t, c, firstRelease(t))
	c.Sync()
	next := firstRelease(t)
	next.Components[1] = nodeReport(t, "https://api.mitstack.dev/v2/cluster-reports")

	upgrade(t, c, next)
	reading := readBack(t, c, next)

	assert.Regexp(t, `component-mitstack-node-report does not list ConfigMap argocd/component-mitstack-node-report-[0-9a-f]{12}`, reading.Problem,
		"the read-back of a report made at the earlier release")
}

// edited is a synced cluster's report with change applied to the report component's Application.
func edited(t *testing.T, change func(app map[string]any)) []byte {
	t.Helper()
	c := builtOnV0460(t)
	upgrade(t, c, firstRelease(t))
	c.Sync()
	var report map[string]any
	require.NoError(t, json.Unmarshal(c.Report(), &report))
	for _, app := range testutil.Field(t, report, "argocd", "applications").([]any) {
		if app.(map[string]any)["name"] == "component-mitstack-node-report" {
			change(app.(map[string]any))
		}
	}
	body, err := json.Marshal(report)
	require.NoError(t, err)
	return body
}

func TestRelease_ReadsNothingBackFromAReportThatDoesNotHoldEachComponentsObjectsSynced(t *testing.T) {
	for _, tc := range []struct {
		name, report, problem string
	}{
		{"a report that is not JSON", "{", "is not a node report"},
		{"a report without a component's Application", string(edited(t, func(app map[string]any) { app["name"] = "other" })), "lists no Argo CD Application component-mitstack-node-report"},
		{"a report too large to list what it applied", string(edited(t, func(app map[string]any) { delete(app, "resources") })), "carries no list of the objects Argo CD's Application component-mitstack-node-report applied"},
		{"an Application still progressing", string(edited(t, func(app map[string]any) { app["health"] = "Progressing" })), `health "Progressing"`},
		{"a sync that still runs, as one does while its handover Job runs", string(edited(t, func(app map[string]any) {
			app["operation"] = map[string]any{"phase": "Running", "message": "waiting for completion of hook batch/Job/component-mitstack-node-report-handover"}
		})), `Argo CD's last sync of component-mitstack-node-report reads "Running": waiting for completion of hook batch/Job/component-mitstack-node-report-handover`},
		{"a sync that failed, as one does when its handover Job fails", string(edited(t, func(app map[string]any) {
			app["operation"] = map[string]any{"phase": "Failed", "message": nil}
		})), `Argo CD's last sync of component-mitstack-node-report reads "Failed"`},
		{"a report that carries no sync outcome", string(edited(t, func(app map[string]any) { delete(app, "operation") })),
			"carries no outcome of Argo CD's last sync of component-mitstack-node-report"},
		{"an object out of sync", string(edited(t, func(app map[string]any) {
			app["resources"].([]any)[0].(map[string]any)["sync"] = "OutOfSync"
		})), "OutOfSync"},
		{"an object the release does not state", string(edited(t, func(app map[string]any) {
			app["resources"] = append(app["resources"].([]any), map[string]any{"group": "", "kind": "ConfigMap", "namespace": "argocd", "name": "left", "sync": "Synced"})
		})), "component-mitstack-node-report lists ConfigMap argocd/left, which the release does not state"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reading, err := firstRelease(t).ReadBack([]byte(tc.report))

			require.NoError(t, err)
			assert.Contains(t, reading.Problem, tc.problem, "the read-back's problem")
			assert.Empty(t, reading.Applied, "the objects read back")
		})
	}
}

func TestRelease_CommitsEachComponentBeforeTheApplicationsThatApplyItWithServerSideApplyPruningAndItsFinalizer(t *testing.T) {
	release := firstRelease(t)

	files, err := release.Files(repository)
	_, refused := release.Files("not a repository")

	require.NoError(t, err)
	var paths []string
	for _, f := range files {
		paths = append(paths, f.Path)
	}
	assert.Equal(t, []string{
		"components/mitstack-hosting-flows/manifest.yaml", "components/mitstack-node-report/manifest.yaml",
		"components/local-path-provisioner-namespace/manifest.yaml",
		"cluster/component-mitstack-hosting-flows.yaml", "cluster/component-mitstack-node-report.yaml",
		"cluster/component-local-path-provisioner-namespace.yaml",
	}, paths, "the files a block commits, in order")
	app := testutil.Documents(t, files[4].Bytes)[0]
	assert.Equal(t, "component-mitstack-node-report", testutil.Field(t, app, "metadata", "name"), "the Application's name")
	assert.Equal(t, []any{"resources-finalizer.argocd.argoproj.io"}, testutil.Field(t, app, "metadata", "finalizers"), "what deleting the Application deletes")
	assert.Equal(t, address, testutil.Field(t, app, "spec", "source", "repoURL"), "the address Argo CD reads the repository at, which the release names")
	assert.Equal(t, "components/mitstack-node-report", testutil.Field(t, app, "spec", "source", "path"), "the directory it applies")
	assert.Equal(t, map[string]any{"prune": true, "selfHeal": true}, testutil.Field(t, app, "spec", "syncPolicy", "automated"), "how it syncs")
	assert.Contains(t, testutil.Field(t, app, "spec", "syncPolicy", "syncOptions"), "ServerSideApply=true", "how it applies a resource definition past 262,144 bytes")
	assert.Equal(t, -1, testutil.Field(t, app, "spec", "syncPolicy", "retry", "limit"), "how often it retries a sync another component's definition holds up")
	assert.Equal(t, true, testutil.Field(t, app, "spec", "syncPolicy", "retry", "refresh"), "a retry takes the newest commit, so a later release reaches a component whose sync keeps failing")
	assert.Error(t, refused, "a repository that is not owner/name")
}

func TestRelease_AComponentsApplicationLeavesEachLiveFieldAsTheClusterHoldsItAndEveryOtherFieldAsRendered(t *testing.T) {
	ranked := components.Manifest{Name: "shop-ranker", Bytes: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: shop-order\n  namespace: shop\ndata:\n  order: rendered\n"),
		LiveFields: []components.LiveField{{Kind: "ConfigMap", Namespace: "shop", Name: "shop-order", JSONPointer: "/data/order"}}}
	release := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{ranked, nodeReport(t, "https://api.mitstack.dev/v1/cluster-reports")}}

	files, err := release.Files(repository)

	require.NoError(t, err)
	require.Len(t, files, 4, "each component's manifest, then each one's Application")
	live, plain := testutil.Documents(t, files[2].Bytes)[0], testutil.Documents(t, files[3].Bytes)[0]
	require.Equal(t, "component-shop-ranker", testutil.Field(t, live, "metadata", "name"))
	assert.Equal(t, []any{map[string]any{"group": "", "kind": "ConfigMap", "namespace": "shop", "name": "shop-order", "jsonPointers": []any{"/data/order"}}},
		testutil.Field(t, live, "spec", "ignoreDifferences"), "self-heal leaves the field another writer keeps as it finds it")
	assert.Equal(t, []any{"ServerSideApply=true", "RespectIgnoreDifferences=true"}, testutil.Field(t, live, "spec", "syncPolicy", "syncOptions"),
		"a sync applies the field as the cluster holds it, so a later release never puts the rendered value back")
	assert.Equal(t, map[string]any{"prune": true, "selfHeal": true}, testutil.Field(t, live, "spec", "syncPolicy", "automated"), "every other field stays as rendered")
	assert.NotContains(t, testutil.Field(t, plain, "spec"), "ignoreDifferences", "a component with no live field keeps every field as rendered")
	assert.Equal(t, []any{"ServerSideApply=true"}, testutil.Field(t, plain, "spec", "syncPolicy", "syncOptions"))
}

func TestRelease_RefusesALiveFieldThatNamesNoObjectOrNoField(t *testing.T) {
	for name, field := range map[string]components.LiveField{
		"no kind":                  {Namespace: "shop", Name: "shop-order", JSONPointer: "/data/order"},
		"no name":                  {Kind: "ConfigMap", Namespace: "shop", JSONPointer: "/data/order"},
		"no pointer":               {Kind: "ConfigMap", Namespace: "shop", Name: "shop-order"},
		"a pointer of no field":    {Kind: "ConfigMap", Namespace: "shop", Name: "shop-order", JSONPointer: "data/order"},
		"a pointer to the object":  {Kind: "ConfigMap", Namespace: "shop", Name: "shop-order", JSONPointer: "/"},
		"a name breaking the YAML": {Kind: "ConfigMap", Namespace: "shop", Name: "shop-order\n  evil: true", JSONPointer: "/data/order"},
	} {
		t.Run(name, func(t *testing.T) {
			ranked := components.Manifest{Name: "shop-ranker", Bytes: []byte(shopNamespace), LiveFields: []components.LiveField{field}}

			_, err := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{ranked}}.Files(repository)

			assert.ErrorContains(t, err, "shop-ranker", "the refusal names the component whose live field %+v it cannot render", field)
		})
	}
}

func TestRelease_CommitsNoSecretsDataNoJobAndNoHookOfAComponentAndCarriesTheRestOfItsManifest(t *testing.T) {
	mixed := components.Manifest{Name: "mitstack-cluster-tokens", Bytes: []byte(strings.Join([]string{
		"apiVersion: v1\nkind: Secret\nmetadata:\n  name: mitstack-enrolment\n  namespace: mitstack-node\nstringData:\n  token: \"spent once\"\n",
		"apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: mitstack-repo-token\n  namespace: mitstack-node\n",
		"apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: mitstack-enrolment\n  namespace: mitstack-node\nspec: {}\n",
		"apiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata:\n  name: redis-secret-init\n  namespace: argocd\n  annotations:\n    \"helm.sh/hook\": pre-install,pre-upgrade\n",
		"apiVersion: v1\nkind: Secret\nmetadata:\n  name: argocd-secret\n  namespace: argocd\ntype: Opaque\n",
	}, "---\n"))}
	keyOnly := components.Manifest{Name: "mitstack-openbao-seal-key", Bytes: []byte("apiVersion: v1\nkind: Secret\nmetadata:\n  name: seal\n  namespace: openbao\ndata:\n  key: c2VhbA==\n")}

	files, err := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{mixed, keyOnly}}.Files(repository)

	require.NoError(t, err)
	require.Len(t, files, 2, "the files a block commits: the mixed manifest's carried part and its Application, and nothing of the key")
	var kept []string
	for _, doc := range testutil.Documents(t, files[0].Bytes) {
		kept = append(kept, doc["kind"].(string)+" "+testutil.Field(t, doc, "metadata", "name").(string))
		assert.Nil(t, doc["data"], "the data of %s", doc["kind"])
		assert.Nil(t, doc["stringData"], "the string data of %s", doc["kind"])
	}
	require.Len(t, kept, 4, "the documents carried: %v", kept)
	assert.Equal(t, []string{"ServiceAccount mitstack-repo-token", "Secret argocd-secret"}, kept[:2], "the component's documents carried")
	assert.Equal(t, "Job component-mitstack-cluster-tokens-handover", kept[2], "the carriage's own handover Job, the one Job and the one hook a file holds")
	assert.Regexp(t, `^ConfigMap component-mitstack-cluster-tokens-[0-9a-f]{12}$`, kept[3], "the marker that closes the file")
	assert.NotContains(t, string(files[0].Bytes), "spent once", "the enrolment token")
}

// kitHook is a Job the kit renders that Argo CD runs as a hook, in phase and wave under the delete policy policy.
func kitHook(name, phase, wave, policy string) string {
	return fmt.Sprintf("apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: %s\n  namespace: shop\n  labels:\n"+
		"    mitstack.dev/rendered-by: talos-cluster-kit\n  annotations:\n    argocd.argoproj.io/hook: %s\n"+
		"    argocd.argoproj.io/sync-wave: %q\n    argocd.argoproj.io/hook-delete-policy: %s\nspec:\n  backoffLimit: 2\n",
		name, phase, wave, policy)
}

func shopComponent(docs ...string) components.Manifest {
	return components.Manifest{Name: "shop-setup", Bytes: []byte(strings.Join(docs, "---\n"))}
}

const shopNamespace = "apiVersion: v1\nkind: Namespace\nmetadata:\n  name: shop\n"

func TestRelease_CarriesAHookTheKitRendersForEverySyncAsRenderedAndNamesItToNeitherTheHandoverNorTheReadBack(t *testing.T) {
	component := shopComponent(shopNamespace,
		kitHook("shop-key", "Sync", "-1", "BeforeHookCreation,HookSucceeded"), kitHook("shop-pull", "PostSync", "3", "BeforeHookCreation"))
	release := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{component}}
	c := testutil.BuildCluster(t)

	files := upgrade(t, c, release)
	c.Sync()
	reading := readBack(t, c, release)

	rendered, docs := testutil.Documents(t, component.Bytes), testutil.Documents(t, files[0].Bytes)
	assert.Equal(t, rendered[1], testutil.Named(t, docs, "Job", "shop-key"), "the Sync hook as the component renders it")
	assert.Equal(t, rendered[2], testutil.Named(t, docs, "Job", "shop-pull"), "the PostSync hook as the component renders it")
	handover := testutil.Named(t, docs, "Job", "component-shop-setup-handover")
	var objects struct{ Items []map[string]any }
	require.NoError(t, json.Unmarshal([]byte(testutil.ContainerEnv(t, handoverContainer(t, handover))["HANDOVER_OBJECTS"]), &objects))
	assert.Equal(t, []map[string]any{{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "shop"}}}, objects.Items,
		"the objects the handover reads, which leave out each hook Argo CD deletes or replaces")
	assert.Equal(t, "0", syncWave(t, handover), "the handover's wave, the last wave of an object, which a later hook does not move")
	assert.Empty(t, reading.Problem, "why the release does not read back")
	assert.Len(t, reading.Applied, 2, "the objects read back, the namespace and the marker and no hook: %v", reading.Applied)
	assert.Contains(t, reading.Applied, "Namespace shop")
}

func TestRelease_CarriesAComponentOfKitHooksAloneWithItsMarkerAndNoHandover(t *testing.T) {
	component := shopComponent(kitHook("shop-key", "Sync", "0", "BeforeHookCreation,HookSucceeded"))

	files, err := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{component}}.Files(repository)

	require.NoError(t, err)
	require.Len(t, files, 2, "the component's file and its Application")
	var kept []string
	for _, doc := range testutil.Documents(t, files[0].Bytes) {
		kept = append(kept, doc["kind"].(string)+" "+testutil.Field(t, doc, "metadata", "name").(string))
	}
	require.Len(t, kept, 2, "the documents carried: %v", kept)
	assert.Equal(t, "Job shop-key", kept[0], "the hook, and no handover Job, since no object of the component names Talos")
	assert.Regexp(t, `^ConfigMap component-shop-setup-[0-9a-f]{12}$`, kept[1], "the marker that closes the file")
}

func TestRelease_RefusesAComponentRenderingAJobOrHookItNeitherCarriesNorLeavesWithTheBuildForAStatedReason(t *testing.T) {
	for _, tc := range []struct {
		name, document, names string
	}{
		{"an Argo CD hook an upstream chart renders",
			"apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: chart-hook\n  namespace: shop\n  annotations:\n    argocd.argoproj.io/hook: Sync\n",
			"Job shop/chart-hook"},
		{"a hook of the kit's whose delete policy keeps its last run, so a later sync never runs it again",
			kitHook("shop-key", "Sync", "-1", "HookSucceeded"), "Job shop/shop-key"},
		{"a Job of the kit's that is no hook",
			"apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: backfill\n  namespace: shop\n  labels:\n    mitstack.dev/rendered-by: talos-cluster-kit\n",
			"Job shop/backfill"},
		{"a Job named as the enrolment Job outside the node namespace",
			"apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: mitstack-enrolment\n  namespace: shop\n", "Job shop/mitstack-enrolment"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{shopComponent(shopNamespace, tc.document)}}

			files, err := release.Files(repository)

			require.Error(t, err, "the refusal")
			assert.Zero(t, len(files), "the files of a refused release")
			assert.ErrorContains(t, err, "shop-setup", "the refusal names the component")
			assert.ErrorContains(t, err, tc.names, "the refusal names the document")
		})
	}
}

func TestRelease_RetiresOnlyTheFilesTheCarriageCommittedThatTheReleaseNoLongerStates(t *testing.T) {
	held := []string{
		"README.md", "cluster/README.md", "cluster/app-shop-application.json", "repository-credentials/app-shop-repository-secret.json",
		"openbao-init.asc", "cluster/mitstack-hosting.yaml", "hosting/policies.yaml",
		"cluster/component-mitstack-node-report.yaml", "components/mitstack-node-report/manifest.yaml",
		"cluster/component-local-path-provisioner-namespace.yaml", "components/local-path-provisioner-namespace/manifest.yaml",
		"components/README.md", "components/shop/values.yaml", "components/shop/base/manifest.yaml", "cluster/component-shop.json",
	}

	retired, err := secondRelease(t).Retired(held)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{
		"cluster/mitstack-hosting.yaml", "hosting/policies.yaml",
		"cluster/component-local-path-provisioner-namespace.yaml", "components/local-path-provisioner-namespace/manifest.yaml",
	}, retired, "the files the commit takes out")
}

func TestRelease_RefusesAComponentWhoseNameCannotNameAnApplicationOrItsHandoverJob(t *testing.T) {
	for _, tc := range []struct{ name, component string }{
		{"a name that is no Kubernetes label", "Not_A_Label"},
		{"a name that leaves no room for the handover Job's suffix", strings.Repeat("a", 50)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{
				{Name: tc.component, Bytes: []byte("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: x\n")}}}

			_, err := release.Files(repository)

			assert.ErrorContains(t, err, tc.component, "the refusal names the component")
		})
	}
}

func TestRelease_RefusesAToolsImageThatIsNotNamedByDigest(t *testing.T) {
	for _, image := range []string{"", "ghcr.io/mitstack-eu/talos-cluster-kit-tools:v0.60.0"} {
		release := firstRelease(t)
		release.ToolsImage = image

		_, err := release.Files(repository)

		assert.ErrorContains(t, err, "tools image", "Files with the tools image %q, which the handover Job would run", image)
	}
}

func TestRelease_RefusesAReleaseThatNamesNoAddressForArgoCDToReadTheRepositoryAt(t *testing.T) {
	release := firstRelease(t)
	release.RepoURL = ""

	files, err := release.Files(repository)

	assert.ErrorContains(t, err, "address", "Files of a release whose Applications would read no repository")
	assert.Empty(t, files, "the files rendered before the refusal")
}

// rootApplication is the cluster's own Application as the build applies it, reading the cluster repository at url.
func rootApplication(url string) []byte {
	return fmt.Appendf(nil, "apiVersion: argoproj.io/v1alpha1\nkind: Application\nmetadata:\n  name: cluster\n  namespace: argocd\n"+
		"spec:\n  source:\n    repoURL: %q\n    path: cluster\n", url)
}

// syncOf is the sync status the node report gives the Application app.
func syncOf(t *testing.T, c *testutil.Cluster, app string) string {
	t.Helper()
	var body struct {
		ArgoCD struct {
			Applications []struct{ Name, Sync string } `json:"applications"`
		} `json:"argocd"`
	}
	require.NoError(t, json.Unmarshal(c.Report(), &body))
	for _, a := range body.ArgoCD.Applications {
		if a.Name == app {
			return a.Sync
		}
	}
	require.Failf(t, "not reported", "the node report lists no Application %s", app)
	return ""
}

// The cluster holds a repository credential for its root Application's address alone, as the build gives it.
func TestRelease_ArgoCDAppliesAComponentOnlyWhenItsApplicationReadsTheRootApplicationsAddress(t *testing.T) {
	for _, tc := range []struct {
		name, address, sync string
		served              bool
		problem             string
	}{
		{"a release at the root Application's address has each component synced and its objects applied", address, "Synced", true, ""},
		{"a release at another address leaves each component at sync Unknown with nothing applied", sshAddress, "Unknown", false,
			`Argo CD's Application component-mitstack-node-report reads sync "Unknown"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testutil.BuildCluster(t, rootApplication(address))
			release := firstRelease(t)
			release.RepoURL = tc.address

			upgrade(t, c, release)
			c.Sync()
			reading := readBack(t, c, release)

			assert.Equal(t, tc.sync, syncOf(t, c, "component-mitstack-node-report"), "the report component's sync status")
			assert.Equal(t, tc.served, c.Object(reportJob) != nil, "whether the cluster's API serves the report's CronJob")
			if tc.problem == "" {
				assert.Empty(t, reading.Problem, "the read-back of a release Argo CD synced")
			} else {
				assert.Contains(t, reading.Problem, tc.problem, "the read-back's problem")
			}
		})
	}
}

// handoverJob is the one Job a component's file holds.
func handoverJob(t *testing.T, manifest []byte) map[string]any {
	t.Helper()
	jobs := testutil.Kind(testutil.Documents(t, manifest), "Job")
	require.Len(t, jobs, 1, "the Jobs a component's file holds")
	return jobs[0]
}

func handoverContainer(t *testing.T, job map[string]any) any {
	t.Helper()
	return testutil.Field(t, job, "spec", "template", "spec", "containers", "0")
}

// handoverObjectCount is how many objects the report component's handover Job names.
func handoverObjectCount(t *testing.T) int {
	t.Helper()
	var objects struct{ Items []any }
	require.NoError(t, json.Unmarshal([]byte(testutil.ContainerEnv(t, handoverContainer(t, handoverJob(t, reportFile(t))))["HANDOVER_OBJECTS"]), &objects))
	return len(objects.Items)
}

// reportFile is the node report component's file of the first release.
func reportFile(t *testing.T) []byte {
	t.Helper()
	files, err := firstRelease(t).Files(repository)
	require.NoError(t, err)
	require.Equal(t, "components/mitstack-node-report/manifest.yaml", files[1].Path)
	return files[1].Bytes
}

// syncWave is the wave Argo CD applies doc in, which is zero for a document that names none.
func syncWave(t *testing.T, doc map[string]any) string {
	t.Helper()
	annotations, _ := testutil.Field(t, doc, "metadata").(map[string]any)["annotations"].(map[string]any)
	wave, _ := annotations["argocd.argoproj.io/sync-wave"].(string)
	if wave == "" {
		return "0"
	}
	return wave
}

func TestRelease_RunsAComponentsHandoverJobAndAppliesItsMarkerInTheWaveOfItsLastObject(t *testing.T) {
	inWaves := func(first, later string) func(t *testing.T) []byte {
		return func(t *testing.T) []byte {
			document := "apiVersion: v1\nkind: Namespace\nmetadata:\n  name: %s\n  annotations:\n    argocd.argoproj.io/sync-wave: %q\n---\n"
			waved := components.Manifest{Name: "waved", Bytes: fmt.Appendf(nil, document+document, "first", first, "later", later)}
			files, err := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: []components.Manifest{waved}}.Files(repository)
			require.NoError(t, err)
			return files[0].Bytes
		}
	}
	for _, tc := range []struct {
		name              string
		file              func(t *testing.T) []byte
		last, job, marker string
	}{
		{"a component whose objects name no wave", reportFile, "0", "0", "0"},
		{"a component whose last object syncs in wave 3", inWaves("0", "3"), "3", "3", "3"},
		{"a component whose objects all sync in waves before 0", inWaves("-5", "-2"), "-2", "-2", "-2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := tc.file(t)
			docs := testutil.Documents(t, file)

			job, marker := handoverJob(t, file), docs[len(docs)-1]

			assert.Equal(t, "Sync", testutil.Field(t, job, "metadata", "annotations", "argocd.argoproj.io/hook"), "Argo CD runs the Job during the sync and keeps no such object applied")
			assert.Equal(t, tc.last, syncWave(t, docs[len(docs)-3]), "the wave of the component's last object")
			assert.Equal(t, tc.job, syncWave(t, job), "the Job's wave: no later wave, which Argo CD would start only once every object reads Healthy, so an object a dropped field keeps unhealthy is handed over too")
			assert.Equal(t, "ConfigMap", marker["kind"], "the document that closes the file")
			assert.Equal(t, tc.marker, syncWave(t, marker), "the marker's wave: no later wave either, so the handover adds no step to a sync and none that waits on health")
		})
	}
}

func TestRelease_RunsAHandoverJobThatNamesEveryObjectTheComponentStates(t *testing.T) {
	file := reportFile(t)
	docs := testutil.Documents(t, file)
	var want []any
	for _, doc := range docs[:len(docs)-1] {
		if doc["kind"] == "Job" {
			continue
		}
		metadata := map[string]any{"name": testutil.Field(t, doc, "metadata", "name")}
		if namespace := testutil.Field(t, doc, "metadata", "namespace"); namespace != nil {
			metadata["namespace"] = namespace
		}
		want = append(want, map[string]any{"apiVersion": doc["apiVersion"], "kind": doc["kind"], "metadata": metadata})
	}
	require.Greater(t, len(want), 5, "the objects the report's component states")

	job := handoverJob(t, file)
	env := testutil.ContainerEnv(t, handoverContainer(t, job))

	assert.Equal(t, "component-mitstack-node-report-handover", testutil.Field(t, job, "metadata", "name"))
	assert.Equal(t, "BeforeHookCreation,HookSucceeded", testutil.Field(t, job, "metadata", "annotations", "argocd.argoproj.io/hook-delete-policy"),
		"a Job that succeeded goes, and one that failed stays to be read until the next attempt replaces it")
	var objects map[string]any
	require.NoError(t, json.Unmarshal([]byte(env["HANDOVER_OBJECTS"]), &objects), "HANDOVER_OBJECTS: %s", env["HANDOVER_OBJECTS"])
	assert.Equal(t, "List", objects["kind"])
	assert.Equal(t, want, objects["items"], "the objects the Job reads, which are the component's and never the marker Argo CD alone creates")
	assert.Equal(t, constants.KubernetesFieldManagerName, env["HANDOVER_TALOS_MANAGER"], "the field manager Talos creates an object under")
	assert.Equal(t, "argocd-controller", env["HANDOVER_ARGOCD_MANAGER"], "the field manager Argo CD applies under, which the Job waits for on each object")
	assert.Equal(t, "120s", env["HANDOVER_ADOPTION_TIMEOUT"], "how long the Job waits for Argo CD to apply the objects of its own sync")
}

func TestRelease_NamesItsMarkerForTheHandoverJobToo(t *testing.T) {
	release := firstRelease(t)
	moved := firstRelease(t)
	moved.ToolsImage = strings.Replace(testutil.ToolsImage, "v0.1.0", "v0.2.0", 1)
	marker := func(r rollout.Release) any {
		files, err := r.Files(repository)
		require.NoError(t, err)
		docs := testutil.Documents(t, files[1].Bytes)
		return testutil.Field(t, docs[len(docs)-1], "metadata", "name")
	}

	assert.NotEqual(t, marker(release), marker(moved),
		"the marker of a file whose handover Job changed, so each Application syncs once and runs the Job a release changes")
}

func TestRelease_RunsTheHandoverInTheToolsImageAsArgoCDsApplicationControllerWithoutRootOrAWritableRoot(t *testing.T) {
	job := handoverJob(t, reportFile(t))
	pod := testutil.Field(t, job, "spec", "template", "spec")
	c := handoverContainer(t, job)

	assert.Equal(t, "argocd", testutil.Field(t, job, "metadata", "namespace"))
	assert.Equal(t, "argocd-application-controller", testutil.Field(t, pod, "serviceAccountName"),
		"the one identity that applies the component's objects, so the cluster gains no other that may patch them")
	assert.Equal(t, "Never", testutil.Field(t, pod, "restartPolicy"))
	assert.Equal(t, 0, testutil.Field(t, job, "spec", "backoffLimit"), "Argo CD's own retry runs a failed handover again")
	assert.Equal(t, testutil.ToolsImage, testutil.Field(t, c, "image"))
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/handover.sh"}, testutil.Field(t, c, "command"), "the Job runs the script the tools image carries")
	assert.Equal(t, true, testutil.Field(t, pod, "securityContext", "runAsNonRoot"))
	assert.Equal(t, true, testutil.Field(t, c, "securityContext", "readOnlyRootFilesystem"))
	assert.Equal(t, false, testutil.Field(t, c, "securityContext", "allowPrivilegeEscalation"))
	assert.Equal(t, []any{"ALL"}, testutil.Field(t, c, "securityContext", "capabilities", "drop"))
}

func TestRelease_TheKitsArgoCDGivesItsApplicationControllerEveryRightTheHandoverUses(t *testing.T) {
	docs := testutil.Documents(t, testutil.Manifest(t, "argocd", components.Default().Served).Bytes)
	pod := testutil.Field(t, handoverJob(t, reportFile(t)), "spec", "template", "spec")
	subject := map[string]any{"kind": "ServiceAccount", "name": testutil.Field(t, pod, "serviceAccountName"), "namespace": "argocd"}

	var role any
	for _, binding := range testutil.Kind(docs, "ClusterRoleBinding") {
		if slices.ContainsFunc(testutil.Field(t, binding, "subjects").([]any), func(s any) bool { return assert.ObjectsAreEqual(subject, s) }) {
			role = testutil.Field(t, binding, "roleRef", "name")
		}
	}

	require.NotNil(t, role, "the kit's Argo CD binds no ClusterRole to %v", subject)
	roles := slices.DeleteFunc(testutil.Kind(docs, "ClusterRole"), func(r map[string]any) bool { return testutil.Field(t, r, "metadata", "name") != role })
	require.Len(t, roles, 1, "the ClusterRole %v", role)
	assert.Contains(t, roles[0]["rules"], map[string]any{"apiGroups": []any{"*"}, "resources": []any{"*"}, "verbs": []any{"*"}},
		"the handover reads and server-side applies every kind a component states, a ClusterRole's rules among them")
}

const fakeKubectl = `case "$*" in
get*--watch*)
  printf '%b' "${FAKE_WATCH-Apply\\n}"
  [ "${FAKE_WATCH_THEN:-0}" != hold ] || exec tail -f /dev/null
  exit "${FAKE_WATCH_THEN:-0}"
  ;;
get*)
  read_count=$(cat "$FAKE_DIR/reads" 2> /dev/null || echo 0)
  echo $((read_count + 1)) > "$FAKE_DIR/reads"
  [ "${FAKE_GET_EXIT:-0}" = 0 ] || exit "$FAKE_GET_EXIT"
  if [ "$read_count" = 0 ]; then cat "$FAKE_DIR/live.json"; else cat "$FAKE_DIR/after.json"; fi
  ;;
apply*)
  for last; do :; done
  cp "$last" "$FAKE_DIR/applied.json"
  exit "${FAKE_APPLY_EXIT:-0}"
  ;;
esac`

// live is an object as the API serves it with its managed fields, each manager having applied it server-side.
func live(apiVersion, kind, namespace, name string, managers ...string) map[string]any {
	metadata := map[string]any{"name": name, "resourceVersion": "7"}
	if namespace != "" {
		metadata["namespace"] = namespace
	}
	var managed []any
	for _, m := range managers {
		managed = append(managed, map[string]any{"manager": m, "operation": "Apply", "apiVersion": apiVersion, "fieldsType": "FieldsV1"})
	}
	metadata["managedFields"] = managed
	return map[string]any{"apiVersion": apiVersion, "kind": kind, "metadata": metadata, "spec": map[string]any{"kept": true}}
}

func list(t *testing.T, objects ...map[string]any) []byte {
	t.Helper()
	data, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": objects})
	require.NoError(t, err)
	return data
}

type handoverRun struct {
	calls   []string
	applied []byte
	out     string
	err     error
}

// runHandover runs the script the report component's Job names, with its environment, against a cluster that serves
// before on the first read and after on a later one.
func runHandover(t *testing.T, before, after []byte, env ...string) handoverRun {
	t.Helper()
	c := handoverContainer(t, handoverJob(t, reportFile(t)))
	script, err := os.ReadFile(filepath.Join("scripts", "handover.sh"))
	require.NoError(t, err)
	fakes := testutil.NewTools(t, map[string]string{"kubectl": fakeKubectl})
	require.NoError(t, os.WriteFile(filepath.Join(fakes.Dir, "live.json"), before, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(fakes.Dir, "after.json"), after, 0o644))
	vars := []string{"FAKE_DIR=" + fakes.Dir}
	for name, value := range testutil.ContainerEnv(t, c) {
		vars = append(vars, name+"="+value)
	}

	out, err := testutil.RunBash(t, string(script), fakes.Env(append(vars, env...)...))

	applied, _ := os.ReadFile(filepath.Join(fakes.Dir, "applied.json"))
	return handoverRun{calls: fakes.Calls(t), applied: applied, out: out, err: err}
}

var (
	bothApplied = live("batch/v1", "CronJob", "mitstack-node", "mitstack-node-report", "talos", "argocd-controller")
	roleApplied = live("rbac.authorization.k8s.io/v1", "ClusterRole", "", "mitstack-node-report", "argocd-controller", "talos")
	argoCDOnly  = live("v1", "ServiceAccount", "mitstack-node", "mitstack-node-report", "argocd-controller")
	talosOnly   = live("v1", "ConfigMap", "mitstack-node", "mitstack-node-report", "talos")
)

// updatedByTalos is an object Argo CD applied that names Talos for a plain write, which no server-side apply gives up.
func updatedByTalos() map[string]any {
	object := live("v1", "Namespace", "", "mitstack-node", "argocd-controller")
	metadata := object["metadata"].(map[string]any)
	metadata["managedFields"] = append(metadata["managedFields"].([]any), map[string]any{"manager": "talos", "operation": "Update"})
	return object
}

func TestHandover_GivesUpTalossFieldsOnEachObjectTalosAndArgoCDBothAppliedAndOnNoOther(t *testing.T) {
	handedOver := list(t, live("batch/v1", "CronJob", "mitstack-node", "mitstack-node-report", "argocd-controller"),
		live("rbac.authorization.k8s.io/v1", "ClusterRole", "", "mitstack-node-report", "argocd-controller"))

	run := runHandover(t, list(t, bothApplied, argoCDOnly, roleApplied), handedOver)

	waits := handoverObjectCount(t)

	require.NoError(t, run.err, run.out)
	require.Len(t, run.calls, waits+3, "the calls: %v", run.calls)
	for i, call := range run.calls[:waits] {
		assert.Regexp(t, `^kubectl get [a-z]+\.v[0-9a-z]+\.[0-9a-z.-]* --field-selector=metadata\.name=\S+ --watch -o jsonpath=\{\.metadata\.managedFields\[\?\(@\.manager=="argocd-controller"\)\]\.operation\}\{"\\n"\}( -n \S+)?$`, call,
			"watch %d of %d, one for each object, read until Argo CD's field manager shows an apply", i+1, waits)
	}
	assert.Contains(t, run.calls[:waits], `kubectl get cronjob.v1.batch --field-selector=metadata.name=mitstack-node-report --watch -o jsonpath={.metadata.managedFields[?(@.manager=="argocd-controller")].operation}{"\n"} -n mitstack-node`,
		"the watch of a namespaced object, by its kind, version and group")
	assert.Contains(t, run.calls[:waits], `kubectl get clusterrole.v1.rbac.authorization.k8s.io --field-selector=metadata.name=mitstack-node-report --watch -o jsonpath={.metadata.managedFields[?(@.manager=="argocd-controller")].operation}{"\n"}`,
		"the watch of a cluster-wide object, in no namespace")
	assert.Contains(t, run.out, "handover: waiting up to 120s for Argo CD to apply each object the component states", "what the handover says as its wait begins")
	assert.Regexp(t, `^kubectl get -f \S+ --show-managed-fields -o json$`, run.calls[waits], "the read of every object the component states")
	assert.Regexp(t, `^kubectl apply --server-side --validate=false --field-manager=talos -f \S+$`, run.calls[waits+1],
		"an apply under Talos's name with no force, which states no field and so gives up each field Talos owns")
	assert.Regexp(t, `^kubectl get -f \S+ --show-managed-fields -o json$`, run.calls[waits+2], "the read that checks the handover took")
	assert.JSONEq(t, `{"apiVersion": "v1", "kind": "List", "items": [
		{"apiVersion": "batch/v1", "kind": "CronJob", "metadata": {"name": "mitstack-node-report", "namespace": "mitstack-node"}},
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": {"name": "mitstack-node-report"}}]}`,
		string(run.applied), "what the apply states: each object's identity and nothing else")
	assert.Contains(t, run.out, "CronJob mitstack-node/mitstack-node-report", "the report of what it handed over")
	assert.Contains(t, run.out, "ClusterRole mitstack-node-report", "the report of what it handed over")
}

func TestHandover_ReadsEachWatchPastTheObjectsChangesUntilArgoCDHasAppliedIt(t *testing.T) {
	run := runHandover(t, list(t, argoCDOnly), nil, `FAKE_WATCH=\n\nUpdate\nUpdate Apply\n`, "FAKE_WATCH_THEN=hold")

	require.NoError(t, run.err, run.out)
	require.Len(t, run.calls, handoverObjectCount(t)+1, "the calls, a watch for each object and a read: %v", run.calls)
	for _, call := range run.calls[:handoverObjectCount(t)] {
		assert.Contains(t, call, " --watch ", "each object's watch, which the handover stops once Argo CD's apply shows")
	}
}

func TestHandover_NamesOnlyTheObjectsArgoCDHasNotAppliedWhenTheWaitEnds(t *testing.T) {
	createdByTalos := live("v1", "ServiceAccount", "mitstack-node", "mitstack-node-report", "talos")

	run := runHandover(t, list(t, bothApplied, createdByTalos), nil, `FAKE_WATCH=\n`, "FAKE_WATCH_THEN=hold", "HANDOVER_ADOPTION_TIMEOUT=1s")

	require.Error(t, run.err, run.out)
	require.NotEmpty(t, run.calls)
	assert.Regexp(t, `^kubectl get -f \S+ --ignore-not-found --show-managed-fields -o json$`, run.calls[len(run.calls)-1],
		"the read of each object's field managers once the wait ends")
	assert.Contains(t, run.out, "ServiceAccount mitstack-node/mitstack-node-report", "an object Talos alone applied")
	assert.Contains(t, run.out, "ClusterRole mitstack-node-report", "an object the component states that does not exist")
	assert.NotContains(t, run.out, "CronJob mitstack-node/mitstack-node-report", "the object Argo CD applied")
}

func TestHandover_AppliesNothingWhenNoObjectNamesTalos(t *testing.T) {
	run := runHandover(t, list(t, argoCDOnly), nil)

	require.NoError(t, run.err, run.out)
	assert.Len(t, run.calls, handoverObjectCount(t)+1, "the calls, the waits and a read alone: %v", run.calls)
}

func TestHandover_ReadsOneObjectAsKubectlPrintsItOutsideAList(t *testing.T) {
	one, err := json.Marshal(bothApplied)
	require.NoError(t, err)
	after, err := json.Marshal(live("batch/v1", "CronJob", "mitstack-node", "mitstack-node-report", "argocd-controller"))
	require.NoError(t, err)

	run := runHandover(t, one, after)

	require.NoError(t, run.err, run.out)
	assert.Contains(t, string(run.applied), `"CronJob"`, "what the apply states")
}

func TestHandover_FailsNamingWhatItCouldNotHandOver(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after []byte
		env           []string
		says          string
		applies       bool
	}{
		{"an object Talos created that Argo CD has not applied, whose every field the apply would take away",
			list(t, bothApplied, talosOnly), nil, nil, "ConfigMap mitstack-node/mitstack-node-report", false},
		{"an object that names Talos for a plain write, which an apply cannot give up",
			list(t, bothApplied, updatedByTalos()), nil, nil, "Namespace mitstack-node", false},
		{"an object Argo CD does not apply within the wait", list(t, bothApplied), nil,
			[]string{`FAKE_WATCH=\n`, "FAKE_WATCH_THEN=hold", "HANDOVER_ADOPTION_TIMEOUT=1s"}, "within 1s", false},
		{"an object Argo CD wrote within the wait by a plain write, which is no apply", list(t, bothApplied), nil,
			[]string{`FAKE_WATCH=Update\n`, "FAKE_WATCH_THEN=hold", "HANDOVER_ADOPTION_TIMEOUT=1s"}, "within 1s", false},
		{"a watch that ends before Argo CD applies the object", list(t, bothApplied), nil, []string{`FAKE_WATCH=\n`, "FAKE_WATCH_THEN=1"}, "ended before Argo CD applied it", false},
		{"a timeout that is no number of seconds", list(t, bothApplied), nil, []string{"HANDOVER_ADOPTION_TIMEOUT=2m"}, "not a number of seconds", false},
		{"objects that cannot be read", list(t, bothApplied), nil, []string{"FAKE_GET_EXIT=1"}, "cannot read", false},
		{"an apply the API server refuses", list(t, bothApplied), nil, []string{"FAKE_APPLY_EXIT=1"}, "refused", true},
		{"an object that still names Talos after the apply", list(t, bothApplied), list(t, bothApplied), nil, "CronJob mitstack-node/mitstack-node-report still", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := runHandover(t, tc.before, tc.after, tc.env...)

			require.Error(t, run.err, run.out)
			assert.Contains(t, run.out, tc.says, "what the handover printed")
			assert.Equal(t, tc.applies, strings.Contains(strings.Join(run.calls, "\n"), "kubectl apply"), "whether it applied: %v", run.calls)
		})
	}
}

func TestRelease_ReadsTheSSMPolicyBackFromAClusterBuiltOnV0320(t *testing.T) {
	built, err := os.ReadFile("testdata/v0.32.0-flows.yaml")
	require.NoError(t, err)
	c := testutil.BuildCluster(t, built)
	release := rollout.Release{ToolsImage: testutil.ToolsImage, RepoURL: address, Components: components.HostingPolicies()}

	upgrade(t, c, release)
	c.Sync()
	reading := readBack(t, c, release)

	assert.Empty(t, reading.Problem, "the read-back after Argo CD synced the release")
	assert.Contains(t, reading.Applied, ssm.String(), "the objects read back")
	assert.Equal(t, stated(t, components.HostingPolicies()[0].Bytes, ssm), c.Object(ssm), "the SSM policy the cluster's API serves")
	assert.Equal(t, stated(t, components.HostingPolicies()[0].Bytes, flows), c.Object(flows), "the hosting flows, which the release changes from those v0.32.0 built")
}
