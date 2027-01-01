// The state watcher's manifests let it list and watch what it judges, hold no right to a Secret and give it one token of its own.
package report_test

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const stateWatcher = "mitstack-state-watcher"

func stateWatcherDocs(t *testing.T, in report.Inputs) []map[string]any {
	t.Helper()
	rendered, err := report.StateWatcherManifests(in)
	require.NoError(t, err)
	return testutil.Documents(t, rendered)
}

func TestStateWatcherManifests_ItsAccountListsAndWatchesWhatItJudgesMintsItsOwnTokenAndHoldsNoOtherRight(t *testing.T) {
	always := []string{
		"[list watch] apps/deployments", "[list watch] apps/statefulsets", "[list watch] apps/daemonsets",
		"[list watch] batch/cronjobs", "[list watch] batch/jobs", "[list watch] /pods", "[list watch] /nodes",
		"[list watch] argoproj.io/applications in argocd",
		"[create] /serviceaccounts/token [mitstack-state-watcher] in mitstack-node",
		"[list watch] /configmaps [mitstack-node-readings] in mitstack-node",
	}
	for _, kind := range []string{"/limitranges", "/namespaces", "/persistentvolumeclaims", "/resourcequotas", "/serviceaccounts", "/services",
		"argoproj.io/applications", "argoproj.io/appprojects", "barmancloud.cnpg.io/objectstores", "external-secrets.io/externalsecrets",
		"networking.k8s.io/ingresses", "networking.k8s.io/networkpolicies", "postgresql.cnpg.io/clusters", "postgresql.cnpg.io/databaseroles",
		"postgresql.cnpg.io/databases", "rbac.authorization.k8s.io/rolebindings", "rbac.authorization.k8s.io/roles"} {
		always = append(always, "[list watch] "+kind)
	}
	for name, tc := range map[string]struct {
		in   report.Inputs
		want []string
	}{
		"a cluster without runners": {inputs(reportURL), always},
		"a cluster with runners":    {runnerReportInputs(), append(slices.Clone(always), "[list watch] actions.github.com/ephemeralrunners in mitstack-runners")},
	} {
		t.Run(name, func(t *testing.T) {
			assert.ElementsMatch(t, tc.want, testutil.Rights(t, withoutBindingsOf(t, stateWatcherDocs(t, tc.in), "mitstack-node-report"), "mitstack-node", stateWatcher))
		})
	}
}

// withoutBindingsOf is docs without each binding of account, so a binding of a third account still fails the reading of rights.
func withoutBindingsOf(t *testing.T, docs []map[string]any, account string) []map[string]any {
	t.Helper()
	return slices.DeleteFunc(docs, func(doc map[string]any) bool {
		kind := doc["kind"].(string)
		return (kind == "RoleBinding" || kind == "ClusterRoleBinding") && testutil.Field(t, doc, "subjects", "0", "name") == account
	})
}

func TestStateWatcherManifests_TheNodeReportMayWriteTheOneConfigMapItLeavesItsReadingsIn(t *testing.T) {
	docs := stateWatcherDocs(t, inputs(reportURL))

	readings := testutil.Named(t, docs, "ConfigMap", "mitstack-node-readings")

	assert.Equal(t, "mitstack-node", testutil.Field(t, readings, "metadata", "namespace"))
	assert.NotContains(t, readings, "data", "a sync leaves what the report wrote")
	assert.Equal(t, []string{"[get patch] /configmaps [mitstack-node-readings] in mitstack-node"},
		testutil.Rights(t, withoutBindingsOf(t, docs, stateWatcher), "mitstack-node", "mitstack-node-report"))
}

// Every reading waits ten seconds for its watches, in which a dead connection must be found out.
func TestStateWatcherManifests_ADeadConnectionToTheAPIServerEndsWithinTheWaitOfAReading(t *testing.T) {
	env := testutil.ContainerEnv(t, testutil.Field(t, testutil.Named(t, stateWatcherDocs(t, inputs(reportURL)), "Deployment", stateWatcher), "spec", "template", "spec", "containers", "0"))

	idle, err := strconv.Atoi(env["HTTP2_READ_IDLE_TIMEOUT_SECONDS"])
	require.NoError(t, err)
	ping, err := strconv.Atoi(env["HTTP2_PING_TIMEOUT_SECONDS"])
	require.NoError(t, err)

	assert.Positive(t, idle)
	assert.Positive(t, ping)
	assert.Less(t, idle+ping, 10)
}

// The admission policy narrows what the right to mint a token allows, so it must be there before the right is.
func TestStateWatcherManifests_ThePolicyOverItsTokensAppliesBeforeEveryRightAndFailsClosed(t *testing.T) {
	docs := stateWatcherDocs(t, inputs(reportURL))

	policy, binding := testutil.Named(t, docs, "ValidatingAdmissionPolicy", stateWatcher), testutil.Named(t, docs, "ValidatingAdmissionPolicyBinding", stateWatcher)

	assert.Equal(t, "Fail", testutil.Field(t, policy, "spec", "failurePolicy"))
	assert.Equal(t, stateWatcher, testutil.Field(t, binding, "spec", "policyName"))
	assert.Equal(t, []any{"Deny"}, testutil.Field(t, binding, "spec", "validationActions"))
	for _, kind := range []string{"Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding"} {
		for _, right := range testutil.Kind(docs, kind) {
			assert.Less(t, testutil.SyncWave(t, policy), testutil.SyncWave(t, right), "the policy applies before each %s", kind)
			assert.Less(t, testutil.SyncWave(t, binding), testutil.SyncWave(t, right), "the policy's binding applies before each %s", kind)
		}
	}
}

func TestStateWatcherManifests_OnePodAtATimeRunsWithTheReportTokenAsAFileAndLeavesALostNodeWithinAMinute(t *testing.T) {
	deployment := testutil.Named(t, stateWatcherDocs(t, inputs(reportURL)), "Deployment", stateWatcher)
	pod := testutil.Field(t, deployment, "spec", "template", "spec")
	container := testutil.Field(t, pod, "containers", "0")

	assert.Equal(t, 1, testutil.Field(t, deployment, "spec", "replicas"))
	assert.Equal(t, "Recreate", testutil.Field(t, deployment, "spec", "strategy", "type"), "two senders at once would each overwrite the other's states")
	token := testutil.Item(t, pod, "report-token", "volumes")
	assert.Equal(t, report.TokenSecret, testutil.Field(t, token, "secret", "secretName"))
	mount := testutil.Item(t, container, "report-token", "volumeMounts")
	assert.Equal(t, true, testutil.Field(t, mount, "readOnly"))
	assert.Equal(t, fmt.Sprint(testutil.Field(t, mount, "mountPath"), "/token"), testutil.ContainerEnv(t, container)["REPORT_TOKEN_FILE"])
	for _, taint := range []string{"node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable"} {
		assert.Contains(t, testutil.Field(t, pod, "tolerations"), map[string]any{"key": taint, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 30})
	}
}

func TestStateWatcherManifests_NamesWhatTheProgramReads(t *testing.T) {
	settings := func(in report.Inputs) map[string]string {
		return testutil.ContainerEnv(t, testutil.Field(t, testutil.Named(t, stateWatcherDocs(t, in), "Deployment", stateWatcher), "spec", "template", "spec", "containers", "0"))
	}

	plain, withRunners := settings(inputs(reportURL)), settings(runnerReportInputs())

	for key, want := range map[string]string{"MITSTACK_PLATFORM_ORIGIN": "https://api.mitstack.dev", "SUBSCRIPTION_ID": "sub_0123456789ab", "RESOURCE": "example.cluster",
		"SERVICE_ACCOUNT": stateWatcher, "READINGS_CONFIGMAP": "mitstack-node-readings", "ARGOCD_NAMESPACE": "argocd", "CLUSTER_APPLICATIONS": "cluster,repository-credentials,component-*"} {
		assert.Equal(t, want, plain[key], key)
	}
	assert.NotContains(t, plain, "RUNNERS_NAMESPACE", "a cluster without runners has no such type to watch")
	assert.Equal(t, "mitstack-runners", withRunners["RUNNERS_NAMESPACE"])
	assert.True(t, strings.HasPrefix(plain["TIME_FILE"], "/tmp/"), "the file of the newest times sits on the pod's own disk")
}

func TestDirectStateWatcherManifests_DifferFromTheMirroredOnesOnlyInANameNoMirrorAnswersFor(t *testing.T) {
	in := inputs(reportURL)
	in.ToolsImage = tools.Image
	mirrored, err := report.StateWatcherManifests(in)
	require.NoError(t, err)

	direct, err := report.DirectStateWatcherManifests(in)
	require.NoError(t, err)

	path, ok := strings.CutPrefix(tools.Image, "ghcr.io/")
	require.True(t, ok, "the kit publishes its tools image on GitHub")
	assert.Equal(t, strings.ReplaceAll(string(mirrored), "image: "+tools.Image, "image: ghcr.io:443/"+path), string(direct))
	assert.NotContains(t, components.MirroredRegistries, "ghcr.io:443", "a node asks its mirror only for the names listed")
}

func TestDirectStateWatcherManifests_RefuseEveryImageButTheKitsToolsImageByDigest(t *testing.T) {
	name, digest, _ := strings.Cut(tools.Image, "@")
	for what, image := range map[string]string{
		"another image on the same registry": testutil.ToolsImage,
		"an image whose name starts alike":   strings.Replace(tools.Image, "-tools:", "-tools-extra:", 1),
		"the same name on another registry":  strings.Replace(tools.Image, "ghcr.io/", "quay.io/", 1),
		"the tools image by its tag alone":   name,
		"the tools image of another release": name + "@sha256:" + strings.Repeat("1", 64),
		"the tools image with a port":        strings.Replace(tools.Image, "ghcr.io/", "ghcr.io:443/", 1),
		"a digest alone":                     digest,
	} {
		t.Run(what, func(t *testing.T) {
			in := inputs(reportURL)
			in.ToolsImage = image

			rendered, err := report.DirectStateWatcherManifests(in)

			assert.ErrorContains(t, err, image)
			assert.Empty(t, rendered)
		})
	}
}

func TestStateWatcherManifests_RefuseAnImageNameThatPassesTheMirror(t *testing.T) {
	in := inputs(reportURL)
	in.ToolsImage = strings.Replace(tools.Image, "ghcr.io/", "ghcr.io:443/", 1)

	_, err := report.StateWatcherManifests(in)

	assert.ErrorContains(t, err, in.ToolsImage)
}
