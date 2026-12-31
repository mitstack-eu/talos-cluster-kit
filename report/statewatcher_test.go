// The state watcher's manifests let it list and watch what it judges, hold no right to a Secret and give it one token of its own.
package report_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const stateWatcher = "mitstack-state-watcher"

func stateWatcherDocs(t *testing.T, in report.Inputs) []map[string]any {
	t.Helper()
	rendered, err := report.StateWatcherManifests(in)
	require.NoError(t, err)
	return testutil.Documents(t, rendered)
}

// grantedTo lists each right docs give account of mitstack-node, as "<verbs> <group>/<resource> <names> in <namespace>".
func grantedTo(t *testing.T, docs []map[string]any, account string) []string {
	t.Helper()
	var granted []string
	for _, binding := range slices.Concat(testutil.Kind(docs, "RoleBinding"), testutil.Kind(docs, "ClusterRoleBinding")) {
		require.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": account, "namespace": "mitstack-node"}}, binding["subjects"])
		kind, name := testutil.Field(t, binding, "roleRef", "kind").(string), testutil.Field(t, binding, "roleRef", "name")
		namespace := testutil.Field(t, binding, "metadata", "namespace")
		role := slices.IndexFunc(testutil.Kind(docs, kind), func(doc map[string]any) bool {
			return testutil.Field(t, doc, "metadata", "name") == name && testutil.Field(t, doc, "metadata", "namespace") == namespace
		})
		require.GreaterOrEqual(t, role, 0, "the %s %v in %v that a binding names", kind, name, namespace)
		for _, rule := range testutil.Field(t, testutil.Kind(docs, kind)[role], "rules").([]any) {
			for _, group := range testutil.Field(t, rule, "apiGroups").([]any) {
				for _, resource := range testutil.Field(t, rule, "resources").([]any) {
					right := fmt.Sprintf("%v %v/%v", testutil.Field(t, rule, "verbs"), group, resource)
					if names := testutil.ListOf(testutil.Field(t, rule, "resourceNames")); names != nil {
						right += fmt.Sprintf(" %v", names)
					}
					if namespace != nil {
						right += fmt.Sprintf(" in %v", namespace)
					}
					granted = append(granted, right)
				}
			}
		}
	}
	return granted
}

func TestStateWatcherManifests_ItsAccountListsAndWatchesWhatItJudgesMintsItsOwnTokenAndHoldsNoOtherRight(t *testing.T) {
	always := []string{
		"[list watch] apps/deployments", "[list watch] apps/statefulsets", "[list watch] apps/daemonsets",
		"[list watch] batch/cronjobs", "[list watch] batch/jobs", "[list watch] /pods", "[list watch] /nodes",
		"[list watch] argoproj.io/applications in argocd",
		"[create] /serviceaccounts/token [mitstack-state-watcher] in mitstack-node",
	}
	for name, tc := range map[string]struct {
		in   report.Inputs
		want []string
	}{
		"a cluster without runners": {inputs(reportURL), always},
		"a cluster with runners":    {runnerReportInputs(), append(slices.Clone(always), "[list watch] actions.github.com/ephemeralrunners in mitstack-runners")},
	} {
		t.Run(name, func(t *testing.T) {
			assert.ElementsMatch(t, tc.want, grantedTo(t, stateWatcherDocs(t, tc.in), stateWatcher))
		})
	}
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
		"SERVICE_ACCOUNT": stateWatcher, "ARGOCD_NAMESPACE": "argocd", "CLUSTER_APPLICATIONS": "cluster,component-*"} {
		assert.Equal(t, want, plain[key], key)
	}
	assert.NotContains(t, plain, "RUNNERS_NAMESPACE", "a cluster without runners has no such type to watch")
	assert.Equal(t, "mitstack-runners", withRunners["RUNNERS_NAMESPACE"])
	assert.True(t, strings.HasPrefix(plain["TIME_FILE"], "/tmp/"), "the file of the newest times sits on the pod's own disk")
}
