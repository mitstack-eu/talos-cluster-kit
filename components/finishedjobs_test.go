package components_test

// Each served right over finished Jobs lets one account give its own CronJob's Jobs the one-day TTL and nothing else.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestFinishedJobs_EachManifestLetsItsAccountGiveItsOwnCronJobsJobsTheDayLongTTLAloneAndRefusesWhatItCannotJudge(t *testing.T) {
	served := components.Default().WithLeaseFinishedJobs().Served
	for _, tc := range []struct {
		manifest, policy, role, account string
		verbs                           []any
	}{
		{"mitstack-report-finished-jobs", "mitstack-report-finished-job-ttl", "mitstack-node-report-finished-jobs",
			"mitstack-node-report", []any{"get", "patch"}},
		{"mitstack-lease-finished-jobs", "mitstack-lease-finished-job-ttl", "mitstack-telemetry-lease-finished-jobs",
			"mitstack-telemetry-lease", []any{"list", "patch"}},
	} {
		t.Run(tc.manifest, func(t *testing.T) {
			docs := testutil.Documents(t, testutil.Manifest(t, tc.manifest, served).Bytes)

			policy := testutil.Named(t, docs, "ValidatingAdmissionPolicy", tc.policy)
			assert.Equal(t, "Fail", testutil.Field(t, policy, "spec", "failurePolicy"), "a patch the policy cannot judge is refused")
			assert.Equal(t, []any{map[string]any{"apiGroups": []any{"batch"}, "apiVersions": []any{"*"}, "operations": []any{"UPDATE"},
				"resources": []any{"jobs"}}}, testutil.Field(t, policy, "spec", "matchConstraints", "resourceRules"))
			assert.Equal(t, "request.userInfo.username == 'system:serviceaccount:mitstack-node:"+tc.account+"'",
				testutil.Field(t, policy, "spec", "matchConditions", "0", "expression"), "the policy judges its own account alone")
			assert.Contains(t, testutil.Field(t, policy, "spec", "validations", "0", "expression"), "r.name == '"+tc.account+"'",
				"the account patches only a Job its own CronJob controls")
			assert.Contains(t, testutil.Field(t, policy, "spec", "validations", "1", "expression"),
				"!has(oldObject.spec.ttlSecondsAfterFinished) && object.spec.?ttlSecondsAfterFinished == optional.of(86400)")
			binding := testutil.Named(t, docs, "ValidatingAdmissionPolicyBinding", tc.policy)
			assert.Equal(t, tc.policy, testutil.Field(t, binding, "spec", "policyName"))
			assert.Equal(t, []any{"Deny"}, testutil.Field(t, binding, "spec", "validationActions"))
			assert.Equal(t, map[string]any{"kubernetes.io/metadata.name": "mitstack-node"},
				testutil.Field(t, binding, "spec", "matchResources", "namespaceSelector", "matchLabels"))
			role := testutil.Named(t, docs, "Role", tc.role)
			assert.Equal(t, "mitstack-node", testutil.Field(t, role, "metadata", "namespace"))
			assert.Equal(t, []any{map[string]any{"apiGroups": []any{"batch"}, "resources": []any{"jobs"}, "verbs": tc.verbs}}, role["rules"])
			roleBinding := testutil.Named(t, docs, "RoleBinding", tc.role)
			assert.Equal(t, tc.role, testutil.Field(t, roleBinding, "roleRef", "name"))
			assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": tc.account, "namespace": "mitstack-node"}},
				roleBinding["subjects"])
		})
	}
}

func TestWithLeaseFinishedJobs_ServesTheLeaseJobsRightOnceAndTheDefaultSetDoesNot(t *testing.T) {
	assert.NotContains(t, manifestNamesOf(components.Default().Served), "mitstack-lease-finished-jobs",
		"a plane that runs no lease job serves no right for it")

	set := components.Default().WithLeaseFinishedJobs().WithLeaseFinishedJobs()

	require.Equal(t, len(components.Default().Served)+1, len(set.Served))
	assert.Equal(t, "59-mitstack-lease-finished-jobs", testutil.Manifest(t, "mitstack-lease-finished-jobs", set.Served).TalosName())
}

func manifestNamesOf(manifests []components.Manifest) []string {
	var names []string
	for _, m := range manifests {
		names = append(names, m.Name)
	}
	return names
}
