package controlplane_test

// A right to patch Jobs reaches a cluster only in a manifest whose own policy limiting it applies first.

import (
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// patchesJobs reports whether doc is a Role granting a patch on Jobs by name, as the kit's own accounts hold it.
func patchesJobs(t *testing.T, doc map[string]any) bool {
	t.Helper()
	if doc["kind"] != "Role" {
		return false
	}
	rules, _ := doc["rules"].([]any)
	for _, rule := range rules {
		r := rule.(map[string]any)
		if slices.Contains(r["apiGroups"].([]any), any("batch")) && slices.Contains(r["resources"].([]any), any("jobs")) &&
			slices.Contains(r["verbs"].([]any), any("patch")) {
			return true
		}
	}
	return false
}

// syncWave is the Argo CD sync wave doc applies in, 0 when it names none.
func syncWave(t *testing.T, doc map[string]any) int {
	t.Helper()
	annotations, _ := testutil.Field(t, doc, "metadata").(map[string]any)["annotations"].(map[string]any)
	wave, ok := annotations["argocd.argoproj.io/sync-wave"].(string)
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(wave)
	require.NoError(t, err)
	return n
}

func TestBuilder_CarriesNoRoleGrantingAPatchOnJobsInlineUnderEachOptionOfThePlane(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
	}{
		{"a cluster", nil},
		{"a cluster that ships its telemetry", []func(*harness){telemetry}},
		{"a cluster whose apps run on workers and that ships its telemetry", []func(*harness){appsOnWorkers, telemetry}},
		{"a cluster that hosts the platform and ships its telemetry", []func(*harness){hosting, telemetry}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, append([]func(*harness){sequential}, tc.opts...)...)
			require.NoError(t, h.converge())

			for name, docs := range inlineManifests(t, builderConfiguration(t, h)) {
				for _, doc := range docs {
					assert.False(t, patchesJobs(t, doc), "the builder carries %s's Role %v inline, where no served limit applies before it",
						name, testutil.Field(t, doc, "metadata", "name"))
				}
			}
		})
	}
}

func TestRelease_EachManifestGrantingAPatchOnJobsAppliesThePolicyLimitingItsAccountFirstInFileOrderAndSyncWave(t *testing.T) {
	for _, tc := range []struct {
		name  string
		opts  []func(*harness)
		roles []string
	}{
		{"a cluster", nil, []string{"mitstack-node-report-finished-jobs"}},
		{"a cluster that ships its telemetry", []func(*harness){telemetry},
			[]string{"mitstack-node-report-finished-jobs", "mitstack-telemetry-lease-finished-jobs"}},
		{"a cluster that hosts the platform and ships its telemetry", []func(*harness){hosting, telemetry},
			[]string{"mitstack-node-report-finished-jobs", "mitstack-telemetry-lease-finished-jobs"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, append([]func(*harness){sequential}, tc.opts...)...)
			require.NoError(t, h.converge())
			plane, err := h.plane.WithGatewayCA()
			require.NoError(t, err)

			release, err := plane.Release(h.read())

			require.NoError(t, err)
			var found []string
			for _, m := range release.Components {
				docs := testutil.Documents(t, m.Bytes)
				for i, role := range docs {
					if !patchesJobs(t, role) {
						continue
					}
					name := testutil.Field(t, role, "metadata", "name").(string)
					found = append(found, name)
					assertLimitedBefore(t, m.Name, docs, i, name)
				}
			}
			assert.ElementsMatch(t, tc.roles, found, "the Roles granting a patch on Jobs the cluster applies")
		})
	}
}

// assertLimitedBefore asserts that a Deny policy judging each account the Role at docs[i] is bound to comes before the
// Role and its binding, in file order for Talos and in an earlier sync wave for Argo CD.
func assertLimitedBefore(t *testing.T, manifest string, docs []map[string]any, i int, role string) {
	t.Helper()
	j := slices.IndexFunc(docs, func(doc map[string]any) bool {
		return doc["kind"] == "RoleBinding" && testutil.Field(t, doc, "roleRef", "name") == role
	})
	require.GreaterOrEqual(t, j, 0, "%s binds its Role %s", manifest, role)
	earlier := docs[:min(i, j)]
	for _, subject := range testutil.Field(t, docs[j], "subjects").([]any) {
		account := fmt.Sprintf("system:serviceaccount:%v:%v", testutil.Field(t, subject, "namespace"), testutil.Field(t, subject, "name"))
		p := slices.IndexFunc(earlier, func(doc map[string]any) bool {
			return doc["kind"] == "ValidatingAdmissionPolicy" &&
				testutil.Field(t, doc, "spec", "matchConditions", "0", "expression") == "request.userInfo.username == '"+account+"'"
		})
		require.GreaterOrEqual(t, p, 0, "%s puts a policy judging %s before its Role %s", manifest, account, role)
		policy := earlier[p]
		b := slices.IndexFunc(earlier, func(doc map[string]any) bool {
			return doc["kind"] == "ValidatingAdmissionPolicyBinding" &&
				testutil.Field(t, doc, "spec", "policyName") == testutil.Field(t, policy, "metadata", "name")
		})
		require.GreaterOrEqual(t, b, 0, "%s binds the policy judging %s before its Role %s", manifest, account, role)
		assert.Equal(t, "Fail", testutil.Field(t, policy, "spec", "failurePolicy"), "a patch the policy cannot judge is refused")
		assert.Equal(t, []any{"Deny"}, testutil.Field(t, earlier[b], "spec", "validationActions"))
		for _, limit := range []map[string]any{policy, earlier[b]} {
			for _, right := range []map[string]any{docs[i], docs[j]} {
				assert.Less(t, syncWave(t, limit), syncWave(t, right), "%s syncs its %v %v before its %v %v", manifest,
					limit["kind"], testutil.Field(t, limit, "metadata", "name"), right["kind"], testutil.Field(t, right, "metadata", "name"))
			}
		}
	}
}
