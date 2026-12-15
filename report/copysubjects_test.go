package report_test

// A cluster that runs the egress guard signs each block's copy subject into its report, and runs the guard's policy
// writer as the report's own account, which needs no right it lacks.

import (
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const leftOutLine = `copy subjects: left out "system:serviceaccount:shop:copy": its namespace "shop" is not guard-only`

func egressReport(answer string) map[string]string {
	return map[string]string{"egress-report": answer}
}

func TestReport_CarriesEachBlocksCopySubjectWhenAskedAndPassesOnTheAccountsLeftOut(t *testing.T) {
	answer := `echo '{"example-block":"system:serviceaccount:copies-example-block:copy"}'; echo '` + leftOutLine + `' >&2`

	tools, posted, out, err := runReport(t, egressReport(answer), "READ_COPY_SUBJECTS=true")

	require.NoError(t, err, out)
	assert.Contains(t, tools.Calls(t), "egress-report copy-subjects")
	assert.Equal(t, map[string]any{"example-block": "system:serviceaccount:copies-example-block:copy"}, posted.body["copySubjects"])
	assert.Contains(t, out, leftOutLine)
}

func TestReport_CarriesNoCopySubjectsWhenNotAskedOrWhenTheyCannotBeRead(t *testing.T) {
	for name, tc := range map[string]struct {
		answer string
		env    []string
	}{
		"a cluster that runs no guard":     {`echo '{"example-block":"system:serviceaccount:copies:copy"}'`, nil},
		"a read that fails":                {`echo '{"example-block":"system:serviceaccount:copies:copy"}'; exit 1`, []string{"READ_COPY_SUBJECTS=true"}},
		"an answer that is no JSON object": {`echo '["system:serviceaccount:copies:copy"]'`, []string{"READ_COPY_SUBJECTS=true"}},
		"an answer with a value no string": {`echo '{"example-block":7}'`, []string{"READ_COPY_SUBJECTS=true"}},
		"an answer that is no JSON":        {`echo 'Error from server (Forbidden)'`, []string{"READ_COPY_SUBJECTS=true"}},
	} {
		t.Run(name, func(t *testing.T) {
			tools, posted, out, err := runReport(t, egressReport(tc.answer), tc.env...)

			require.NoError(t, err, out)
			assert.NotContains(t, posted.body, "copySubjects")
			if tc.env == nil {
				assert.NotContains(t, tools.Calls(t), "egress-report copy-subjects", "no read the cluster was not asked for")
			}
		})
	}
}

func egressInputs() report.Inputs {
	in := inputs(reportURL)
	in.EgressGuard = &report.EgressGuardInputs{Origin: "https://api.mitstack.dev", Fixed: []netip.Prefix{
		netip.MustParsePrefix("10.244.0.0/16"), netip.MustParsePrefix("10.0.0.3/32")}}
	return in
}

func TestManifests_RunsTheGuardsPolicyWriterAndAsksForCopySubjectsOnlyWithTheGuard(t *testing.T) {
	for name, in := range map[string]report.Inputs{"a cluster that runs the guard": egressInputs(), "a cluster that runs none": inputs(reportURL)} {
		t.Run(name, func(t *testing.T) {
			rendered, err := report.Manifests(in)
			require.NoError(t, err)
			_, _, container := cronJob(t, rendered, "mitstack-node-report")
			var writers []map[string]any
			for _, d := range testutil.Kind(testutil.Documents(t, rendered), "Deployment") {
				if testutil.Field(t, d, "metadata", "name") == components.EgressPolicyWriter {
					writers = append(writers, d)
				}
			}

			if in.EgressGuard == nil {
				assert.NotContains(t, testutil.ContainerEnv(t, container), "READ_COPY_SUBJECTS")
				assert.Empty(t, writers)
				return
			}
			assert.Equal(t, "true", testutil.ContainerEnv(t, container)["READ_COPY_SUBJECTS"])
			require.Len(t, writers, 1)
			pod := testutil.Field(t, writers[0], "spec", "template", "spec")
			writer := testutil.Field(t, pod, "containers", "0")
			assert.Equal(t, "mitstack-node-report", testutil.Field(t, pod, "serviceAccountName"), "the account the guard's Role binds")
			assert.Equal(t, []any{"egress-report", "follow"}, testutil.Field(t, writer, "command"))
			env := testutil.ContainerEnv(t, writer)
			assert.Equal(t, "https://api.mitstack.dev", env["MITSTACK_PLATFORM_ORIGIN"])
			assert.Equal(t, "sub_0123456789ab", env["SUBSCRIPTION_ID"])
			assert.Equal(t, "10.244.0.0/16,10.0.0.3/32", env["EGRESS_DENY_FIXED"])
			assert.Equal(t, true, testutil.Field(t, pod, "securityContext", "runAsNonRoot"))
			assert.Equal(t, "RuntimeDefault", testutil.Field(t, pod, "securityContext", "seccompProfile", "type"))
			assert.Equal(t, false, testutil.Field(t, writer, "securityContext", "allowPrivilegeEscalation"))
			assert.Equal(t, true, testutil.Field(t, writer, "securityContext", "readOnlyRootFilesystem"))
			assert.Equal(t, []any{"ALL"}, testutil.Field(t, writer, "securityContext", "capabilities", "drop"))
		})
	}
}

// The copy subjects come from lists the report already takes, so the guard adds no right to the report's account.
func TestManifests_GivesTheReportTheSameClusterRoleWithTheGuardAsWithout(t *testing.T) {
	clusterRole := func(in report.Inputs) any {
		rendered, err := report.Manifests(in)
		require.NoError(t, err)
		return testutil.Named(t, testutil.Documents(t, rendered), "ClusterRole", "mitstack-node-report")
	}

	assert.Equal(t, clusterRole(inputs(reportURL)), clusterRole(egressInputs()))
}

func TestManifests_RefusesAGuardWithNoHTTPSOriginOrNoFixedRange(t *testing.T) {
	for name, change := range map[string]func(*report.EgressGuardInputs){
		"an http origin":    func(g *report.EgressGuardInputs) { g.Origin = "http://api.mitstack.dev" },
		"an origin path":    func(g *report.EgressGuardInputs) { g.Origin = "https://api.mitstack.dev/v1" },
		"no fixed range":    func(g *report.EgressGuardInputs) { g.Fixed = nil },
		"an origin no host": func(g *report.EgressGuardInputs) { g.Origin = "https://" },
	} {
		t.Run(name, func(t *testing.T) {
			in := egressInputs()
			change(in.EgressGuard)

			_, err := report.Manifests(in)

			assert.ErrorContains(t, err, "egress guard")
		})
	}
}
