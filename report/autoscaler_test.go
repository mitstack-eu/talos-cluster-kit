package report_test

// A cluster that runs the cluster autoscaler reports the autoscaler's status, from which the operator reads each node
// group whose order Hetzner refused, with Hetzner's error code.

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const autoscalerStatusRead = "get configmap cluster-autoscaler-status --namespace kube-system --output jsonpath={.data.status}"

// refusedStatus is the autoscaler's status while Hetzner refuses its orders for the burst group, in the shape release
// 1.37 writes it.
const refusedStatus = `time: 2026-12-05 09:12:41.551 +0000 UTC
autoscalerStatus: Running
clusterWide:
  health:
    status: Healthy
  scaleUp:
    status: InProgress
nodeGroups:
- name: shop-sub-0123-steady-fsn1
  health:
    status: Healthy
    cloudProviderTarget: 2
    minSize: 2
    maxSize: 2
  scaleUp:
    status: NoActivity
- name: shop-sub-0123-burst-cpx32-fsn1
  health:
    status: Healthy
    cloudProviderTarget: 0
    minSize: 0
    maxSize: 4
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: cloudProviderError
      errorMessage: 'failed to create all servers: could not create server type cpx32 in region fsn1: server limit exceeded (resource_limit_exceeded, 5f2a9b0e77c14d3a)'
`

func TestManifests_AsksTheReportForTheAutoscalersStatusOnlyWhenTheClusterRunsItAndLetsItReadThatOneConfigMap(t *testing.T) {
	for _, runs := range []bool{true, false} {
		in := inputs(reportURL)
		in.AutoscalerStatus = runs
		rendered, err := report.Manifests(in)
		require.NoError(t, err)
		_, _, container := cronJob(t, rendered, "mitstack-node-report")

		env := testutil.ContainerEnv(t, container)

		var grants []any
		for _, role := range testutil.Kind(testutil.Documents(t, rendered), "Role") {
			rules := testutil.Field(t, role, "rules")
			if strings.Contains(fmt.Sprint(rules), "cluster-autoscaler-status") {
				assert.Equal(t, "kube-system", testutil.Field(t, role, "metadata", "namespace"))
				grants = append(grants, rules)
			}
		}
		if runs {
			assert.Equal(t, "true", env["READ_AUTOSCALER_STATUS"])
			assert.Equal(t, []any{[]any{map[string]any{"apiGroups": []any{""}, "resources": []any{"configmaps"},
				"resourceNames": []any{"cluster-autoscaler-status"}, "verbs": []any{"get"}}}}, grants,
				"one Role lets the report get the autoscaler's status, and grants nothing else")
		} else {
			assert.NotContains(t, env, "READ_AUTOSCALER_STATUS")
			assert.Empty(t, grants, "a cluster without the autoscaler grants the report no read of its status")
		}
	}
}

func TestReport_CarriesTheAutoscalersStatusWhenAsked(t *testing.T) {
	answer := "cat <<'EOF'\n" + refusedStatus + "EOF"

	tools, posted, out, err := runReport(t, kubectlWith(autoscalerStatusRead, answer), "READ_AUTOSCALER_STATUS=true")

	require.NoError(t, err, out)
	assert.Contains(t, tools.Calls(t), "kubectl "+autoscalerStatusRead)
	assert.Equal(t, strings.TrimSuffix(refusedStatus, "\n"), posted.body["autoscalerStatus"], "the status as the autoscaler writes it")
}

func TestReport_CarriesNoAutoscalerStatusWhenNotAskedOrWhenItCannotBeRead(t *testing.T) {
	for name, tc := range map[string]struct {
		answer string
		env    []string
	}{
		"a cluster that runs no autoscaler":   {"exit 1", nil},
		"an autoscaler that has written none": {"echo 'Error from server (NotFound): configmaps \"cluster-autoscaler-status\" not found' >&2; exit 1", []string{"READ_AUTOSCALER_STATUS=true"}},
	} {
		t.Run(name, func(t *testing.T) {
			tools, posted, out, err := runReport(t, kubectlWith(autoscalerStatusRead, tc.answer), tc.env...)

			require.NoError(t, err, out)
			assert.Nil(t, posted.body["autoscalerStatus"])
			if tc.env == nil {
				assert.NotContains(t, tools.Calls(t), "kubectl "+autoscalerStatusRead, "no read the cluster was not asked for")
			}
		})
	}
}

func TestRead_ScaleUpRefusalsNameEachNodeGroupHetznerRefusedWithItsCode(t *testing.T) {
	read := readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab", "autoscalerStatus": refusedStatus})

	refusals, err := read.ScaleUpRefusals()

	require.NoError(t, err)
	assert.Equal(t, []report.ScaleUpRefusal{{
		Group: "shop-sub-0123-burst-cpx32-fsn1", Code: "resource_limit_exceeded",
		Message: "failed to create all servers: could not create server type cpx32 in region fsn1: server limit exceeded (resource_limit_exceeded, 5f2a9b0e77c14d3a)",
	}}, refusals, "only the group that backs off, with the code Hetzner answered")
}

func TestRead_ScaleUpRefusalsAreNoneWithoutAStatusAndAnErrorForOneThatCannotBeRead(t *testing.T) {
	none, err := readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab"}).ScaleUpRefusals()
	require.NoError(t, err)
	assert.Empty(t, none, "a report that carries no status")

	_, err = readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab", "autoscalerStatus": "nodeGroups: [unclosed"}).ScaleUpRefusals()
	assert.ErrorContains(t, err, "the autoscaler's status")
}

func TestRead_AScaleUpRefusalWithNoHetznerCodeKeepsTheAutoscalersOwn(t *testing.T) {
	status := strings.Replace(refusedStatus, "server limit exceeded (resource_limit_exceeded, 5f2a9b0e77c14d3a)", "context deadline exceeded", 1)

	refusals, err := readOf(t, map[string]any{"subscriptionId": "sub_0123456789ab", "autoscalerStatus": status}).ScaleUpRefusals()

	require.NoError(t, err)
	require.Len(t, refusals, 1)
	assert.Equal(t, "cloudProviderError", refusals[0].Code, "the autoscaler's code stands where Hetzner named none")
}
