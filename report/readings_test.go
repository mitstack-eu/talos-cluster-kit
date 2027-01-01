// The node report leaves the state watcher what only its own run reads, and posts its report whether or not it can.
package report_test

import (
	"encoding/json"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// readingsLeft is what a run whose database read answers as databases says leaves the state watcher, and the report it posts.
func readingsLeft(t *testing.T, databases string) (readings, posted map[string]any) {
	t.Helper()
	patch := filepath.Join(t.TempDir(), "patch.json")
	_, report, out, err := runReport(t, map[string]string{"kubectl": kubectlAnswering(map[string]string{
		cloudNativePGRead: databases, leavesReadings: `cp "${@: -1}" "` + patch + `"`})})
	require.NoError(t, err, out)
	require.NoError(t, json.Unmarshal([]byte(testutil.Field(t, readJSON(t, patch), "data", "readings").(string)), &readings))
	return readings, report.body
}

func TestReport_LeavesWhatOnlyItsRunReadsForTheStateWatcher(t *testing.T) {
	readings, want := readingsLeft(t, "cat testdata/instance-status-clusters.json")

	keep := func(from map[string]any, members ...string) {
		maps.DeleteFunc(from, func(member string, _ any) bool { return !slices.Contains(members, member) })
	}
	keep(want, "madeAt", "etcd", "ingressAnswers", "gateways", "nodes", "cloudNativePG")
	want["cloudNativePG"] = slices.DeleteFunc(want["cloudNativePG"].([]any), func(entry any) bool { return entry.(map[string]any)["kind"] != "Cluster" })
	for _, entry := range slices.Concat(want["nodes"].([]any), want["cloudNativePG"].([]any)) {
		keep(entry.(map[string]any), "namespace", "kind", "name", "instanceStatus", "bootID", "kubeletServing")
	}
	assert.Equal(t, want, readings, "the watcher reads the rest itself, and a cluster that runs no runners has none to leave")
}

func TestReport_ADatabaseReadThatFailedLeavesNoInstances(t *testing.T) {
	readings, _ := readingsLeft(t, "exit 1")

	assert.Equal(t, []any{}, readings["cloudNativePG"])
}

func TestReport_IsPostedAndSaysWhyItCouldNotLeaveItsReadings(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(leavesReadings, `echo 'configmaps "mitstack-node-readings" is forbidden' >&2; exit 1`))

	require.NoError(t, err, "a run that told the platform everything is no failed run:\n%s", out)
	assert.Equal(t, 1, posted.posts)
	assert.Contains(t, out, `report: could not leave its readings for the state watcher: configmaps "mitstack-node-readings" is forbidden`)
}
