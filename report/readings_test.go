// The node report leaves the state watcher what only its own run reads, and posts its report whether or not it can.
package report_test

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// keepReadings is a kubectl that answers as answers say and copies the patch of the readings into file.
func keepReadings(t *testing.T, answers map[string]string) (fakes map[string]string, file string) {
	t.Helper()
	file = filepath.Join(t.TempDir(), "patch.json")
	all := map[string]string{leavesReadings: `cp "${@: -1}" "` + file + `"`}
	maps.Copy(all, answers)
	return map[string]string{"kubectl": kubectlAnswering(all)}, file
}

func readingsLeft(t *testing.T, file string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(file)
	require.NoError(t, err)
	var patch struct {
		Data struct {
			Readings string `json:"readings"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(raw, &patch))
	var readings map[string]any
	require.NoError(t, json.Unmarshal([]byte(patch.Data.Readings), &readings))
	return readings
}

// pick is each entry of a list of the report with the named members alone.
func pick(list []any, members ...string) []any {
	picked := []any{}
	for _, entry := range list {
		kept := map[string]any{}
		for _, member := range members {
			kept[member] = entry.(map[string]any)[member]
		}
		picked = append(picked, kept)
	}
	return picked
}

func TestReport_LeavesWhatOnlyItsRunReadsForTheStateWatcher(t *testing.T) {
	fakes, file := keepReadings(t, map[string]string{cloudNativePGRead: "cat testdata/instance-status-clusters.json"})

	_, posted, out, err := runReport(t, fakes)

	require.NoError(t, err, out)
	clusters := slices.DeleteFunc(slices.Clone(posted.body["cloudNativePG"].([]any)), func(entry any) bool { return entry.(map[string]any)["kind"] != "Cluster" })
	assert.Equal(t, map[string]any{
		"madeAt": posted.body["madeAt"], "etcd": posted.body["etcd"], "ingressAnswers": posted.body["ingressAnswers"], "gateways": posted.body["gateways"],
		"nodes":         pick(posted.body["nodes"].([]any), "name", "bootID", "kubeletServing"),
		"cloudNativePG": pick(clusters, "namespace", "kind", "name", "instanceStatus"),
	}, readingsLeft(t, file), "the watcher reads the rest itself, and a cluster that runs no runners has none to leave")
}

func TestReport_ADatabaseReadThatFailedLeavesNoInstances(t *testing.T) {
	fakes, file := keepReadings(t, map[string]string{cloudNativePGRead: "exit 1"})

	_, _, out, err := runReport(t, fakes)

	require.NoError(t, err, out)
	assert.Equal(t, []any{}, readingsLeft(t, file)["cloudNativePG"])
}

func TestReport_IsPostedAndSaysWhyItCouldNotLeaveItsReadings(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(leavesReadings, `echo 'configmaps "mitstack-node-readings" is forbidden' >&2; exit 1`))

	require.NoError(t, err, "a run that told the platform everything is no failed run:\n%s", out)
	assert.Equal(t, 1, posted.posts)
	assert.Contains(t, out, `report: could not leave its readings for the state watcher: configmaps "mitstack-node-readings" is forbidden`)
}
