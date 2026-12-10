// A component with no check of its own passes only when Argo CD reads at least one Application, every one Synced and Healthy, and the run says so.
package main

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func applicationsFrom(t *testing.T, raw string) applicationList {
	t.Helper()
	var list applicationList
	require.NoError(t, json.Unmarshal([]byte(raw), &list), "decoding an Application list")
	return list
}

func TestJudgeApplications_RefusesAnEmptyList(t *testing.T) {
	_, err := judgeApplications(applicationsFrom(t, `{"items":[]}`))

	require.Error(t, err, "no Application to judge")
	assert.Contains(t, err.Error(), "no Application", "the refusal says why")
}

func TestJudgeApplications_SaysTheComponentsShipNoCheckThenReadsEachApplication(t *testing.T) {
	lines, err := judgeApplications(applicationsFrom(t, `{"items":[
		{"metadata":{"name":"cert-manager"},"status":{"sync":{"status":"Synced"},"health":{"status":"Healthy"}}},
		{"metadata":{"name":"kyverno"},"status":{"sync":{"status":"OutOfSync"},"health":{"status":"Degraded"}}}]}`))

	require.Error(t, err, "one Application off")
	require.Len(t, lines, 3, "the note, then one line per Application")
	assert.Contains(t, lines[0], "ship no check of their own", "the run says why Argo CD judges the components")
	assert.Contains(t, lines[1], "cert-manager Synced and Healthy", "the first Application's reading")
	assert.Contains(t, lines[2], "kyverno OutOfSync and Degraded", "the second Application's reading")
}

func TestJudgeApplications_NamesEachApplicationThatIsNotSyncedAndHealthy(t *testing.T) {
	_, err := judgeApplications(applicationsFrom(t, `{"items":[
		{"metadata":{"name":"harbor"},"status":{"sync":{"status":"Synced"},"health":{"status":"Healthy"}}},
		{"metadata":{"name":"cert-manager"},"status":{"sync":{"status":"OutOfSync"},"health":{"status":"Healthy"}}},
		{"metadata":{"name":"kyverno"},"status":{"sync":{"status":"Synced"},"health":{"status":"Degraded"}}}]}`))

	require.Error(t, err, "two Applications off")
	assert.Contains(t, err.Error(), "cert-manager, kyverno", "the Applications that are off")
	assert.NotContains(t, err.Error(), "harbor", "an Application that is Synced and Healthy")
}

func TestJudgeApplications_PassesWhenEveryApplicationIsSyncedAndHealthy(t *testing.T) {
	_, err := judgeApplications(applicationsFrom(t, `{"items":[
		{"metadata":{"name":"harbor"},"status":{"sync":{"status":"Synced"},"health":{"status":"Healthy"}}}]}`))

	assert.NoError(t, err, "every Application Synced and Healthy")
}
