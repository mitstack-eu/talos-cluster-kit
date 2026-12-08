// A component with no check of its own passes only when Argo CD reads at least one Application, and every one Synced and Healthy.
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
	err := judgeApplications(applicationsFrom(t, `{"items":[]}`))

	require.Error(t, err, "no Application to judge")
	assert.Contains(t, err.Error(), "no Application", "the refusal says why")
}

func TestJudgeApplications_NamesEachApplicationThatIsNotSyncedAndHealthy(t *testing.T) {
	err := judgeApplications(applicationsFrom(t, `{"items":[
		{"metadata":{"name":"harbor"},"status":{"sync":{"status":"Synced"},"health":{"status":"Healthy"}}},
		{"metadata":{"name":"cert-manager"},"status":{"sync":{"status":"OutOfSync"},"health":{"status":"Healthy"}}},
		{"metadata":{"name":"kyverno"},"status":{"sync":{"status":"Synced"},"health":{"status":"Degraded"}}}]}`))

	require.Error(t, err, "two Applications off")
	assert.Contains(t, err.Error(), "cert-manager, kyverno", "the Applications that are off")
	assert.NotContains(t, err.Error(), "harbor", "an Application that is Synced and Healthy")
}

func TestJudgeApplications_PassesWhenEveryApplicationIsSyncedAndHealthy(t *testing.T) {
	err := judgeApplications(applicationsFrom(t, `{"items":[
		{"metadata":{"name":"harbor"},"status":{"sync":{"status":"Synced"},"health":{"status":"Healthy"}}}]}`))

	assert.NoError(t, err, "every Application Synced and Healthy")
}
