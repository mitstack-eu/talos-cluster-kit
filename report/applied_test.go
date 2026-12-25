package report_test

// Argo CD's health of the objects an Application applied and the pods of a Deployment, and false when the report cannot judge them.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const cachesBody = `{"argocd": {"applications": [
  {"name": "component-mitstack-runner-caches", "health": "Progressing", "resources": [
    {"group": "apps", "kind": "Deployment", "namespace": "mitstack-runners", "name": "go-cache", "sync": "Synced", "health": "Healthy"},
    {"group": "apps", "kind": "Deployment", "namespace": "mitstack-runners", "name": "image-cache", "sync": "Synced", "health": "Progressing",
     "message": "Waiting for rollout to finish: 0 of 1 updated replicas are available..."},
    {"group": "", "kind": "Service", "namespace": "mitstack-runners", "name": "go-cache", "sync": "Synced", "health": "Healthy"},
    {"group": "", "kind": "ConfigMap", "namespace": "mitstack-runners", "name": "image-cache", "sync": "Synced", "health": null}]},
  {"name": "component-other", "resources": [
    {"group": "apps", "kind": "Deployment", "namespace": "other", "name": "npm-cache", "sync": "Synced", "health": "Degraded"}]}]}}`

func TestRead_AppliedResourcesReadsArgoCDsHealthOfEachObjectOfTheKindTheApplicationApplied(t *testing.T) {
	read := report.Read{Body: []byte(cachesBody), At: time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)}

	deployments, readable, err := read.AppliedResources("component-mitstack-runner-caches", "Deployment")

	require.NoError(t, err)
	assert.True(t, readable, "a report whose Application carries each object's health")
	assert.Equal(t, map[string]report.Applied{
		"go-cache":    {Health: "Healthy"},
		"image-cache": {Health: "Progressing", Message: "Waiting for rollout to finish: 0 of 1 updated replicas are available..."},
	}, deployments, "the Deployments of the caches' Application alone")
}

func TestRead_AppliedResourcesCannotJudgeAnApplicationTheReportLacksOrWhoseHealthArgoCDKeepsOffIt(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"no such Application", `{"argocd": {"applications": [{"name": "component-other", "resources": []}]}}`},
		{"an Application with no resources read", `{"argocd": {"applications": [{"name": "component-mitstack-runner-caches"}]}}`},
		{"health kept off the Application", `{"argocd": {"applications": [{"name": "component-mitstack-runner-caches", "resources": [
			{"group": "apps", "kind": "Deployment", "namespace": "mitstack-runners", "name": "go-cache", "sync": "Synced"}]}]}}`},
		{"a report from before Argo CD was read", `{"pods": []}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, readable, err := report.Read{Body: []byte(tc.body)}.AppliedResources("component-mitstack-runner-caches", "Deployment")

			require.NoError(t, err)
			assert.False(t, readable, "whether the report judges the Application's Deployments")
		})
	}
}

func TestRead_AppliedResourcesFailsNamingTheApplicationWhoseObjectsNameHealthOrMessageIsNotText(t *testing.T) {
	for _, tc := range []struct{ name, resource string }{
		{"a health that is an object", `{"kind": "Job", "name": "rollout", "health": {"status": "Degraded"}}`},
		{"a name that is a number", `{"kind": "Job", "name": 7, "health": "Degraded"}`},
		{"a message that is a list", `{"kind": "Job", "name": "rollout", "health": "Degraded", "message": ["Job failed"]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"argocd": {"applications": [{"name": "cluster", "resources": [` + tc.resource + `]}]}}`

			applied, _, err := report.Read{Body: []byte(body)}.AppliedResources("cluster", "Job")

			require.Error(t, err, "a reading that would let a failed Job read as one with no health")
			assert.Nil(t, applied)
			assert.Contains(t, err.Error(), "cluster")
		})
	}
}

func TestRead_AppliedResourcesFailsOnAReportItCannotRead(t *testing.T) {
	_, _, err := report.Read{Body: []byte(`{"argocd": {"applications": {}}}`)}.AppliedResources("component-mitstack-runner-caches", "Deployment")

	require.Error(t, err)
}

func TestRead_UnhealthyResourcesNamesEachObjectOfTheApplicationThatHasAHealthOtherThanHealthy(t *testing.T) {
	unhealthy, readable, err := report.Read{Body: []byte(cachesBody)}.UnhealthyResources("component-mitstack-runner-caches")

	require.NoError(t, err)
	assert.True(t, readable, "a report whose Application carries each object's health")
	assert.Equal(t, []report.Resource{{Kind: "Deployment", Namespace: "mitstack-runners", Name: "image-cache",
		Applied: report.Applied{Health: "Progressing", Message: "Waiting for rollout to finish: 0 of 1 updated replicas are available..."}}}, unhealthy)
}

func TestRead_DeploymentPodsReadsEachUnfinishedPodOfTheDeploymentAloneAndCannotJudgeOneTheReportGivesNoReadiness(t *testing.T) {
	const pods = `{"nodes": [{"name": "a", "zone": "fsn1"}], "pods": [
		{"namespace": "cert-manager", "name": "cert-manager-7d9f8c6b5-x2x7q", "ownerKind": "ReplicaSet", "node": "a", "phase": "Running", "ready": true, "containers": [{"name": "main"}]},
		{"namespace": "cert-manager", "name": "cert-manager-7d9f8c6b5-k4m2p", "ownerKind": "ReplicaSet", "node": null, "phase": "Pending", "ready": false, "unschedulable": true, "containers": []},
		{"namespace": "cert-manager", "name": "cert-manager-7d9f8c6b5-r8w3z", "ownerKind": "ReplicaSet", "node": "a", "phase": "Pending", "ready": false, "containers": [{"name": "main"}]},
		{"namespace": "cert-manager", "name": "cert-manager-7d9f8c6b5-t6v9c", "ownerKind": "ReplicaSet", "node": "a", "phase": "Failed", "ready": false, "containers": []},
		{"namespace": "cert-manager", "name": "cert-manager-webhook-5c8f9d7b6-q5d7h", "ownerKind": "ReplicaSet", "node": "a", "phase": "Running"},
		{"namespace": "other", "name": "cert-manager-7d9f8c6b5-h3j6k", "ownerKind": "ReplicaSet", "node": "a", "phase": "Running"}]}`
	read := report.Read{Body: []byte(pods)}

	controller, readable, err := read.DeploymentPods("cert-manager", "cert-manager")
	_, webhookReadable, webhookErr := read.DeploymentPods("cert-manager", "cert-manager-webhook")

	require.NoError(t, err)
	require.NoError(t, webhookErr)
	assert.True(t, readable, "whether the report gives each pod's readiness")
	assert.Equal(t, []report.WorkloadPod{{Zone: "fsn1", Ready: true}, {WaitsForNode: true}, {Zone: "fsn1"}}, controller)
	assert.False(t, webhookReadable, "whether a report from before it carried a pod's readiness can judge the Deployment")
}

func TestRead_StatefulSetPodsReadsEachPodOfTheStatefulSetAlone(t *testing.T) {
	read := report.Read{Body: []byte(`{"nodes": [{"name": "a", "zone": "fsn1", "ready": true}, {"name": "lost", "zone": "hel1", "ready": false}], "pods": [
		{"namespace": "argocd", "name": "cache-server-0", "ownerKind": "StatefulSet", "node": "a", "phase": "Running", "ready": true, "containers": [{"name": "main"}]},
		{"namespace": "argocd", "name": "cache-server-1", "ownerKind": "StatefulSet", "node": null, "phase": "Pending", "ready": false, "unschedulable": true, "containers": []},
		{"namespace": "argocd", "name": "cache-server-10", "ownerKind": "StatefulSet", "node": "lost", "phase": "Running", "ready": false, "terminating": true, "containers": [{"name": "main"}]},
		{"namespace": "argocd", "name": "cache-server-extra-0", "ownerKind": "StatefulSet", "node": "a", "phase": "Running", "ready": true, "containers": [{"name": "main"}]},
		{"namespace": "argocd", "name": "cache-server-2", "ownerKind": "ReplicaSet", "node": "a", "phase": "Running", "ready": true, "containers": [{"name": "main"}]},
		{"namespace": "other", "name": "cache-server-0", "ownerKind": "StatefulSet", "node": "a", "phase": "Running", "ready": true, "containers": [{"name": "main"}]}]}`)}

	pods, readable, err := read.StatefulSetPods("argocd", "cache-server")

	require.NoError(t, err)
	assert.True(t, readable, "whether the report gives each pod's readiness")
	assert.Equal(t, []report.WorkloadPod{{Zone: "fsn1", Ready: true}, {WaitsForNode: true}}, pods)
}

func TestReport_ADeploymentsPodThatLeavesALostNodeIsGoneAndOneThatLeavesAReadyNodeIsStillOneOfItsPods(t *testing.T) {
	_, posted, out, err := runReport(t, kubectlWith(podsRead, `jq '.items[0] as $pod | def leaves($name; $node): $pod
		| .metadata += {name: $name, deletionTimestamp: "2026-10-23T09:10:00Z"} | .spec.nodeName = $node | .status.conditions[0].status = "False";
		.items += [leaves("argocd-server-5d9c7b8f4-lost1"; "poc-talos4-cp3"), leaves("argocd-server-5d9c7b8f4-ready"; "poc-talos4-cp2")]' testdata/pods.json`))
	require.NoError(t, err, out)

	pods, readable, err := report.Read{Body: posted.raw}.DeploymentPods("argocd", "argocd-server")

	require.NoError(t, err)
	assert.True(t, readable, "whether the report gives each pod's readiness")
	assert.Equal(t, []report.WorkloadPod{{Zone: "fsn1", Ready: true}, {Zone: "nbg1"}}, pods)
}
