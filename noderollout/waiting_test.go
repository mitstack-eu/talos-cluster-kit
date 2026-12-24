package noderollout_test

// The gate after a zone passes a component one of whose three instances waits for a location that has no worker.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// nbg1Lost is a node report of a cluster whose only worker in nbg1 is gone, so one instance of kyverno's Deployment
// background waits.
const nbg1Lost = `{"etcd": {"members": [{"hostname": "cp", "healthy": true}]}, "openbao": {"members": [{"name": "openbao-0", "initialized": true, "sealed": false}]},
"nodes": [
  {"name": "cp", "zone": "nbg1", "ready": true, "taints": [{"key": "node-role.kubernetes.io/control-plane"}]},
  {"name": "w-fsn1", "zone": "fsn1", "ready": true}, {"name": "w-hel1", "zone": "hel1", "ready": true}],
"pods": [
  {"namespace": "kyverno", "name": "background-7d9f8c6b5-aaaaa", "ownerKind": "ReplicaSet", "node": "w-fsn1", "phase": "Running", "ready": true, "containers": [{"name": "main"}]},
  {"namespace": "kyverno", "name": "background-7d9f8c6b5-bbbbb", "ownerKind": "ReplicaSet", "node": "w-hel1", "phase": "Running", "ready": true, "containers": [{"name": "main"}]},
  {"namespace": "kyverno", "name": "background-7d9f8c6b5-ccccc", "ownerKind": "ReplicaSet", "node": null, "phase": "Pending", "unschedulable": true, "ready": false, "containers": []}],
"argocd": {"applications": [{"name": "component-argocd", "health": "Healthy", "sync": "Synced"},
  {"name": "component-kyverno", "health": "Progressing", "sync": "Synced", "resources": [
    {"kind": "ConfigMap", "namespace": "kyverno", "name": "kyverno", "health": null},
    {"kind": "Service", "namespace": "kyverno", "name": "background", "health": "Healthy"},
    {"kind": "Deployment", "namespace": "kyverno", "name": "background", "health": "Progressing", "message": "Waiting for rollout to finish: 2 of 3 updated replicas are available..."}]}]}}`

const (
	waiting  = `"node": null, "phase": "Pending", "unschedulable": true, "ready": false, "containers": []`
	inHel1   = `"node": "w-hel1", "phase": "Running", "ready": true, "containers": [{"name": "main"}]`
	rolling  = `"health": "Progressing", "message": "Waiting for rollout to finish: 2 of 3 updated replicas are available..."`
	appState = `"health": "Progressing", "sync": "Synced"`
)

// kyverno is a release whose component kyverno runs one instance of its Deployment background in each of zones.
func kyverno(votes bool, zones ...string) []components.Manifest {
	return []components.Manifest{{Name: "argocd"}, {Name: "kyverno", Votes: votes,
		Spread: []components.ZoneSpread{{Namespace: "kyverno", Deployment: "background", Zones: zones}}}}
}

// edited is nbg1Lost with each odd part of edits replaced by the one after it.
func edited(t *testing.T, edits ...string) report.Read {
	t.Helper()
	body := nbg1Lost
	for i := 0; i < len(edits); i += 2 {
		require.Contains(t, body, edits[i], "the part of the report the case replaces")
		body = strings.Replace(body, edits[i], edits[i+1], 1)
	}
	return report.Read{Body: []byte(body)}
}

// began is what read serving as a zone of release started, with healthy the Applications that read Healthy.
func began(release []components.Manifest, healthy ...string) noderollout.Baseline {
	return noderollout.Baseline{Healthy: healthy, Unsealed: []string{"openbao-0"}, Etcd: []string{"cp"}, Components: release}
}

// gated is the check the gate names on nbg1Lost edited, and the sentence that names the instances that wait.
func gated(t *testing.T, release []components.Manifest, edits ...string) (failed, sentence string) {
	t.Helper()
	read := edited(t, edits...)
	failed, err := began(release, "component-argocd", "component-kyverno").Gate(read)
	require.NoError(t, err)
	sentence, err = noderollout.NamesWaiting(release, read)
	require.NoError(t, err)
	return failed, sentence
}

const (
	// afterPods is where nbg1Lost's list of pods ends.
	afterPods = `}],
"argocd"`
	hel1Node       = `{"name": "w-hel1"`
	notReadyInNbg1 = `{"name": "w-nbg1", "zone": "nbg1", "ready": false}, `
	onLostWorker   = `}, {"namespace": "kyverno", "name": "background-7d9f8c6b5-ddddd", "ownerKind": "ReplicaSet",
			"node": "w-nbg1", "phase": "Running", "ready": false, "containers": [{"name": "main"}]`
)

func TestGate_PassesAComponentOneOfWhoseThreeInstancesWaitsForALocationWithNoWorkerAndNamesBoth(t *testing.T) {
	for name, edits := range map[string][]string{
		"while Argo CD reads it Progressing": nil,
		"once the wait outlasted the Deployment's progress deadline": {appState, `"health": "Degraded", "sync": "Synced"`,
			rolling, `"health": "Degraded", "message": "Deployment \"background\" exceeded its progress deadline"`},
		"beside an evicted pod Kubernetes still lists": {afterPods, `}, {"namespace": "kyverno", "name": "background-7d9f8c6b5-ddddd", "ownerKind": "ReplicaSet",
			"node": "w-fsn1", "phase": "Failed", "ready": false, "containers": []` + afterPods},
		"beside the instance of the lost worker, which Kubernetes lists until the Node object goes": {hel1Node, notReadyInNbg1 + hel1Node,
			afterPods, onLostWorker + `, "terminating": true` + afterPods},
	} {
		t.Run(name, func(t *testing.T) {
			failed, sentence := gated(t, kyverno(false, "fsn1", "hel1", "nbg1"), edits...)

			assert.Empty(t, failed, "the check the gate fails")
			assert.Equal(t, "location nbg1 has no Ready worker, so one of the three instances of kyverno waits for it; the instances in the other locations serve", sentence)
		})
	}
}

func TestGate_HoldsAComponentThatReadsNotHealthyForAnyOtherReason(t *testing.T) {
	for name, edits := range map[string][]string{
		"another location's instance is not Ready":              {inHel1, strings.Replace(inHel1, "true", "false", 1)},
		"another location's instance is gone":                   {`background-7d9f8c6b5-bbbbb`, `other-7d9f8c6b5-bbbbb`},
		"the location has a Ready worker":                       {`{"name": "w-hel1"`, `{"name": "w-nbg1", "zone": "nbg1", "ready": true}, {"name": "w-hel1"`},
		"a Ready worker names no location":                      {`{"name": "w-hel1"`, `{"name": "w-new", "ready": true}, {"name": "w-hel1"`},
		"the instance was placed and crashes":                   {waiting, `"node": "w-nbg1", "phase": "Running", "ready": false, "containers": [{"name": "main", "state": "waiting", "reason": "CrashLoopBackOff"}]`},
		"the instance was placed and cannot pull its image":     {waiting, `"node": "w-nbg1", "phase": "Pending", "ready": false, "containers": [{"name": "main", "state": "waiting", "reason": "ImagePullBackOff"}]`},
		"the instance was placed and fails its readiness check": {waiting, `"node": "w-nbg1", "phase": "Running", "ready": false, "containers": [{"name": "main", "state": "running"}]`},
		"a second instance crashes beside the one that waits": {afterPods, `}, {"namespace": "kyverno", "name": "background-7d9f8c6b5-ddddd", "ownerKind": "ReplicaSet",
			"node": "w-fsn1", "phase": "Running", "ready": false, "containers": [{"name": "main"}]` + afterPods},
		"a report from before it told which instances leave lists the lost worker's": {hel1Node, notReadyInNbg1 + hel1Node, afterPods, onLostWorker + afterPods},
		"an instance leaves a worker that is Ready": {afterPods, `}, {"namespace": "kyverno", "name": "background-7d9f8c6b5-ddddd", "ownerKind": "ReplicaSet",
			"node": "w-fsn1", "phase": "Running", "ready": false, "terminating": true, "containers": [{"name": "main"}]` + afterPods},
		"a second instance waits":                       {inHel1, waiting},
		"no instance waits and two share a location":    {waiting, strings.Replace(inHel1, "w-hel1", "w-fsn1", 1)},
		"nothing explains why it is Degraded":           {appState, `"health": "Degraded", "sync": "Synced"`},
		"the report gives no readiness":                 {`"ready": false, "containers": []`, `"containers": []`},
		"another object is unhealthy":                   {`"name": "background", "health": "Healthy"`, `"name": "background", "health": "Degraded"`},
		"a Deployment that takes no location each does": {rolling + "}", rolling + `}, {"kind": "Deployment", "namespace": "kyverno", "name": "admission", "health": "Progressing"}`},
		"the report leaves an object's health out":      {`"name": "kyverno", "health": null`, `"name": "kyverno"`},
		"the report leaves the objects out":             {`"resources": [`, `"resourcesDigest": [`},
		"it is Degraded for another reason":             {appState, `"health": "Degraded", "sync": "Synced"`, rolling, `"health": "Degraded", "message": "Deployment \"background\" has a replica failure"`},
		"it is OutOfSync":                               {appState, `"health": "Progressing", "sync": "OutOfSync"`},
	} {
		t.Run(name, func(t *testing.T) {
			failed, sentence := gated(t, kyverno(false, "fsn1", "hel1", "nbg1"), edits...)

			assert.Contains(t, failed, "component-kyverno", "the check the gate fails")
			assert.Empty(t, sentence, "a sentence that would blame the location")
		})
	}
}

func TestGate_HoldsAComponentOfTwoInstancesSinceTheNextNodeMayRunTheOneThatServes(t *testing.T) {
	failed, sentence := gated(t, kyverno(false, "fsn1", "nbg1"), `background-7d9f8c6b5-bbbbb`, `other-7d9f8c6b5-bbbbb`)

	assert.Contains(t, failed, "component-kyverno", "the check the gate fails")
	assert.Empty(t, sentence)
}

func TestGate_HoldsAComponentWhoseInstancesVoteAndSaysWhy(t *testing.T) {
	failed, sentence := gated(t, kyverno(true, "fsn1", "hel1", "nbg1"))

	assert.Contains(t, failed, "component-kyverno (Progressing, Synced) does not read Healthy and Synced")
	assert.Contains(t, failed, "the instances of kyverno elect the one that writes, and one more away risks their majority or their data, so no node changes until each serves")
	assert.Empty(t, sentence)
}

func TestGate_HoldsAComponentThatWaitsForTheZoneItServedInAsThatZonesRolloutStarted(t *testing.T) {
	for name, tc := range map[string]struct {
		zone    string
		healthy []string
		failed  string
	}{
		"which read Healthy then": {"nbg1", []string{"component-argocd", "component-kyverno"},
			"the kit component Application component-kyverno (Progressing, Synced) does not read Healthy and Synced; kyverno served as the rollout of zone nbg1 started, and that zone has no Ready worker since"},
		"which waited already":        {"nbg1", []string{"component-argocd"}, ""},
		"when another zone rolls out": {"fsn1", []string{"component-argocd", "component-kyverno"}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			b := began(kyverno(false, "fsn1", "hel1", "nbg1"), tc.healthy...)
			b.Zone = tc.zone

			failed, err := b.Gate(edited(t))

			require.NoError(t, err)
			assert.Equal(t, tc.failed, failed, "the check the gate fails")
		})
	}
}

func TestGate_JudgesTheApplicationThatAppliesTheWaitingComponentByItsOtherObjects(t *testing.T) {
	const last = `{"name": "component-argocd"`
	parent := func(objects string) string {
		return `{"name": "cluster", "health": "Progressing", "sync": "Synced"` + objects + `}, ` + last
	}
	const waits = `{"kind": "Application", "namespace": "argocd", "name": "component-kyverno", "health": "Progressing"}`
	for name, tc := range map[string]struct{ objects, failed string }{
		"which all serve": {objects: `, "resources": [` + waits + `, {"kind": "Application", "namespace": "argocd", "name": "component-argocd", "health": "Healthy"}]`},
		"one of which does not": {objects: `, "resources": [` + waits + `, {"kind": "Application", "namespace": "argocd", "name": "shop", "health": "Degraded"}]`,
			failed: "the Application cluster (Progressing) read Healthy as the zone started and does not now"},
		"which the report leaves out": {failed: "the Application cluster (Progressing) read Healthy as the zone started and does not now"},
		"none of which explains why it is not Healthy": {objects: `, "resources": []`,
			failed: "the Application cluster (Progressing) read Healthy as the zone started and does not now"},
	} {
		t.Run(name, func(t *testing.T) {
			failed, err := began(kyverno(false, "fsn1", "hel1", "nbg1"), "cluster", "component-argocd", "component-kyverno").Gate(edited(t, last, parent(tc.objects)))

			require.NoError(t, err)
			assert.Equal(t, tc.failed, failed, "the check the gate fails")
		})
	}
}

func TestNamesWaiting_NamesEachComponentThatWaitsForTheLocation(t *testing.T) {
	release := append(kyverno(false, "fsn1", "hel1", "nbg1"), components.Manifest{Name: "reports",
		Spread: []components.ZoneSpread{{Namespace: "kyverno", Deployment: "background", Zones: []string{"fsn1", "hel1", "nbg1"}}}})

	_, sentence := gated(t, release, `{"name": "component-argocd", "health": "Healthy", "sync": "Synced"}`,
		`{"name": "component-argocd", "health": "Healthy", "sync": "Synced"}, {"name": "component-reports", "health": "Progressing", "sync": "Synced", "resources": [
			{"kind": "Deployment", "namespace": "kyverno", "name": "background", `+rolling+`}]}`)

	assert.Equal(t, "location nbg1 has no Ready worker, so one of the three instances of each of kyverno and reports waits for it; the instances in the other locations serve", sentence)
}
