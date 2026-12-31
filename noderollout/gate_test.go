package noderollout_test

// The gate after a zone holds the next zone until what served as the zone started serves again.

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

var started = noderollout.Baseline{
	Healthy:  []string{"component-argocd", "component-cilium", "shop"},
	Unsealed: []string{"openbao-0", "openbao-1", "openbao-2"},
	Etcd:     []string{"poc-cp1", "poc-cp2", "poc-cp3"},
}

// afterZone is a node report read after a zone, everything in started back but what the overrides name: an etcd
// member's healthy, an OpenBao member's sealed, or an Application's "<health>/<sync>", with "gone" leaving it out.
func afterZone(overrides map[string]string) report.Read {
	var etcd, openBao, apps []string
	for _, name := range started.Etcd {
		if v := overrides[name]; v != "gone" {
			etcd = append(etcd, fmt.Sprintf(`{"hostname":%q,"healthy":%s}`, name, cmp.Or(v, "true")))
		}
	}
	for _, name := range started.Unsealed {
		if v := overrides[name]; v != "gone" {
			openBao = append(openBao, fmt.Sprintf(`{"name":%q,"initialized":true,"sealed":%s}`, name, cmp.Or(v, "false")))
		}
	}
	for _, name := range append([]string{"broken-app"}, started.Healthy...) {
		state := "Healthy/Synced"
		if name == "broken-app" {
			state = "Degraded/Synced"
		}
		if v := overrides[name]; v != "gone" {
			health, sync, _ := strings.Cut(cmp.Or(v, state), "/")
			apps = append(apps, fmt.Sprintf(`{"name":%q,"health":%q,"sync":%q}`, name, health, sync))
		}
	}
	return report.Read{At: time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC), Body: fmt.Appendf(nil,
		`{"etcd":{"members":[%s]},"openbao":{"members":[%s]},"argocd":{"applications":[%s]}}`,
		strings.Join(etcd, ","), strings.Join(openBao, ","), strings.Join(apps, ","))}
}

func TestGate_PassesOnceEverythingThatServedAsTheZoneStartedServesAgainAndAnAppAlreadyDegradedStaysSo(t *testing.T) {
	failed, err := started.Gate(afterZone(nil))

	require.NoError(t, err)
	assert.Empty(t, failed, "broken-app read Degraded before the zone started, so it holds no zone")
}

func TestGate_NamesTheCheckAReportAfterTheZoneFails(t *testing.T) {
	for _, tc := range []struct {
		name      string
		overrides map[string]string
		want      string
	}{
		{"an etcd member unhealthy", map[string]string{"poc-cp2": "false"}, "etcd reads poc-cp2 not healthy"},
		{"an etcd member gone", map[string]string{"poc-cp3": "gone"}, "etcd lists no member poc-cp3"},
		{"an OpenBao member sealed", map[string]string{"openbao-1": "true"}, "OpenBao reads openbao-1 not unsealed"},
		{"an OpenBao member gone", map[string]string{"openbao-2": "gone"}, "OpenBao lists no member openbao-2"},
		{"a kit component OutOfSync", map[string]string{"component-cilium": "Healthy/OutOfSync"}, "component-cilium (Healthy, OutOfSync) does not read Healthy and Synced"},
		{"an app Healthy before and Degraded after", map[string]string{"shop": "Degraded/Synced"}, "the Application shop (Degraded) read Healthy as the zone started"},
		{"an app Healthy before and gone after", map[string]string{"shop": "gone"}, "the Application shop (not listed)"},
		{"no kit component listed", map[string]string{"component-argocd": "gone", "component-cilium": "gone"}, "lists no kit component Application"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failed, err := started.Gate(afterZone(tc.overrides))

			require.NoError(t, err)
			assert.Contains(t, failed, tc.want)
		})
	}
}

func TestGate_PassesAComponentTheReportNoLongerListsOnlyWhileTheReleaseDoesNotStateIt(t *testing.T) {
	withCilium := []components.Manifest{{Name: "argocd"}, {Name: "cilium"}}
	withoutCilium := withCilium[:1]
	const notBack = " read Healthy as the zone started and does not now"
	for _, tc := range []struct {
		name      string
		release   []components.Manifest
		overrides map[string]string
		want      string
	}{
		{"a component the release dropped is gone", withoutCilium, map[string]string{"component-cilium": "gone"}, ""},
		{"a component the release states is gone", withCilium, map[string]string{"component-cilium": "gone"}, "the Application component-cilium (not listed)" + notBack},
		{"a component is gone and no release is given", nil, map[string]string{"component-cilium": "gone"}, "the Application component-cilium (not listed)" + notBack},
		{"a component the release dropped is still listed and Degraded", withoutCilium, map[string]string{"component-cilium": "Degraded/Synced"},
			"the kit component Application component-cilium (Degraded, Synced) does not read Healthy and Synced"},
		{"a component the release states is Degraded", withCilium, map[string]string{"component-cilium": "Degraded/Synced"},
			"the kit component Application component-cilium (Degraded, Synced) does not read Healthy and Synced"},
		{"an app is gone beside a component the release dropped", withoutCilium, map[string]string{"component-cilium": "gone", "shop": "gone"},
			"the Application shop (not listed)" + notBack},
		{"an app is Degraded beside a component the release dropped", withoutCilium, map[string]string{"component-cilium": "gone", "shop": "Degraded/Synced"},
			"the Application shop (Degraded)" + notBack},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := started
			b.Components = tc.release

			failed, err := b.Gate(afterZone(tc.overrides))

			require.NoError(t, err)
			assert.Equal(t, tc.want, failed, "the check the gate fails")
		})
	}
}

func TestGate_FailsNamingTheCheckOnAReportListingNoneOfASetOrABaselineThatRecordedNone(t *testing.T) {
	recordedNone := func(edit func(*noderollout.Baseline)) noderollout.Baseline {
		b := noderollout.Baseline{Healthy: slices.Clone(started.Healthy), Unsealed: slices.Clone(started.Unsealed), Etcd: slices.Clone(started.Etcd)}
		edit(&b)
		return b
	}
	gone := func(names []string) map[string]string {
		overrides := map[string]string{}
		for _, name := range names {
			overrides[name] = "gone"
		}
		return overrides
	}
	for _, tc := range []struct {
		name     string
		baseline noderollout.Baseline
		read     report.Read
		want     string
	}{
		{"a baseline with no etcd member", recordedNone(func(b *noderollout.Baseline) { b.Etcd = []string{} }), afterZone(nil),
			"the zone's rollout recorded no etcd member healthy as it started"},
		{"a baseline with no OpenBao member", recordedNone(func(b *noderollout.Baseline) { b.Unsealed = []string{} }), afterZone(nil),
			"the zone's rollout recorded no OpenBao member unsealed as it started"},
		{"a baseline with no Application", recordedNone(func(b *noderollout.Baseline) { b.Healthy = []string{} }), afterZone(nil),
			"the zone's rollout recorded no Application Healthy as it started"},
		{"a report with no etcd member", started, afterZone(gone(started.Etcd)), "the node report lists no etcd member"},
		{"a report with no OpenBao member", started, afterZone(gone(started.Unsealed)), "the node report lists no OpenBao member"},
		{"a report with neither, after a baseline with neither", recordedNone(func(b *noderollout.Baseline) { b.Etcd, b.Unsealed = []string{}, []string{} }),
			afterZone(gone(slices.Concat(started.Etcd, started.Unsealed))), "the node report lists no etcd member"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failed, err := tc.baseline.Gate(tc.read)

			require.NoError(t, err)
			assert.Contains(t, failed, tc.want)
		})
	}
}

func TestGate_FailsOnAReportItCannotRead(t *testing.T) {
	_, err := started.Gate(report.Read{Body: []byte("not json")})

	require.Error(t, err)
}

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

// threeZoneRelease is the kit's own release of Argo CD, OpenBao and Harbor over three zones.
func threeZoneRelease(t *testing.T) []components.Manifest {
	t.Helper()
	three := []string{"fsn1", "hel1", "nbg1"}
	set, err := components.HostingServed().ControllersAcrossZones(three, three)
	require.NoError(t, err)
	harbor, err := set.Harbor(&components.HarborInputs{Host: "registry.example.com", Resource: "example.registry"}, "sub_0123456789ab", testutil.ToolsImage, "https://api.mitstack.dev")
	require.NoError(t, err)
	harbor, err = components.HarborAcrossZones(harbor, three)
	require.NoError(t, err)
	return append([]components.Manifest{testutil.Manifest(t, "argocd", set.Served), testutil.Manifest(t, components.OpenBaoName, set.Served)}, harbor...)
}

// reportOf is nbg1Lost with component in kyverno's place, one instance of each of its objects, named <Kind> <name>,
// waiting for nbg1.
func reportOf(component string, objects ...string) report.Read {
	var pods, resources []string
	for _, object := range objects {
		kind, name, _ := strings.Cut(object, " ")
		owner, instances := "ReplicaSet", []string{name + "-7d9f8c6b5-aaaaa", name + "-7d9f8c6b5-bbbbb", name + "-7d9f8c6b5-ccccc"}
		if kind != "Deployment" {
			owner, instances = kind, []string{name + "-0", name + "-1", name + "-2"}
		}
		for i, placed := range []string{strings.Replace(inHel1, "w-hel1", "w-fsn1", 1), inHel1, waiting} {
			pods = append(pods, fmt.Sprintf(`{"namespace": %q, "name": %q, "ownerKind": %q, %s}`, component, instances[i], owner, placed))
		}
		resources = append(resources, fmt.Sprintf(`{"kind": %q, "namespace": %q, "name": %q, "health": "Progressing"}`, kind, component, name))
	}
	nodes, _, _ := strings.Cut(nbg1Lost, `"pods"`)
	return report.Read{Body: fmt.Appendf(nil, `%s"pods": [%s], "argocd": {"applications": [{"name": "component-%s", "health": "Progressing", "sync": "Synced", "resources": [%s]}]}}`,
		nodes, strings.Join(pods, ","), component, strings.Join(resources, ","))}
}

func TestGate_PassesArgoCDsRedisThatWaitsForALocationWithNoWorkerSinceArgoCDRebuildsWhatItHolds(t *testing.T) {
	release := threeZoneRelease(t)
	for name, objects := range map[string][]string{
		"one of its servers":                    {"StatefulSet argocd-redis-ha-server"},
		"one of its proxies":                    {"Deployment argocd-redis-ha-haproxy"},
		"one of each, beside Argo CD's own API": {"StatefulSet argocd-redis-ha-server", "Deployment argocd-redis-ha-haproxy", "Deployment argocd-server"},
	} {
		t.Run(name, func(t *testing.T) {
			read := reportOf("argocd", objects...)

			failed, err := began(release, "component-argocd").Gate(read)
			require.NoError(t, err)
			sentence, err := noderollout.NamesWaiting(release, read)
			require.NoError(t, err)

			assert.Empty(t, failed, "the check the gate fails")
			assert.Equal(t, "location nbg1 has no Ready worker, so one of the three instances of argocd waits for it; the instances in the other locations serve", sentence)
		})
	}
}

func TestGate_HoldsWhileAPartOfWhoseInstancesOneWritesWaitsAndSaysWhichPartWhichLocationAndWhatToDo(t *testing.T) {
	release := threeZoneRelease(t)
	for name, tc := range map[string]struct{ component, object, named string }{
		"Harbor's Redis":    {components.HarborName, "StatefulSet harbor-redis-ha-server", "StatefulSet harbor/harbor-redis-ha-server"},
		"Harbor's database": {components.HarborName, "Cluster harbor-database", "Cluster harbor/harbor-database"},
		"OpenBao":           {components.OpenBaoName, "StatefulSet openbao", "StatefulSet openbao/openbao"},
	} {
		t.Run(name, func(t *testing.T) {
			read := reportOf(tc.component, tc.object)
			staffed := report.Read{Body: []byte(strings.Replace(string(read.Body), hel1Node, `{"name": "w-nbg1", "zone": "nbg1", "ready": true}, `+hel1Node, 1))}

			failed, err := began(release, "component-"+tc.component).Gate(read)
			require.NoError(t, err)
			sentence, err := noderollout.NamesWaiting(release, read)
			require.NoError(t, err)
			withWorker, err := began(release, "component-"+tc.component).Gate(staffed)
			require.NoError(t, err)

			assert.Contains(t, failed, "the instances of "+tc.component+" elect the one that writes, and one more away risks their majority or their data, so no node changes until each serves")
			assert.Contains(t, failed, tc.named+" does not read Healthy", "which part waits")
			assert.Contains(t, failed, "location nbg1 has no Ready worker, so power its server on or add a worker there", "which location lacks a worker, and what to do")
			assert.Empty(t, sentence, "a sentence that says the Update goes on")
			assert.Contains(t, withWorker, tc.named+" does not read Healthy", "which part is unhealthy where each location has a worker")
			assert.NotContains(t, withWorker, "location", "a location blamed that has a worker")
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

func TestNamesUnplaced_NamesThePartTheLocationAndTheSchedulersReasonOfEachInstanceNoNodeTakes(t *testing.T) {
	const reason = `0/4 nodes are available: 1 Insufficient memory, 3 node(s) didn't match pod topology spread constraints.`
	three := kyverno(false, "fsn1", "hel1", "nbg1")
	unspread := []components.Manifest{{Name: "kyverno"}}
	full := []string{hel1Node, `{"name": "w-nbg1", "zone": "nbg1", "ready": true}, ` + hel1Node, waiting, waiting + `, "schedulingMessage": "` + reason + `"`}
	says := ` has no node for kyverno/background: the scheduler says "` + reason + `"`
	for name, tc := range map[string]struct {
		release []components.Manifest
		edits   []string
		want    string
	}{
		"the third of three, whose location's worker is full": {three, full, "location nbg1" + says},
		"the second of two": {kyverno(false, "fsn1", "nbg1"), append([]string{`background-7d9f8c6b5-bbbbb`, `other-7d9f8c6b5-bbbbb`}, full...), "location nbg1" + says},
		"one of a part whose instances elect the one that writes": {kyverno(true, "fsn1", "hel1", "nbg1"), full, "location nbg1" + says},
		"one the release ties to no location":                     {unspread, full, "the cluster" + says},
		"one of a cluster whose workers share a location":         {unspread, append([]string{`"zone": "hel1"`, `"zone": "fsn1"`}, full[2:]...), "location fsn1" + says},
		"one a report from before it carried the reason lists": {three, full[:2],
			"location nbg1 has no node for kyverno/background: the node report gives no reason of the scheduler's"},
		"the agent of a node with no room for it": {unspread, append([]string{`"name": "background-7d9f8c6b5-ccccc", "ownerKind": "ReplicaSet"`, `"name": "background-ccccc", "ownerKind": "DaemonSet",
			"placement": {"nodeSelectorTerms": [{"matchFields": [{"key": "metadata.name", "operator": "In", "values": ["w-nbg1"]}]}]}`, `"kind": "Deployment"`, `"kind": "DaemonSet"`}, full...), "location nbg1" + says},
		"two parts the scheduler answers alike": {append(three, components.Manifest{Name: "reports", Spread: []components.ZoneSpread{{Namespace: "kyverno", Deployment: "reports", Zones: []string{"nbg1"}}}}),
			append(full, afterPods, `}, {"namespace": "kyverno", "name": "reports-7d9f8c6b5-ccccc", "ownerKind": "ReplicaSet", `+waiting+`, "schedulingMessage": "`+reason+`"`+afterPods,
				`{"name": "component-argocd"`, `{"name": "component-reports", "health": "Progressing", "sync": "Synced", "resources": [{"kind": "Deployment", "namespace": "kyverno", "name": "reports", `+rolling+`}]}, {"name": "component-argocd"`),
			"location nbg1" + strings.Replace(says, "background", "background and kyverno/reports", 1)},
		"none, since the location has no worker, which NamesWaiting says": {release: three},
		"none, since the instance was placed and crashes": {release: three,
			edits: []string{waiting, `"node": "w-hel1", "phase": "Running", "ready": false, "containers": [{"name": "main", "state": "waiting", "reason": "CrashLoopBackOff"}]`}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := noderollout.NamesUnplaced(tc.release, edited(t, tc.edits...))

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestRecordedBaseline_RefusesARolloutWhoseJobRecordsNone(t *testing.T) {
	for _, tc := range []struct{ name, rendered string }{
		{"no Job", "apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: a\n"},
		{"a Job with no annotation", "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: a\n"},
		{"a Job missing one annotation", "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: a\n  annotations:\n    " +
			noderollout.HealthyAnnotation + ": a\n    " + noderollout.EtcdAnnotation + ": b\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := noderollout.RecordedBaseline([]byte(tc.rendered))

			require.Error(t, err)
		})
	}
}
