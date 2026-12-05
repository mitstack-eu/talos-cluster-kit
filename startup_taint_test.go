package talosclusterkit

// Only the pods a cluster needs before the labeller's first lift tolerate the startup taint, and none that spreads by zone.

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const zoneKey = "topology.kubernetes.io/zone"

// neededBeforeTheLift is each workload that runs before the labeller first lifts the startup taint: the labeller itself,
// and the pod network its call to the API server travels over, with the mesh agents every node runs.
var neededBeforeTheLift = []string{
	"CronJob mitstack-node-topology",
	"DaemonSet cilium",
	"DaemonSet cilium-envoy",
	"DaemonSet istio-cni-node",
	"DaemonSet ztunnel",
	"Deployment cilium-operator",
}

// toleratesStartupTaint is whether tolerations let a pod onto a node that still carries the startup taint.
func toleratesStartupTaint(tolerations []any) bool {
	for _, raw := range tolerations {
		tol, _ := raw.(map[string]any)
		key, _ := tol["key"].(string)
		operator, _ := tol["operator"].(string)
		effect, _ := tol["effect"].(string)
		value, _ := tol["value"].(string)
		keyMatches := key == components.AutoscalerStartupTaint || (key == "" && operator == "Exists")
		if keyMatches && (operator == "Exists" || value == "") && (effect == "" || effect == "NoSchedule") {
			return true
		}
	}
	return false
}

func spreadsByZone(constraints []any) bool {
	return slices.ContainsFunc(constraints, func(raw any) bool {
		constraint, _ := raw.(map[string]any)
		return constraint["topologyKey"] == zoneKey
	})
}

func workloadOf(pod renderedPod) string { return fmt.Sprintf("%v %s", pod.kind, pod.workload) }

func TestManifests_EveryPodNeededBeforeTheFirstLiftToleratesTheStartupTaint(t *testing.T) {
	seen := map[string]bool{}

	for _, pod := range renderedPods(t) {
		if !slices.Contains(neededBeforeTheLift, workloadOf(pod)) {
			continue
		}
		seen[workloadOf(pod)] = true
		tolerations, _ := pod.spec["tolerations"].([]any)
		assert.True(t, toleratesStartupTaint(tolerations), "%s runs before the labeller lifts the startup taint, so it must tolerate it", pod.where)
	}

	for _, workload := range neededBeforeTheLift {
		assert.True(t, seen[workload], "%s is rendered", workload)
	}
}

// outsideTheMesh is each namespace whose pods istio-cni leaves out of the mesh, as its rendered ConfigMap lists them.
func outsideTheMesh(t *testing.T) []string {
	t.Helper()
	for _, d := range renderedDocs(t) {
		if d.doc["kind"] == "ConfigMap" && testutil.Field(t, d.doc, "metadata", "name") == "istio-cni-config" {
			return strings.Split(testutil.Field(t, d.doc, "data", "EXCLUDE_NAMESPACES").(string), ",")
		}
	}
	t.Fatal("no istio-cni ConfigMap names the namespaces it leaves out of the mesh")
	return nil
}

func TestManifests_EveryPodNeededBeforeTheFirstLiftRunsOutsideTheMesh(t *testing.T) {
	exempt := outsideTheMesh(t)

	for _, pod := range renderedPods(t) {
		if slices.Contains(neededBeforeTheLift, workloadOf(pod)) {
			assert.Contains(t, exempt, pod.namespace,
				"%s runs before the first lift, and a pod in the mesh waits for istiod, which ztunnel finds through CoreDNS, and both wait for that lift", pod.where)
		}
	}
}

func TestManifests_NoPodThatSpreadsByZoneToleratesTheStartupTaint(t *testing.T) {
	var spreading []string

	for _, pod := range renderedPods(t) {
		constraints, _ := pod.spec["topologySpreadConstraints"].([]any)
		if !spreadsByZone(constraints) {
			continue
		}
		spreading = append(spreading, workloadOf(pod))
		tolerations, _ := pod.spec["tolerations"].([]any)
		assert.False(t, toleratesStartupTaint(tolerations), "%s spreads by zone, so it must wait until every node carries its zone", pod.where)
	}

	assert.Contains(t, spreading, "Deployment coredns", "the pods that spread by zone")
}

func TestManifests_OnlyAPodNeededBeforeTheFirstLiftNamesTheStartupTaint(t *testing.T) {
	for _, pod := range renderedPods(t) {
		tolerations, _ := pod.spec["tolerations"].([]any)
		names := slices.ContainsFunc(tolerations, func(raw any) bool {
			tol, _ := raw.(map[string]any)
			return tol["key"] == components.AutoscalerStartupTaint
		})
		if names {
			assert.Contains(t, neededBeforeTheLift, workloadOf(pod), "%s tolerates the startup taint by name but is not needed before the lift", pod.where)
		}
	}
}

func TestManifests_EveryDatabaseClusterThatSpreadsByZoneLeavesItsPodsAndJobsWaitingForTheLift(t *testing.T) {
	var clusters []string

	for _, d := range renderedDocs(t) {
		if d.doc["kind"] != "Cluster" || d.doc["apiVersion"] != "postgresql.cnpg.io/v1" {
			continue
		}
		clusters = append(clusters, d.String())
		constraints, _ := testutil.Field(t, d.doc, "spec", "topologySpreadConstraints").([]any)
		require.True(t, spreadsByZone(constraints), "%s spreads its instances by zone", d)
		affinity, _ := testutil.Field(t, d.doc, "spec").(map[string]any)["affinity"].(map[string]any)
		tolerations, _ := affinity["tolerations"].([]any)
		assert.False(t, toleratesStartupTaint(tolerations),
			"%s gives its instances and its initdb and join Jobs these tolerations, so none may let them onto a node before every node carries its zone", d)
	}

	assert.Contains(t, clusters, "harbor: Cluster harbor-database", "the database clusters the kit renders")
}
