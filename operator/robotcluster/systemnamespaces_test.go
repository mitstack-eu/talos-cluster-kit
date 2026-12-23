package robotcluster_test

// The logs reader lists every namespace a cluster's release runs pods in, so no component's lines are out of reach.

import (
	"maps"
	"slices"
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
)

func TestSystemNamespaces_AreEachNamespaceTheReleaseOfAClusterWithEveryComponentOnRunsPodsInOrCreatesForThem(t *testing.T) {
	t.Parallel()
	threeServers := func(e *robotclustertest.Env) { e.Config.DeclaredSize, e.Params["controlPlaneSize"] = 3, "3" }
	alsoBoundToACockpit := func(e *robotclustertest.Env) { e.Bindings["scaleway.cockpit"] = cockpitOutputs }
	e := settleWithRelease(robotclustertest.New(t, cloudOnlySub, autoscaled, threeServers, hostsPlatform(t),
		withRunners(sharedPool), harborOn, bindBucket, bindHarborBucket, alsoBoundToACockpit))

	used, objects := map[string]bool{}, heldObjects(e)
	for _, namespace := range testutil.Kind(objects, "Namespace") {
		used[testutil.Field(t, namespace, "metadata", "name").(string)] = true
	}
	for _, workload := range testutil.Workloads(t, objects) {
		used[workload.Namespace] = true
	}
	// cilium-secrets holds the TLS Secrets Cilium's policies read, and no pod.
	delete(used, "cilium-secrets")

	assert.ElementsMatch(t, slices.Collect(maps.Keys(used)), operator.SystemNamespaces, "the namespaces the release uses, against those the logs reader shows")
}
