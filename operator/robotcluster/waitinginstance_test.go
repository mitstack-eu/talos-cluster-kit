package robotcluster_test

// An upgrade repairs a cluster while a component waits to run an instance in a location that has no worker.

import (
	"slices"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const waitsInNbg1 = "location nbg1 has no Ready worker, so one of the three instances of kyverno waits for it; the instances in the other locations serve"

// lacksWorkerInNbg1 is a cluster whose pool scales itself over three locations and whose autoscaler got no server in
// nbg1, where kyverno waits to run an instance.
func lacksWorkerInNbg1(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := settleWithRelease(robotclustertest.New(t, cloudOnlySub, autoscaled, trackMembers, func(e *robotclustertest.Env) {
		e.Config.DeclaredSize = len(controlplane.Locations)
		e.Params["serverType"], e.Params["controlPlaneSize"], e.Params["cloudPoolMin"] = "cx23", "3", "3"
		e.Params["cloudPoolLocations"] = "fsn1,hel1,nbg1"
	}))
	for _, group := range []controlplane.Role{"steady-fsn1", "steady-hel1"} {
		orderAsTheAutoscaler(e, e.Plane().Name(group), workerImage(e))
	}
	e.Instances = []string{"kyverno"}
	return e
}

func TestUpgrade_ReplacesEachNodeItNamesWhileAnInstanceWaitsForALocationWithNoWorkerAndSettlesOnceItHasOne(t *testing.T) {
	t.Parallel()
	for name, pastDeadline := range map[string]bool{"while the wait is short": false, "once the wait passed the rollout's deadline": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := lacksWorkerInNbg1(t)
			old := map[string]int64{}
			for _, loc := range controlplane.Locations {
				old[loc] = nodeIn(e, loc).ID
				e.Replace = append(e.Replace, robotcluster.Located(robotcluster.ResourceNode, loc))
			}
			e.Params["serverType"], e.Boots, e.PastDeadline = "cpx32", earlierRelease, pastDeadline

			_, waits := e.Driven("upgrade")

			require.NoError(t, waits.Err(), "the upgrade")
			for _, loc := range controlplane.Locations {
				assert.NotEqual(t, old[loc], nodeIn(e, loc).ID, "the node in %s after the upgrade: %s", loc, waits.Detail)
			}
			assert.Empty(t, e.Earlier, "the nodes on an earlier machine configuration")
			waiting := waits.Observed(robotcluster.ResourceCluster)
			require.NotNil(t, waiting, "the last answer's observe of the cluster")
			assert.Equal(t, contract.Unknown, waiting.State, "the cluster while an instance waits: %s", waiting.StatusDetail)
			assert.Contains(t, waiting.StatusDetail, waitsInNbg1, "what the cluster says it waits for")

			e.Boots, e.Replace = "", nil
			orderAsTheAutoscaler(e, e.Plane().Name("steady-nbg1"), workerImage(e))
			e.SettlePresent()
		})
	}
}

func TestUpdate_NamesTheLocationAnIstiodInstanceWaitsForWhileItHoldsTheNodeAgents(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := lacksWorkerInNbg1(t)
	e.Instances = []string{"istiod"}
	earlier := istioMinors(t, pinned, -1)
	plantIstio(e, heldIstio(t, e, pinned), pinned, earlier)
	e.Images = istioListing(images, pinned, istiodOn(pinned, earlier))
	reportAMinuteOn(e)
	e.EnsureOrWait("the subscribe that commits istiod")
	passAMinute(e)
	reportAMinuteOn(e)

	obs := e.Observe()

	assert.Contains(t, obs.StatusDetail, "Istio's node agents", "what the cluster says it holds")
	assert.Contains(t, obs.StatusDetail, "location nbg1 has no Ready worker, so one of the three instances of istiod waits for it", "why")
}

func TestObserve_NamesTheComponentThatDoesNotServeOnAReportWhosePodsCouldNotBeRead(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	e.AppHealth = map[string]string{"component-kyverno": "Progressing"}
	e.EditReport = func(body map[string]any) { body["pods"] = map[string]any{"exitStatus": 124, "stderr": "timed out"} }
	reportAMinuteOn(e)

	assert.Contains(t, e.Observe().StatusDetail, "component-kyverno")
}

func TestUpgrade_ReplacesALostGatewayOrControlPlaneNodeOrTheEntranceWhileAnInstanceWaitsForALocationWithNoWorker(t *testing.T) {
	t.Parallel()
	inNbg1 := func(role controlplane.Role) func(e *robotclustertest.Env) []controlplane.Server {
		return func(e *robotclustertest.Env) []controlplane.Server {
			return controlplane.ServersIn(e.ByRole(role), "nbg1")
		}
	}
	for name, servers := range map[string]func(e *robotclustertest.Env) []controlplane.Server{
		"a gateway": inNbg1(controlplane.RoleGateway), "a control-plane node": inNbg1(controlplane.RoleNode), "the entrance": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := lacksWorkerInNbg1(t)
			if servers == nil {
				require.NoError(t, e.Cloud.DeleteLoadBalancer(t.Context(), ingressLoadBalancer(e).ID))
			} else {
				require.NoError(t, e.Cloud.DeleteServer(t.Context(), servers(e)[0].ID))
			}

			_, last := e.Driven("upgrade")

			if servers == nil {
				assert.NotEmpty(t, ingressLoadBalancer(e).PublicIPv4, "the entrance's address after the upgrade: %s", last.Detail)
			} else {
				assert.True(t, slices.ContainsFunc(servers(e), func(s controlplane.Server) bool { return s.Status == controlplane.ServerRunning }),
					"%s runs again after the upgrade: %s", name, last.Detail)
			}
		})
	}
}
