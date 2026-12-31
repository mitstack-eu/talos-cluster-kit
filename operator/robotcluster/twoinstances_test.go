package robotcluster_test

// Two instances of an operator take the same order, at the same moment or while one is stopped halfway, and leave what one alone would.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ordersOf are the first order, an upgrade that replaces each gateway and node, and the removal of the cluster made makes ready.
func ordersOf(made func(t *testing.T) *robotclustertest.Env) map[string]robotclustertest.Order {
	settled := func(t *testing.T) *robotclustertest.Env {
		e := made(t)
		_, err := e.Settle()
		require.NoError(t, err, "the cluster before the order")
		return e
	}
	return map[string]robotclustertest.Order{
		"a first order": {Operation: "subscribe", New: made},
		"an upgrade": {Operation: "upgrade", New: func(t *testing.T) *robotclustertest.Env {
			e := settled(t)
			onEarlierRelease(e)
			e.RelabelGateways("an-earlier-list")
			e.Progress()
			return e
		}},
		"a removal": {Operation: "unsubscribe", New: settled},
	}
}

func smallCluster(t *testing.T) *robotclustertest.Env {
	return robotclustertest.New(t, cloudOnlySub, cloudOnly, instantBuild)
}

func dedicatedCluster(t *testing.T) *robotclustertest.Env { return onHel1Server(t, instantBuild) }

// Each order has its own test, since CI splits the package over its runners by test.

func TestFirstOrder_StoppedAtAnyChangeIsFinishedByAnotherInstance(t *testing.T) {
	ordersOf(smallCluster)["a first order"].TakenOverAtAnyChange(t)
}

func TestUpgrade_StoppedAtAnyChangeIsFinishedByAnotherInstance(t *testing.T) {
	ordersOf(smallCluster)["an upgrade"].TakenOverAtAnyChange(t)
}

func TestUpgrade_OfAClusterWithALoadBalancerMadeTwiceReplacesEveryGatewayAndDeletesTheUnusedOne(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t, instantBuild)
	e.RelabelGateways("an-earlier-list")
	e.Progress()
	old, used := gatewayServerIDs(e), ingressLoadBalancer(e)
	unused, err := e.Cloud.CreateLoadBalancer(context.Background(), controlplane.LoadBalancerSpec{Name: used.Name, Location: used.Location, Labels: used.Labels})
	require.NoError(t, err)

	e.SettledUpgrade()

	assert.NotContains(t, e.Cloud.LoadBalancers, unused.ID, "the load balancer nothing uses")
	assert.Equal(t, used.ID, ingressLoadBalancer(e).ID, "the ingress load balancer")
	for _, id := range gatewayServerIDs(e) {
		assert.NotContains(t, old, id, "a gateway after the upgrade")
	}
}

func TestObserve_OfAClusterWithAResourceMadeTwiceNamesTheDeleteTheNextSubscribeTakesAndAsksForOne(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct {
		made func(t *testing.T) *robotclustertest.Env
		// twice makes the resource a second time and names the delete the next subscribe takes.
		twice func(e *robotclustertest.Env) string
	}{
		"a network, before the cluster has a server": {
			func(t *testing.T) *robotclustertest.Env {
				e := smallCluster(t)
				e.EnsureOrWait("the first subscribe")
				return e
			},
			func(e *robotclustertest.Env) string {
				spec := e.Cloud.NetworkSpecs[0]
				twin, err := e.Cloud.CreateNetwork(ctx, spec)
				require.NoError(e.T, err)
				return fmt.Sprintf("delete the network %d", twin.ID)
			},
		},
		"a load balancer, on a cluster that stands": {
			func(t *testing.T) *robotclustertest.Env {
				e := smallCluster(t)
				e.SettlePresent()
				return e
			},
			func(e *robotclustertest.Env) string {
				used := ingressLoadBalancer(e)
				twin, err := e.Cloud.CreateLoadBalancer(ctx, controlplane.LoadBalancerSpec{Name: used.Name, Location: used.Location, Labels: used.Labels})
				require.NoError(e.T, err)
				return fmt.Sprintf("delete the ingress load balancer %d", twin.ID)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := tc.made(t)
			step := tc.twice(e)

			obs := e.Observe()

			assert.Equal(t, contract.Unknown, obs.State, obs.StatusDetail)
			assert.Contains(t, obs.StatusDetail, "the next subscribe takes the step to "+step)
			assert.NotContains(t, obs.StatusDetail, "delete the extra ones", "what a person is asked to do")
			assert.True(t, obs.Redrive, "whether the observe asks for a subscribe")
		})
	}
}

func TestEnsure_WhichKeepsNoGatewayCAInstallsOnceAndThenNamesTheCAItLacks(t *testing.T) {
	t.Parallel()
	e := smallCluster(t)

	var err error
	for range 40 {
		if err = e.Cluster.Ensure(context.Background(), e.Desired()); err != nil && !robotclustertest.Waiting(err) {
			break
		}
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
	}

	assert.ErrorContains(t, err, "under the gateway CA, and the plane holds none")
	assert.Equal(t, 1, e.Ordered(controlplane.RoleBuilder), "installs")
}

func TestRemoval_StoppedAtAnyChangeIsFinishedByAnotherInstance(t *testing.T) {
	ordersOf(dedicatedCluster)["a removal"].TakenOverAtAnyChange(t)
}

func TestFirstOrder_StoppedInACallThatMakesTheVSwitchOrWritesTheServersDiskIsFinishedByAnotherInstance(t *testing.T) {
	o := ordersOf(dedicatedCluster)["a first order"]
	o.Kinds = []string{robotclustertest.VSwitchKind, robotclustertest.DiskWriteKind}
	o.TakenOverAtAnyChange(t)
}

func TestInstallWait_OutlastsTheCallThatMakesAnInstallAndOneThatBeganBeforeItsAnswerWasKept(t *testing.T) {
	assert.Equal(t, 2*contract.VerbTimeout+time.Minute, controlplane.InstallWait, "the wait before a cut-off install is deleted")
}

func eachOrderSentToTwoAtOnce(t *testing.T, made func(t *testing.T) *robotclustertest.Env) {
	for name, o := range ordersOf(made) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o.SentToTwoAtOnce(t)
		})
	}
}

func TestOrder_SentToTwoInstancesAtOnceLeavesWhatOneAloneWould(t *testing.T) {
	eachOrderSentToTwoAtOnce(t, dedicatedCluster)
}

func TestOrder_OfAClusterThatHostsThePlatformSentToTwoInstancesAtOnceKeepsTheKeysTheClusterRunsWith(t *testing.T) {
	eachOrderSentToTwoAtOnce(t, func(t *testing.T) *robotclustertest.Env { return onHel1Server(t, instantBuild, hostsPlatform(t)) })
}

func threeServers(e *robotclustertest.Env) {
	e.Config.DeclaredSize, e.Params["controlPlaneSize"] = 3, "3"
}

func hostingOnCloud(t *testing.T) *robotclustertest.Env {
	return robotclustertest.New(t, cloudOnlySub, cloudOnly, instantBuild, hostsPlatform(t), threeServers)
}

func TestFirstOrder_OfAClusterThatHostsThePlatformStoppedAtAnyChangeOfItsInstallIsFinishedWithTheKeysTheClusterRunsWith(t *testing.T) {
	robotclustertest.Order{Operation: "subscribe", New: hostingOnCloud, Kinds: []string{robotclustertest.DeployKeyKind}, GoesOnInTime: true}.TakenOverAtAnyChange(t)
}

func TestFirstOrder_OfAClusterThatHostsThePlatformStoppedAtAnyChangeOfItsInstallIsRemovedByAnotherInstance(t *testing.T) {
	robotclustertest.Order{Operation: "subscribe", New: hostingOnCloud, Kinds: []string{robotclustertest.DeployKeyKind}, Then: "unsubscribe"}.TakenOverAtAnyChange(t)
}

func TestSubscribe_OfAClusterThatHostsThePlatformInstallsItUnlessItsClaimFindsAServerOfAnotherInstall(t *testing.T) {
	for role, keys := range map[controlplane.Role]int{controlplane.RoleGateway: 0, controlplane.RoleCloudWorker: 2} {
		t.Run(string(role), func(t *testing.T) {
			t.Parallel()
			e, claimed := hostingOnCloud(t), 0
			e.UntilInstallIsNext()
			e.Watch(robotclustertest.Watched{BeforeClaim: func() {
				claimed++
				e.ServerOfAnotherCall(role)
			}})

			e.EnsureOrWait("the subscribe that installs the cluster")

			assert.Equal(t, 1, claimed, "the claims the call made")
			assert.Len(t, e.GitHub.DeployKeys(e.Repo()), keys, "the deploy keys")
			assert.Empty(t, e.Claims(), "the claims standing")
		})
	}
}
