package robotcluster_test

// Two instances of an operator take the same order, at the same moment or while one is stopped halfway, and leave what one alone would.

import (
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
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

func mintedOnce(e *robotclustertest.Env) { e.Config.MintSecrets = testutil.SharedSecrets }

func smallCluster(t *testing.T) *robotclustertest.Env {
	return robotclustertest.New(t, cloudOnlySub, cloudOnly, instantBuild, mintedOnce)
}

func dedicatedCluster(t *testing.T) *robotclustertest.Env {
	return onHel1Server(t, instantBuild, mintedOnce)
}

func TestOrder_StoppedAtAnyChangeIsFinishedByAnotherInstance(t *testing.T) {
	for name, o := range ordersOf(smallCluster) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o.TakenOverAtAnyChange(t)
		})
	}
}

func TestOrder_WithADedicatedServerStoppedAtAnyChangeOfItsVSwitchOrDiskIsFinishedByAnotherInstance(t *testing.T) {
	orders := ordersOf(dedicatedCluster)
	for name, kinds := range map[string][]string{
		"a first order": {robotclustertest.VSwitchKind, robotclustertest.DiskWriteKind},
		"a removal":     {robotclustertest.VSwitchKind},
	} {
		o := orders[name]
		o.Kinds = kinds
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o.TakenOverAtAnyChange(t)
		})
	}
}

func TestOrder_SentToTwoInstancesAtOnceLeavesWhatOneAloneWould(t *testing.T) {
	for cluster, made := range map[string]func(t *testing.T) *robotclustertest.Env{
		"of a cluster on Hetzner Cloud alone":  smallCluster,
		"of a cluster with a dedicated server": dedicatedCluster,
	} {
		for name, o := range ordersOf(made) {
			t.Run(name+" "+cluster, func(t *testing.T) {
				t.Parallel()
				o.SentToTwoAtOnce(t)
			})
		}
	}
}
