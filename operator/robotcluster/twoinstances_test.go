package robotcluster_test

// Two instances of an operator take the same order, at the same moment or while one is stopped halfway, and leave what one alone would.

import (
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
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

func TestRemoval_StoppedAtAnyChangeIsFinishedByAnotherInstance(t *testing.T) {
	ordersOf(dedicatedCluster)["a removal"].TakenOverAtAnyChange(t)
}

func TestFirstOrder_StoppedInACallThatMakesTheVSwitchOrWritesTheServersDiskIsFinishedByAnotherInstance(t *testing.T) {
	o := ordersOf(dedicatedCluster)["a first order"]
	o.Kinds = []string{robotclustertest.VSwitchKind, robotclustertest.DiskWriteKind}
	o.TakenOverAtAnyChange(t)
}

func TestOrder_SentToTwoInstancesAtOnceLeavesWhatOneAloneWould(t *testing.T) {
	for name, o := range ordersOf(dedicatedCluster) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o.SentToTwoAtOnce(t)
		})
	}
}
