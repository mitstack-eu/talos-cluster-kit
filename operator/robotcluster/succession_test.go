package robotcluster_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
)

func TestObserve_ReadsAGatewayAndItsSuccessorAsTheOneGatewayThatHoldsTheRoutedAddress(t *testing.T) {
	t.Parallel()
	e, old := settledGateway(t)
	ctx := context.Background()
	successor := e.BuildSuccessor(old)
	observer := e.Cluster.Observers()[robotcluster.Located(robotcluster.ResourceGateway, old.Location)]
	observe := func() contract.Observation {
		obs, err := observer.ObserveResource(ctx, contract.ResourceRef{Desired: e.Desired()})
		require.NoError(t, err)
		return obs
	}

	before := observe()
	e.MoveGatewayAddress(old, successor)
	after := observe()

	for name, tc := range map[string]struct {
		obs contract.Observation
		id  int64
	}{"before the address moves": {before, old.ID}, "once the successor holds it": {after, successor.ID}} {
		assert.Equal(t, contract.Present, tc.obs.State, "the gateway %s: %s", name, tc.obs.StatusDetail)
		assert.Contains(t, tc.obs.StatusDetail, fmt.Sprintf("gateway %d ", tc.id), "the gateway %s", name)
		assert.Equal(t, controlplane.GatewayAddress, tc.obs.Outputs["privateIp"], "the gateway's private address %s", name)
	}
}
