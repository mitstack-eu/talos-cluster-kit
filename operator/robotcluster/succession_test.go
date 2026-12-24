package robotcluster_test

import (
	"fmt"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/stretchr/testify/assert"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
)

func TestObserve_ReadsAGatewayAndItsSuccessorAsTheOneGatewayThatHoldsTheRoutedAddress(t *testing.T) {
	t.Parallel()
	e, old := settledGateway(t)
	successor := e.BuildSuccessor(old)
	gateway := robotcluster.Located(robotcluster.ResourceGateway, old.Location)

	before := robotReading(t, e, gateway)
	e.MoveGatewayAddress(old, successor)
	after := robotReading(t, e, gateway)

	for name, tc := range map[string]struct {
		obs contract.Observation
		id  int64
	}{"before the address moves": {before, old.ID}, "once the successor holds it": {after, successor.ID}} {
		assert.Equal(t, contract.Present, tc.obs.State, "the gateway %s: %s", name, tc.obs.StatusDetail)
		assert.Contains(t, tc.obs.StatusDetail, fmt.Sprintf("gateway %d ", tc.id), "the gateway %s", name)
		assert.Equal(t, controlplane.GatewayAddress, tc.obs.Outputs["privateIp"], "the gateway's private address %s", name)
	}
}
