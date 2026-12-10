package robotcluster_test

import (
	"context"
	"fmt"
	"maps"
	"strconv"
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
	var network int64
	for id := range old.PrivateIPs {
		network = id
	}
	labels := maps.Clone(old.Labels)
	labels[controlplane.KeyGatewaySucceeds] = strconv.FormatInt(old.ID, 10)
	created, err := e.Cloud.CreateServers(ctx, controlplane.ServerSpec{Name: "successor", ServerType: old.ServerType, Location: old.Location, Labels: labels})
	require.NoError(t, err)
	successor := created[0]
	require.NoError(t, e.Cloud.AttachServerToNetwork(ctx, successor.ID, network, controlplane.GatewayStandbys[0]))
	observer := e.Cluster.Observers()[robotcluster.Located(robotcluster.ResourceGateway, old.Location)]
	observe := func() contract.Observation {
		obs, err := observer.ObserveResource(ctx, contract.ResourceRef{Desired: e.Desired()})
		require.NoError(t, err)
		return obs
	}

	before := observe()
	require.NoError(t, e.Cloud.DetachServerFromNetwork(ctx, old.ID, network))
	require.NoError(t, e.Cloud.SetAliasIPs(ctx, successor.ID, network, []string{controlplane.GatewayAddress}))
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
