package pools_test

// The runners' room is what each type the Cloud pool lists and each reported dedicated node offers beside its DaemonSets.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

func roomNames(rooms []components.ServerRoom) []string {
	names := make([]string, 0, len(rooms))
	for _, r := range rooms {
		names = append(names, r.Name)
	}
	return names
}

func TestRunnerRoom_TakesEachListedTypesPublishedSizeLessItsDaemonSetsBeforeAnyReport(t *testing.T) {
	s := newSite(t)
	pool := pools.Pools{Cloud: pools.CloudPool{ServerTypes: []string{"cx33", "cx43"}, Locations: []string{"fsn1"}, Max: 20}}

	room, err := pools.RunnerRoom(context.Background(), s.plane, pool, nil, nil)

	require.NoError(t, err)
	assert.Equal(t, 20, room.CloudPoolMax)
	require.Equal(t, []string{"cx33", "cx43"}, roomNames(room.CloudPoolTypes), "the types the pool lists")
	cx33, cx43 := room.CloudPoolTypes[0], room.CloudPoolTypes[1]
	assert.Equal(t, int64(3), cx33.WholeCores, "a cx33's 3950m allocatable leaves three whole cores")
	assert.Equal(t, int64(7), cx43.WholeCores, "a cx43's 7950m allocatable leaves seven whole cores")
	assert.Less(t, cx33.MilliCPU, int64(3950), "a cx33's CPU beside the DaemonSets that run on a burst member")
	assert.Less(t, cx33.Memory, int64(8192-384-100)<<20, "a cx33's memory beside the DaemonSets that run on a burst member")
	assert.Equal(t, 20, room.MaxRunners(components.SmallRunner), "20 servers, each a cx33, the first listed type, that holds one small job")
	assert.Empty(t, room.DedicatedNodes, "a pool with no dedicated server")
}

func TestRunnerRoom_TakesAMeasuredTypesRoomAndEachReportedDedicatedNodeAndNoneOfADedicatedServerNoReportNames(t *testing.T) {
	s := newSite(t)
	pool := pools.Pools{
		Dedicated: []pools.Dedicated{{ServerNumber: 1234567, RobotAccount: "robot"}, {ServerNumber: 2999999, RobotAccount: "robot"}},
		Cloud:     pools.CloudPool{ServerTypes: []string{"cx33"}, Locations: []string{"fsn1"}, Max: 4},
	}
	read := reported(t, offering("w1", "3950m", "7243Mi"), offering("robot-1234567", "23950m", "60Gi"))

	room, err := pools.RunnerRoom(context.Background(), s.plane, pool, []controlplane.Server{poolMember("w1", "cx33")}, &read)

	require.NoError(t, err)
	require.Equal(t, []string{"robot-1234567"}, roomNames(room.DedicatedNodes), "the dedicated nodes a report names, and none of a server that has not joined")
	assert.Equal(t, int64(23), room.DedicatedNodes[0].WholeCores, "the dedicated node's whole cores")
	assert.Less(t, room.DedicatedNodes[0].MilliCPU, int64(23950), "the dedicated node's CPU beside the DaemonSets that run on it")
	require.Len(t, room.CloudPoolTypes, 1)
	assert.Less(t, room.CloudPoolTypes[0].Memory, int64(7243)<<20, "the cx33's measured memory beside its DaemonSets, not its published size")
	assert.Greater(t, room.CloudPoolTypes[0].Memory, int64(7243-1024)<<20, "the cx33's measured memory beside its DaemonSets")
}

func TestRunnerRoom_CarriesThePoolsProcessorCeilingAndEachTypesPublishedProcessorsNotItsWholeCores(t *testing.T) {
	s := newSite(t)
	pool := pools.Pools{Cloud: pools.CloudPool{ServerTypes: []string{"cx43", "cpx32"}, Locations: []string{"fsn1"}, Max: 20, MaxProcessors: 80}}

	room, err := pools.RunnerRoom(context.Background(), s.plane, pool, nil, nil)

	require.NoError(t, err)
	assert.Equal(t, 80, room.CloudPoolMaxProcessors)
	require.Len(t, room.CloudPoolTypes, 2)
	assert.Equal(t, 8, room.CloudPoolTypes[0].Processors, "a cx43's processors, of which seven whole cores are a job's")
	assert.Equal(t, 4, room.CloudPoolTypes[1].Processors, "a cpx32's processors")
	assert.Equal(t, 20, room.MaxRunners(components.SmallRunner), "ten cx43s of two small jobs each")
}

func TestRunnerRoom_NamesEachDedicatedServerNoReportHasReadSoItAddsNoRoomYet(t *testing.T) {
	s := newSite(t)
	pool := pools.Pools{
		Dedicated: []pools.Dedicated{{ServerNumber: 1234567}, {ServerNumber: 2999999}},
		Cloud:     pools.CloudPool{ServerTypes: []string{"cx43"}, Locations: []string{"fsn1"}, Max: 20},
	}
	read := reported(t, offering("robot-1234567", "23950m", "60Gi"))

	unread, unreadErr := pools.RunnerRoom(context.Background(), s.plane, pool, nil, nil)
	room, err := pools.RunnerRoom(context.Background(), s.plane, pool, nil, &read)

	require.NoError(t, unreadErr)
	require.NoError(t, err)
	assert.Equal(t, []string{"robot-1234567", "robot-2999999"}, unread.UnreportedDedicated, "the dedicated servers while no node report has arrived")
	assert.Equal(t, 40, unread.MaxRunners(components.SmallRunner), "the Cloud pool's room alone, 20 cx43s of two small jobs each")
	assert.Equal(t, []string{"robot-2999999"}, room.UnreportedDedicated, "the dedicated server the report does not name")
}

func TestRunnerRoom_CountsATypeNoLocationOfThePoolSellsNowByItsPublishedSizeLeavesOutOneHetznerDoesNotPublishAndNamesBoth(t *testing.T) {
	s := newSite(t)
	pool := pools.Pools{Cloud: pools.CloudPool{ServerTypes: []string{"cx33", "cx43", "cx999"}, Locations: []string{"fsn1", "nbg1"}, Max: 2}}
	sold, err := pools.RunnerRoom(context.Background(), s.plane, pool, nil, nil)
	require.NoError(t, err)
	s.cloud.SoldOut = []string{"cx43"}

	room, err := pools.RunnerRoom(context.Background(), s.plane, pool, nil, nil)

	require.NoError(t, err)
	assert.Equal(t, sold.CloudPoolTypes, room.CloudPoolTypes, "each published type's room, the same while Hetzner sells cx43 nowhere")
	assert.Equal(t, []string{"cx33", "cx43"}, roomNames(room.CloudPoolTypes), "the types Hetzner publishes")
	assert.Equal(t, []string{"cx43", "cx999"}, room.NotOffered, "the listed types no location of the pool sells now")
}

func TestRunnerRoom_IsADedicatedNodesAloneWithNoCloudPool(t *testing.T) {
	s := newSite(t)
	read := reported(t, offering("robot-1234567", "23950m", "60Gi"))

	room, err := pools.RunnerRoom(context.Background(), s.plane, pools.Pools{Dedicated: []pools.Dedicated{{ServerNumber: 1234567}}}, nil, &read)

	require.NoError(t, err)
	assert.Zero(t, room.CloudPoolMax, "the Cloud pool's maximum of a cluster without one")
	assert.Equal(t, []string{"robot-1234567"}, roomNames(room.DedicatedNodes))
}

func TestRunnerRoom_CountsADedicatedServerByTheNodeNameItsEntryGivesBesideTheCloudPool(t *testing.T) {
	s := newSite(t)
	pool := pools.Pools{
		Dedicated: []pools.Dedicated{{ServerNumber: 1000001, Node: "shop-worker"}},
		Cloud:     pools.CloudPool{ServerTypes: []string{"cx33"}, Locations: []string{"fsn1"}, Max: 4},
	}
	read := reported(t, offering("shop-worker", "23950m", "60Gi"), offering("robot-1000001", "1950m", "3Gi"))

	room, err := pools.RunnerRoom(context.Background(), s.plane, pool, nil, &read)

	require.NoError(t, err)
	require.Equal(t, []string{"shop-worker"}, roomNames(room.DedicatedNodes), "the node the entry names, not the one its server number would")
	assert.Equal(t, int64(23), room.DedicatedNodes[0].WholeCores)
	assert.Equal(t, []string{"cx33"}, roomNames(room.CloudPoolTypes), "the Cloud pool beside it")
}
