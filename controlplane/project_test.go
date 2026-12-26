package controlplane_test

// A cluster whose autoscaler holds its project's token first proves the project holds that cluster alone, and its
// removal stops the autoscaler before it deletes the servers that carry the cluster's labels.

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
)

func autoscaledPool() *components.AutoscalerPool {
	return &components.AutoscalerPool{Min: 2, Max: 6, ServerTypes: []string{"cpx32"}, Locations: []string{"fsn1"}, IdleMinutes: 15}
}

// projectPlane is a plane with its autoscaler on, alone on a fake project.
func projectPlane(t *testing.T) (controlplane.Plane, *cloudtest.Fake) {
	t.Helper()
	cloud := cloudtest.New(nil)
	return controlplane.Plane{API: cloud, Block: testBlock, Subscription: testSub, AppName: testApp, Autoscaler: autoscaledPool()}, cloud
}

func putServer(cloud *cloudtest.Fake, name string, labels map[string]string) controlplane.Server {
	s := controlplane.Server{ID: cloud.NextID(), Name: name, Location: "fsn1", Status: controlplane.ServerRunning, Labels: labels}
	cloud.Servers[s.ID] = &s
	return s
}

func TestGuardProject_AProjectHoldingOnlyTheClustersServersSwitchesTheAutoscalerOn(t *testing.T) {
	t.Parallel()
	p, cloud := projectPlane(t)
	putServer(cloud, "shop-sub-0123-node-fsn1", p.Labels(controlplane.RoleNode))
	putServer(cloud, "shop-sub-0123-gateway-fsn1", p.Labels(controlplane.RoleGateway))
	putServer(cloud, "shop-sub-0123-steady-fsn1-5f2a", p.Labels(controlplane.RoleCloudWorker))

	st, err := p.Read(context.Background())
	require.NoError(t, err)
	err = p.GuardProject(st.Project)

	require.NoError(t, err, "a project that holds the cluster's servers alone lets the autoscaler on")
	assert.Len(t, st.Project, 3, "the listing holds every server in the project")
}

func TestRead_UnderTheAutoscalerListsTheProjectOnceKeepingTheClustersServersByTheirLabels(t *testing.T) {
	t.Parallel()
	p, cloud := projectPlane(t)
	node := putServer(cloud, "shop-sub-0123-node-fsn1", p.Labels(controlplane.RoleNode))
	worker := putServer(cloud, "shop-sub-0123-steady-fsn1-5f2a", p.Labels(controlplane.RoleCloudWorker))
	putServer(cloud, "ci-box", map[string]string{"team": "ops"})
	putServer(cloud, "other-cluster-node", map[string]string{controlplane.KeyBlock: testBlock,
		controlplane.KeySubscription: "sub_ffffffffffff", controlplane.KeyRole: string(controlplane.RoleNode)})
	before := cloud.Reads()

	st, err := p.Read(context.Background())

	require.NoError(t, err)
	assert.Equal(t, 1, cloud.Reads().Since(before)["ListServers"], "the server listings of one read")
	assert.Len(t, st.Project, 4, "the project's every server")
	assert.Equal(t, []string{node.Name}, serverNames(st.Servers[controlplane.RoleNode]), "the cluster's control plane alone")
	assert.Equal(t, []string{worker.Name}, serverNames(st.Servers[controlplane.RoleCloudWorker]), "the cluster's worker")
}

func TestRead_ListsTheWholeProjectWhereTheClusterHoldsItsTokenForTheRouteKeeperAndNotElsewhere(t *testing.T) {
	t.Parallel()
	p, cloud := projectPlane(t)
	p.Autoscaler = nil
	putServer(cloud, "shop-sub-0123-node-fsn1", p.Labels(controlplane.RoleNode))
	box := putServer(cloud, "ci-box", map[string]string{"team": "ops"})

	without, err := p.Read(context.Background())
	require.NoError(t, err)
	p.RouteKeeper = true
	with, err := p.Read(context.Background())
	require.NoError(t, err)

	assert.Empty(t, without.Project, "the listing of a cluster that holds no token")
	assert.Equal(t, []string{box.Name}, serverNames(p.Foreign(with.Project)), "the project's servers that are not the cluster's")
}

func serverNames(servers []controlplane.Server) []string {
	out := make([]string, 0, len(servers))
	for _, s := range servers {
		out = append(out, s.Name)
	}
	return out
}

func TestGuardProject_OneForeignServerRefusesAndNamesItByNameAndLabels(t *testing.T) {
	t.Parallel()
	p, cloud := projectPlane(t)
	putServer(cloud, "shop-sub-0123-node-fsn1", p.Labels(controlplane.RoleNode))
	putServer(cloud, "ci-box", map[string]string{"team": "ops"})
	putServer(cloud, "other-cluster-node", map[string]string{controlplane.KeyBlock: testBlock, controlplane.KeySubscription: "sub_ffffffffffff"})

	st, err := p.Read(context.Background())
	require.NoError(t, err)
	err = p.GuardProject(st.Project)

	require.Error(t, err, "a project that holds another server keeps the autoscaler off")
	assert.Equal(t, controlplane.RefusalProjectShared, refusalClass(t, err))
	for _, want := range []string{"ci-box", "team=ops", "other-cluster-node", "sub_ffffffffffff"} {
		assert.Contains(t, err.Error(), want, "the refusal names each foreign server by its name and labels")
	}
	assert.NotContains(t, err.Error(), "shop-sub-0123-node-fsn1", "the refusal names no server of the cluster")
}

func TestFormatListing_NamesEachServerWithItsLabelsInNameOrder(t *testing.T) {
	t.Parallel()
	servers := []controlplane.Server{
		{Name: "b-node", Labels: map[string]string{"z": "1", "a": "2"}},
		{Name: "a-box"},
	}

	got := controlplane.FormatListing(servers)

	assert.Equal(t, "a-box (no labels)\nb-node a=2,z=1\n", got)
}

// orderingCloud orders one Cloud worker after each server list while the cluster's control-plane server runs, as the
// autoscaler on it would while pods wait, and records the role of each server it deletes, in order.
type orderingCloud struct {
	*cloudtest.Fake
	plane   *controlplane.Plane
	deleted []string
}

func (c *orderingCloud) ListServers(ctx context.Context, sel string) ([]controlplane.Server, error) {
	servers, err := c.Fake.ListServers(ctx, sel)
	if err != nil {
		return nil, err
	}
	nodes, err := c.Fake.ListServers(ctx, c.plane.RoleSelector(controlplane.RoleNode))
	if err != nil {
		return nil, err
	}
	if len(nodes) > 0 {
		putServer(c.Fake, "shop-sub-0123-burst-cpx32-fsn1-"+strconv.Itoa(len(c.Servers)), c.plane.Labels(controlplane.RoleCloudWorker))
	}
	return servers, nil
}

func (c *orderingCloud) DeleteServer(ctx context.Context, id int64) error {
	if s, ok := c.Servers[id]; ok {
		c.deleted = append(c.deleted, s.Labels[controlplane.KeyRole])
	}
	return c.Fake.DeleteServer(ctx, id)
}

func TestDelete_StopsTheAutoscalerFirstEvenOnceItsPoolIsGoneAndLeavesAServerWithoutTheClustersLabel(t *testing.T) {
	t.Parallel()
	for name, pool := range map[string]bool{"with the autoscaler's pool": true, "once the switch is off or the pool's maximum reads 0": false} {
		t.Run(name, func(t *testing.T) {
			p, fake := projectPlane(t)
			if !pool {
				p.Autoscaler = nil
			}
			cloud := &orderingCloud{Fake: fake, plane: &p}
			p.API = cloud
			putServer(fake, "shop-sub-0123-steady-fsn1-1", p.Labels(controlplane.RoleCloudWorker))
			putServer(fake, "shop-sub-0123-node-fsn1", p.Labels(controlplane.RoleNode))
			putServer(fake, "shop-sub-0123-steady-fsn1-2", p.Labels(controlplane.RoleCloudWorker))
			foreign := putServer(fake, "ci-box", map[string]string{"team": "ops"})

			err := p.Delete(context.Background())

			require.NoError(t, err)
			require.NotEmpty(t, cloud.deleted)
			assert.Equal(t, string(controlplane.RoleNode), cloud.deleted[0], "the control-plane server, which may still run the autoscaler, goes first")
			assert.Empty(t, fake.Selected(t, p.Selector()), "no server carrying the cluster's labels outlives the removal")
			_, kept := fake.Servers[foreign.ID]
			assert.True(t, kept, "a server without the cluster's labels stays")
		})
	}
}
