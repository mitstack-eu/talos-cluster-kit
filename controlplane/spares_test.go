package controlplane_test

// Two calls at the same moment each make a network, a load balancer or a snapshot, which Hetzner gives one name twice,
// and the next call deletes only the one nothing uses.

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
)

func TestPlane_OfAResourceTwoCallsMadeAtTheSameMomentOneIsDeletedAndTheClusterBuiltOnTheOther(t *testing.T) {
	bothTake := func(what string) func(h *harness) {
		return func(h *harness) {
			first, second := h.nextOfTwo(what)
			require.NoError(h.t, h.take(first))
			require.NoError(h.t, h.take(second))
		}
	}
	for _, tc := range []struct {
		name  string
		twice func(h *harness)
	}{
		{"the network", func(h *harness) {
			for range 2 {
				_, err := h.plane.EnsureNetwork(context.Background(), controlplane.State{})
				require.NoError(h.t, err)
			}
		}},
		{"the API load balancer", bothTake("create the api load balancer in fsn1")},
		{"an ingress load balancer", bothTake("create the ingress load balancer in nbg1")},
		{"the cluster's snapshot", bothTake("start the snapshot of the builder's disk")},
		{"the worker image", bothTake("start the snapshot of the worker builder's disk")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			tc.twice(h)
			require.NotEmpty(t, h.read().Duplicates(), "the resource made twice")

			h.built()

			st := h.read()
			assert.Empty(t, st.Duplicates(), "the resources made twice once built")
			assert.Len(t, st.Networks, 1, "networks")
			assert.Len(t, st.LoadBalancers[controlplane.RoleAPI], 1, "API load balancers")
			assert.Len(t, st.LoadBalancers[controlplane.RoleIngress], len(controlplane.Locations), "ingress load balancers")
			assert.Len(t, st.Snapshots, 1, "cluster snapshots")
			assert.Len(t, st.WorkerSnapshots, 1, "worker images")
		})
	}
}

func TestState_WithoutSparesDeletesOnlyATwinNothingUsesAndKeepsTheOldestWhileNoneIsUsed(t *testing.T) {
	const creating, failed = "creating", "unavailable"
	network := func(id int64, name string, used bool) controlplane.Network {
		return controlplane.Network{ID: id, Name: name, InUse: used}
	}
	networks := func(ns ...controlplane.Network) controlplane.State { return controlplane.State{Networks: ns} }
	api := func(lbs ...controlplane.LoadBalancer) controlplane.State {
		return controlplane.State{LoadBalancers: map[controlplane.Role][]controlplane.LoadBalancer{controlplane.RoleAPI: lbs}}
	}
	snapshot := func(id, madeFrom int64, status string) controlplane.Snapshot {
		return controlplane.Snapshot{ID: id, MadeFrom: madeFrom, Status: status}
	}
	snapshots := func(snaps ...controlplane.Snapshot) controlplane.State { return controlplane.State{Snapshots: snaps} }
	workerImage := func(id, madeFrom int64, config string) controlplane.Snapshot {
		snap := snapshot(id, madeFrom, controlplane.SnapshotAvailable)
		snap.Labels = map[string]string{controlplane.KeyWorkerConfig: config}
		return snap
	}
	booting := func(st controlplane.State, image int64) controlplane.State {
		st.Servers = map[controlplane.Role][]controlplane.Server{controlplane.RoleNode: {{ID: 90, ImageID: image}}}
		return st
	}
	const available = controlplane.SnapshotAvailable
	for _, tc := range []struct {
		name  string
		state controlplane.State
		// deletes names each resource a step deletes, and ambiguous is whether the state still holds one twice.
		deletes   []string
		ambiguous bool
	}{
		{"one network", networks(network(3, "net", false)), nil, false},
		{"two networks nothing uses", networks(network(8, "net", false), network(3, "net", false)), []string{"network 8"}, false},
		{"a used network made second", networks(network(3, "net", false), network(8, "net", true)), []string{"network 3"}, false},
		{"two used networks", networks(network(3, "net", true), network(8, "net", true)), nil, true},
		{"two networks of two names", networks(network(3, "net", true), network(8, "other", false)), nil, true},
		{"a network coupled to a vSwitch", networks(network(3, "net", false),
			controlplane.Network{ID: 8, Name: "net", VSwitchSubnets: map[int64]string{7: "10.0.1.0/24"}}), []string{"network 3"}, false},
		{"three networks", networks(network(3, "net", true), network(8, "net", false), network(9, "net", false)),
			[]string{"network 8", "network 9"}, false},

		{"two load balancers nothing uses", api(controlplane.LoadBalancer{ID: 3, Name: "api"}, controlplane.LoadBalancer{ID: 8, Name: "api"}),
			[]string{"api load balancer 8"}, false},
		{"a load balancer on the network made second", api(controlplane.LoadBalancer{ID: 3, Name: "api"},
			controlplane.LoadBalancer{ID: 8, Name: "api", PrivateIPs: map[int64]string{1: "10.0.0.7"}}), []string{"api load balancer 3"}, false},
		{"two load balancers, one with a service and one with a target", api(
			controlplane.LoadBalancer{ID: 3, Name: "api", Services: []controlplane.Service{{ListenPort: 6443}}},
			controlplane.LoadBalancer{ID: 8, Name: "api", TargetIPs: []string{"10.0.1.2"}}), nil, true},
		{"two load balancers in two locations", api(controlplane.LoadBalancer{ID: 3, Name: "api", Location: "fsn1"},
			controlplane.LoadBalancer{ID: 8, Name: "api", Location: "nbg1"}), nil, true},

		{"two snapshots of one builder", snapshots(snapshot(3, 42, available), snapshot(8, 42, creating)), []string{"snapshot 8"}, false},
		{"two snapshots of one builder, the oldest still imaging", snapshots(snapshot(3, 42, creating), snapshot(8, 42, available)), nil, false},
		{"the oldest snapshot of one builder failed", snapshots(snapshot(3, 42, failed), snapshot(8, 42, available)), []string{"snapshot 3"}, false},
		{"two snapshots of one builder, a node booted from the second", booting(snapshots(snapshot(3, 42, available), snapshot(8, 42, available)), 8),
			[]string{"snapshot 3"}, false},
		{"snapshots of two builders", snapshots(snapshot(3, 42, available), snapshot(8, 43, available)), nil, true},
		{"snapshots that name no builder", snapshots(snapshot(3, 0, available), snapshot(8, 0, available)), nil, true},

		{"two worker images of one builder", controlplane.State{WorkerSnapshots: []controlplane.Snapshot{workerImage(3, 42, "aa"), workerImage(8, 42, "aa")}},
			[]string{"snapshot 8"}, false},
		{"two worker images, a worker of the project booted from the second", controlplane.State{Project: []controlplane.Server{{ID: 91, ImageID: 8}},
			WorkerSnapshots: []controlplane.Snapshot{workerImage(3, 42, "aa"), workerImage(8, 42, "aa")}}, []string{"snapshot 3"}, false},
		{"worker images of two configurations", controlplane.State{WorkerSnapshots: []controlplane.Snapshot{workerImage(3, 42, "aa"), workerImage(8, 43, "bb")}},
			nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cloud := &deletions{Fake: cloudtest.New(nil)}

			kept, steps := tc.state.WithoutSpares(cloud)

			for _, step := range steps {
				require.NoError(t, step.Take(context.Background(), testBlock, testSub), step.What)
			}
			assert.Equal(t, tc.deletes, cloud.deleted, "the resources the steps delete")
			assert.Equal(t, tc.ambiguous, len(kept.Duplicates()) > 0, "what the state holds twice: %v", kept.Duplicates())
		})
	}
}

// deletions records each resource it is asked to delete.
type deletions struct {
	*cloudtest.Fake
	deleted []string
}

func (d *deletions) DeleteNetwork(_ context.Context, id int64) error {
	d.deleted = append(d.deleted, fmt.Sprintf("network %d", id))
	return nil
}

func (d *deletions) DeleteLoadBalancer(_ context.Context, id int64) error {
	d.deleted = append(d.deleted, fmt.Sprintf("api load balancer %d", id))
	return nil
}

func (d *deletions) DeleteSnapshot(_ context.Context, id int64) error {
	d.deleted = append(d.deleted, fmt.Sprintf("snapshot %d", id))
	return nil
}
