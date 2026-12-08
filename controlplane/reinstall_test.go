package controlplane_test

// A plane that never sent a node report, on nodes built from an earlier release, is built again from this one once its
// nodes had time to enrol, keeping its network, firewall and load balancers; any other plane is left alone.

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// earlierToolsImage stands in for the tools image of a kit release before this one.
const earlierToolsImage = "ghcr.io/mitstack-eu/talos-cluster-kit-tools:earlier@" + earlierRelease

const reinstallEvent = "builds its servers again from this release"

// neverEnrolled reads the node reports of a cluster that never sent one.
func neverEnrolled(h *harness) {
	h.plane.ReadReport = func(context.Context, time.Time) (*report.Read, error) { return nil, nil }
}

// enrolledOnce reads the node reports of a cluster whose one report came at the start and none since.
func enrolledOnce(h *harness) {
	h.plane.ReadReport = func(_ context.Context, since time.Time) (*report.Read, error) {
		if !testStart.After(since) {
			return nil, nil
		}
		return &report.Read{Body: []byte(`{"images":[]}`), At: testStart}, nil
	}
}

// builtFromAnEarlierRelease is a plane built under the earlier tools image, with this release's image swapped in.
func builtFromAnEarlierRelease(t *testing.T, opts ...func(*harness)) *harness {
	t.Helper()
	controlplane.SwapToolsImage(t, earlierToolsImage)
	h := newHarness(t, append([]func(*harness){sequential, neverEnrolled}, opts...)...)
	h.built()
	controlplane.SwapToolsImage(t, recordedToolsImage)
	return h
}

func markOf(t *testing.T, toolsImage string) string {
	t.Helper()
	release, err := noderollout.Release(toolsImage)
	require.NoError(t, err)
	return controlplane.ReleaseMark(release)
}

func idsOf(servers []controlplane.Server) []int64 {
	ids := make([]int64, 0, len(servers))
	for _, s := range servers {
		ids = append(ids, s.ID)
	}
	return ids
}

// pastTheGrace moves the clock to the grace after the newest node's creation.
func (h *harness) pastTheGrace() {
	newest := slices.MaxFunc(h.byRole(controlplane.RoleNode), func(a, b controlplane.Server) int { return a.Created.Compare(b.Created) })
	h.now = newest.Created.Add(controlplane.EnrolmentGrace)
}

// bootstrapsMade counts the gateways the plane created whose user data bootstraps etcd.
func (h *harness) bootstrapsMade() int {
	n := 0
	for _, spec := range h.cloud.ServerSpecs {
		if spec.Labels[controlplane.KeyRole] == string(controlplane.RoleGateway) && len(gatewayParts(h.t, spec.UserData)) == 2 {
			n++
		}
	}
	return n
}

func (h *harness) withoutReleaseMarks(r controlplane.Role) {
	h.t.Helper()
	for _, s := range h.byRole(r) {
		labels := maps.Clone(s.Labels)
		delete(labels, controlplane.KeyImageRelease)
		require.NoError(h.t, h.cloud.SetServerLabels(context.Background(), s.ID, labels))
	}
}

func TestPlane_EachNodeAndItsSnapshotCarryTheReleaseItsImageWasBuiltFrom(t *testing.T) {
	controlplane.SwapToolsImage(t, recordedToolsImage)
	h := newHarness(t, sequential)

	h.built()

	want := markOf(t, recordedToolsImage)
	snap, ok := h.read().Snapshot()
	require.True(t, ok, "the cluster's snapshot")
	assert.Equal(t, want, snap.Labels[controlplane.KeyImageRelease], "the snapshot's release: %v", snap.Labels)
	for _, node := range h.byRole(controlplane.RoleNode) {
		assert.Equal(t, want, node.Labels[controlplane.KeyImageRelease], "the release of node %s: %v", node.Name, node.Labels)
	}
	assert.Len(t, want, 52, "a release mark fits a Hetzner label value")
	assert.True(t, controlplane.ValidLabelValue(want), "the release mark %q is a valid label value", want)
}

func TestReinstall_ANeverEnrolledPlaneOnAnEarlierReleaseIsBuiltAgainFromThisOneKeepingItsNetworkFirewallAndLoadBalancers(t *testing.T) {
	h := builtFromAnEarlierRelease(t)
	network, api, ingress := h.network(), h.loadBalancer(controlplane.RoleAPI), h.loadBalancer(controlplane.RoleIngress)
	firewall, _ := h.read().Firewall()
	earlierNodes, earlierGateways := idsOf(h.byRole(controlplane.RoleNode)), idsOf(h.byRole(controlplane.RoleGateway))
	earlierSnapshot, _ := h.read().Snapshot()
	h.pastTheGrace()

	require.NoError(t, h.settle(nil))

	assert.Equal(t, network.ID, h.network().ID, "the network")
	kept, _ := h.read().Firewall()
	assert.Equal(t, firewall.ID, kept.ID, "the firewall")
	assert.Equal(t, api.ID, h.loadBalancer(controlplane.RoleAPI).ID, "the API load balancer")
	assert.Equal(t, ingress.ID, h.loadBalancer(controlplane.RoleIngress).ID, "the ingress load balancer")
	snap, _ := h.read().Snapshot()
	assert.NotEqual(t, earlierSnapshot.ID, snap.ID, "the cluster's snapshot is the one built from this release")
	nodes := h.byRole(controlplane.RoleNode)
	require.Len(t, nodes, len(controlplane.Locations), "the nodes once built again")
	for _, node := range nodes {
		assert.NotContains(t, earlierNodes, node.ID, "node %s is one built from the earlier release", node.Name)
		assert.Equal(t, snap.ID, node.ImageID, "the image node %s boots", node.Name)
		assert.Equal(t, markOf(t, recordedToolsImage), node.Labels[controlplane.KeyImageRelease], "the release of node %s", node.Name)
	}
	for _, gw := range h.byRole(controlplane.RoleGateway) {
		assert.NotContains(t, earlierGateways, gw.ID, "gateway %s is one built from the earlier release", gw.Name)
	}
	assert.Equal(t, 2, h.bootstrapsMade(), "the gateways made whose user data bootstraps etcd, once for each install")
	assert.Len(t, h.installed, 2, "the installs the block was told of")
	assert.NotContains(t, h.network().Labels, controlplane.KeyReinstall, "the network's labels once built again")
	assert.Len(t, h.eventsNaming(reinstallEvent), 1, "the events naming the plane built again: %v", h.events)
	assert.Empty(t, h.problems(), "the plane's problems once built again")
}

func TestReinstall_APlaneBuiltAgainThatStillSendsNoNodeReportIsNotBuiltAgainOnTheSameRelease(t *testing.T) {
	h := builtFromAnEarlierRelease(t)
	h.pastTheGrace()
	require.NoError(t, h.settle(nil))
	nodes := idsOf(h.byRole(controlplane.RoleNode))
	h.pastTheGrace()
	h.now = h.now.Add(24 * time.Hour)

	require.NoError(t, h.converge())

	assert.Equal(t, nodes, idsOf(h.byRole(controlplane.RoleNode)), "the nodes a day on")
	assert.Len(t, h.installed, 2, "the installs the block was told of")
}

func TestReinstall_ANeverEnrolledPlaneWhoseNodesCarryNoReleaseIsBuiltAgainFromThisOne(t *testing.T) {
	controlplane.SwapToolsImage(t, recordedToolsImage)
	h := newHarness(t, sequential, neverEnrolled)
	h.built()
	h.withoutReleaseMarks(controlplane.RoleNode)
	earlierNodes := idsOf(h.byRole(controlplane.RoleNode))
	h.pastTheGrace()

	require.NoError(t, h.settle(nil))

	for _, node := range h.byRole(controlplane.RoleNode) {
		assert.NotContains(t, earlierNodes, node.ID, "node %s is one built before its release was labelled", node.Name)
		assert.Equal(t, markOf(t, recordedToolsImage), node.Labels[controlplane.KeyImageRelease], "the release of node %s", node.Name)
	}
	assert.Len(t, h.installed, 2, "the installs the block was told of")
}

func TestReinstall_DeletesTheCloudPoolsWorkersWhichBootTheEarlierWorkerImage(t *testing.T) {
	h := builtFromAnEarlierRelease(t)
	_, err := h.cloud.CreateServers(context.Background(), h.cloudWorkerSpec())
	require.NoError(t, err)
	workers := idsOf(h.byRole(controlplane.RoleCloudWorker))
	h.pastTheGrace()

	require.NoError(t, h.settle(nil))

	assert.NotEmpty(t, workers, "the pool's workers before")
	assert.Empty(t, h.byRole(controlplane.RoleCloudWorker), "the pool's workers once built again, which the autoscaler orders anew")
}

func TestReinstall_LeavesAlone(t *testing.T) {
	for _, tc := range []struct {
		name  string
		opts  []func(*harness)
		setup func(h *harness)
	}{
		{name: "a plane that sent a node report once, long ago", opts: []func(*harness){enrolledOnce}},
		{name: "a plane whose block reads no node report", opts: []func(*harness){func(h *harness) { h.plane.ReadReport = nil }}},
		{name: "a plane with a worker outside Hetzner Cloud", setup: func(h *harness) {
			h.plane.WorkerAddresses = []string{workerAddress}
		}},
		{name: "a plane whose newest node was created within the grace", setup: func(h *harness) {
			h.now = h.now.Add(-time.Minute)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtFromAnEarlierRelease(t, tc.opts...)
			nodes, gateways := idsOf(h.byRole(controlplane.RoleNode)), idsOf(h.byRole(controlplane.RoleGateway))
			h.pastTheGrace()
			if tc.setup != nil {
				tc.setup(h)
			}

			require.NoError(t, h.converge())

			assert.Equal(t, nodes, idsOf(h.byRole(controlplane.RoleNode)), "the nodes")
			assert.Equal(t, gateways, idsOf(h.byRole(controlplane.RoleGateway)), "the gateways")
			assert.NotContains(t, h.network().Labels, controlplane.KeyReinstall, "the network's labels")
			assert.Empty(t, h.eventsNaming(reinstallEvent), "the events naming the plane built again")
			assert.Len(t, h.installed, 1, "the installs the block was told of")
		})
	}
}

func TestReinstall_APlaneWithinTheGraceIsBuiltAgainOnceTheGracePasses(t *testing.T) {
	h := builtFromAnEarlierRelease(t)
	nodes := idsOf(h.byRole(controlplane.RoleNode))
	h.pastTheGrace()
	h.now = h.now.Add(-time.Minute)
	require.NoError(t, h.converge())
	require.Equal(t, nodes, idsOf(h.byRole(controlplane.RoleNode)), "the nodes within the grace")

	h.now = h.now.Add(time.Minute)
	require.NoError(t, h.settle(nil))

	assert.Len(t, h.installed, 2, "the installs the block was told of once the grace passed")
}

func TestReinstall_APlaneOnThisReleaseThatNeverEnrolledIsLeftAlone(t *testing.T) {
	controlplane.SwapToolsImage(t, recordedToolsImage)
	h := newHarness(t, sequential, neverEnrolled)
	h.built()
	nodes := idsOf(h.byRole(controlplane.RoleNode))
	h.pastTheGrace()

	require.NoError(t, h.converge())

	assert.Equal(t, nodes, idsOf(h.byRole(controlplane.RoleNode)), "the nodes")
	assert.NotContains(t, h.network().Labels, controlplane.KeyReinstall, "the network's labels")
	assert.Empty(t, h.eventsNaming(reinstallEvent), "the events naming the plane built again")
	assert.Len(t, h.installed, 1, "the installs the block was told of")
}

func TestReinstall_AFailedNodeReportReadFailsTheCallAndChangesNothing(t *testing.T) {
	h := builtFromAnEarlierRelease(t)
	h.pastTheGrace()
	unread := errors.New("the node reports cannot be read")
	h.plane.ReadReport = func(context.Context, time.Time) (*report.Read, error) { return nil, unread }
	writes := h.cloud.Writes()

	err := h.ensure()

	require.ErrorIs(t, err, unread, "the call's answer")
	assert.Equal(t, writes, h.cloud.Writes(), "the writes to the project")
}

func TestReinstall_InterruptedOnceTheNodesAreGoneResumesOnTheNextCallAndBootsNoNodeFromTheEarlierImage(t *testing.T) {
	h := builtFromAnEarlierRelease(t)
	earlierSnapshot, _ := h.read().Snapshot()
	h.pastTheGrace()
	for calls := 0; len(h.byRole(controlplane.RoleNode)) > 0; calls++ {
		require.Less(t, calls, 20, "the nodes were still there after %d calls", calls)
		require.NoError(t, h.ensure())
	}
	require.NotEmpty(t, h.byRole(controlplane.RoleGateway), "the gateways once the nodes are gone")
	createdBefore := len(h.cloud.ServerSpecs)
	failed := errors.New("hetzner refused the delete")
	h.cloud.FailDelete = failed

	require.ErrorIs(t, h.ensure(), failed, "the call whose delete Hetzner refused")
	require.NoError(t, h.settle(nil))

	for _, spec := range h.cloud.ServerSpecs[createdBefore:] {
		if spec.Labels[controlplane.KeyRole] == string(controlplane.RoleNode) {
			assert.NotEqual(t, earlierSnapshot.ID, spec.ImageID, "node %s was created from the earlier image", spec.Name)
		}
	}
	assert.Len(t, h.installed, 2, "the installs the block was told of")
	assert.Len(t, h.byRole(controlplane.RoleNode), len(controlplane.Locations), "the nodes once built again")
}
