package controlplane_test

// A plane that never sent a node report, on nodes built from an earlier release, is built again from this one once its
// nodes had time to enrol, keeping its network, firewall and load balancers; any other plane is left alone.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// earlierToolsImage stands in for the tools image of a kit release before this one.
const earlierToolsImage = "ghcr.io/mitstack-eu/talos-cluster-kit-tools:earlier@" + earlierRelease

const reinstallEvent = "builds its servers again from this release"

func neverEnrolled(h *harness) {
	h.plane.ReadReport = func(context.Context, time.Time) (*report.Read, error) { return nil, nil }
	h.plane.ReadEnrolment = func(context.Context) (bool, error) { return false, nil }
}

// enrolled reads the enrolment of a cluster that spent its enrolment token and sent no node report.
func enrolled(h *harness) {
	h.plane.ReadEnrolment = func(context.Context) (bool, error) { return true, nil }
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

// marked sets each node's release label to mark, or takes it off for "".
func (h *harness) marked(mark string) {
	h.t.Helper()
	for _, s := range h.byRole(controlplane.RoleNode) {
		labels := maps.Clone(s.Labels)
		delete(labels, controlplane.KeyImageRelease)
		if mark != "" {
			labels[controlplane.KeyImageRelease] = mark
		}
		require.NoError(h.t, h.cloud.SetServerLabels(context.Background(), s.ID, labels))
	}
}

// The install labels the snapshot and each node with the release, so a day on with still no report it is not built again.
func TestReinstall_ANeverEnrolledPlanePastTheGraceIsBuiltAgainFromThisReleaseOnceKeepingItsNetworkFirewallAndLoadBalancers(t *testing.T) {
	current := markOf(t, recordedToolsImage)
	require.True(t, controlplane.ValidLabelValue(current), "the release mark %q is a valid label value", current)
	for _, tc := range []struct {
		name      string
		mark      string
		upgrading bool
	}{
		{name: "nodes built from an earlier release", mark: markOf(t, earlierToolsImage)},
		{name: "nodes an earlier kit left without a release", mark: ""},
		{name: "an Update of nodes an earlier kit left without a release", mark: "", upgrading: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtFromAnEarlierRelease(t)
			h.marked(tc.mark)
			h.plane.Upgrading = tc.upgrading
			_, err := h.cloud.CreateServers(context.Background(), h.cloudWorkerSpec())
			require.NoError(t, err)
			network, api, ingress := h.network(), h.loadBalancer(controlplane.RoleAPI), h.loadBalancer(controlplane.RoleIngress)
			firewall, _ := h.read().Firewall()
			earlier := idsOf(slices.Concat(h.byRole(controlplane.RoleNode), h.byRole(controlplane.RoleGateway), h.byRole(controlplane.RoleCloudWorker)))
			h.pastTheGrace()
			replacing, replacingWorker := controlplane.KeyNodeReplace+controlplane.Locations[0], pools.KeyWorkerReplace+"fsn1-0"
			labels := maps.Clone(network.Labels)
			labels[replacing] = fmt.Sprintf("%d-%d", h.byRole(controlplane.RoleNode)[0].ID, h.now.Unix())
			labels[replacingWorker] = "1"
			require.NoError(t, h.cloud.SetNetworkLabels(context.Background(), network.ID, labels))
			removal := etcd.RemovalPath(h.byRole(controlplane.RoleNode)[0].Name)
			repository := map[string]bool{removal: true}
			h.plane.Removals = &controlplane.Removals{
				Held: func(context.Context) ([]string, error) { return slices.Sorted(maps.Keys(repository)), nil },
				Commit: func(_ context.Context, path string, content []byte) error {
					if content == nil {
						delete(repository, path)
					}
					return nil
				},
			}

			require.NoError(t, h.settle(nil))

			kept, _ := h.read().Firewall()
			assert.Equal(t, []int64{network.ID, firewall.ID, api.ID, ingress.ID},
				[]int64{h.network().ID, kept.ID, h.loadBalancer(controlplane.RoleAPI).ID, h.loadBalancer(controlplane.RoleIngress).ID},
				"the network, firewall and load balancers")
			snap, _ := h.read().Snapshot()
			assert.Equal(t, current, snap.Labels[controlplane.KeyImageRelease], "the snapshot's release: %v", snap.Labels)
			nodes := h.byRole(controlplane.RoleNode)
			require.Len(t, nodes, len(controlplane.Locations), "the nodes once built again")
			for _, node := range nodes {
				assert.Equal(t, snap.ID, node.ImageID, "the image node %s boots", node.Name)
				assert.Equal(t, current, node.Labels[controlplane.KeyImageRelease], "the release of node %s", node.Name)
			}
			for _, s := range slices.Concat(nodes, h.byRole(controlplane.RoleGateway), h.byRole(controlplane.RoleCloudWorker)) {
				assert.NotContains(t, earlier, s.ID, "server %s is one of the earlier cluster", s.Name)
			}
			assert.Empty(t, h.byRole(controlplane.RoleCloudWorker), "the pool's workers, which the autoscaler orders anew")
			assert.Equal(t, 2, h.bootstrapsMade(), "the gateways made whose user data bootstraps etcd, once for each install")
			assert.NotContains(t, h.network().Labels, controlplane.KeyReinstall, "the network's labels once built again")
			assert.NotContains(t, h.network().Labels, replacing, "the network's labels once built again")
			assert.NotContains(t, h.network().Labels, replacingWorker, "the network's labels once built again")
			assert.Empty(t, repository, "the removals the cluster repository holds once built again, which would remove a new node of the same name")
			events := h.eventsNaming(reinstallEvent)
			require.Len(t, events, 1, "the events naming the plane built again: %v", h.events)
			assert.Contains(t, events[0], "has never sent a node report or enrolled", "the event")
			assert.Contains(t, events[0], "the replacement of the node in "+controlplane.Locations[0], "the event names in words the work on the earlier servers it ends")
			assert.Contains(t, events[0], "the replacement of the Cloud worker fsn1-0", "the event names in words the work on the earlier servers it ends")
			assert.NotContains(t, events[0], "mitstack.dev/", "the event names no label")
			assert.Empty(t, h.problems(), "the plane's problems once built again")
			h.pastTheGrace()
			h.now = h.now.Add(24 * time.Hour)
			require.NoError(t, h.converge())
			assert.Equal(t, idsOf(nodes), idsOf(h.byRole(controlplane.RoleNode)), "the nodes a day on")
			assert.Len(t, h.installed, 2, "the installs the block was told of")
		})
	}
}

func TestReinstall_LeavesAlone(t *testing.T) {
	current, unread := markOf(t, recordedToolsImage), errors.New("the node reports cannot be read")
	for _, tc := range []struct {
		name    string
		opts    []func(*harness)
		setup   func(h *harness)
		wantErr error
	}{
		{name: "a plane whose node reports cannot be read, failing the call", wantErr: unread, setup: func(h *harness) {
			h.plane.ReadReport = func(context.Context, time.Time) (*report.Read, error) { return nil, unread }
		}},
		{name: "a plane whose enrolment cannot be read, failing the call", wantErr: unread, setup: func(h *harness) {
			h.plane.ReadEnrolment = func(context.Context) (bool, error) { return false, unread }
		}},
		{name: "a plane that sent a node report once, long ago", opts: []func(*harness){enrolledOnce}},
		{name: "a plane that spent its enrolment token and sent no node report", opts: []func(*harness){enrolled}},
		{name: "a plane whose block reads no node report", opts: []func(*harness){func(h *harness) { h.plane.ReadReport = nil }}},
		{name: "a plane whose block reads no enrolment", opts: []func(*harness){func(h *harness) { h.plane.ReadEnrolment = nil }}},
		{name: "a plane with a worker outside Hetzner Cloud", setup: func(h *harness) { h.plane.WorkerAddresses = []string{workerAddress} }},
		{name: "a plane whose newest node was created within the grace", setup: func(h *harness) { h.now = h.now.Add(-time.Minute) }},
		{name: "a plane whose nodes run this release", setup: func(h *harness) { h.marked(current) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtFromAnEarlierRelease(t, tc.opts...)
			nodes, gateways := idsOf(h.byRole(controlplane.RoleNode)), idsOf(h.byRole(controlplane.RoleGateway))
			h.pastTheGrace()
			if tc.setup != nil {
				tc.setup(h)
			}

			err := h.converge()

			require.ErrorIs(t, err, tc.wantErr, "the call's answer")
			assert.Equal(t, nodes, idsOf(h.byRole(controlplane.RoleNode)), "the nodes")
			assert.Equal(t, gateways, idsOf(h.byRole(controlplane.RoleGateway)), "the gateways")
			assert.NotContains(t, h.network().Labels, controlplane.KeyReinstall, "the network's labels")
			assert.Empty(t, h.eventsNaming(reinstallEvent), "the events naming the plane built again")
			assert.Len(t, h.installed, 1, "the installs the block was told of")
		})
	}
}

func TestReinstall_ARecordedReinstallStopsOnceTheClusterIsHeardFromKeepingTheServersLeft(t *testing.T) {
	for name, heard := range map[string]func(*harness){
		"a node report":                           enrolledOnce,
		"its enrolment":                           enrolled,
		"a block that reads no enrolment to judge": func(h *harness) { h.plane.ReadEnrolment = nil },
	} {
		t.Run(name, func(t *testing.T) {
			h := builtFromAnEarlierRelease(t)
			h.pastTheGrace()
			for calls := 0; len(h.byRole(controlplane.RoleNode)) == len(controlplane.Locations); calls++ {
				require.Less(t, calls, 20, "no node was deleted after %d calls", calls)
				require.NoError(t, h.ensure())
			}
			left := idsOf(slices.Concat(h.byRole(controlplane.RoleNode), h.byRole(controlplane.RoleGateway)))
			heard(h)

			require.NoError(t, h.ensure())

			assert.NotContains(t, h.network().Labels, controlplane.KeyReinstall, "the network's labels once the cluster was heard from")
			assert.Equal(t, left, idsOf(slices.Concat(h.byRole(controlplane.RoleNode), h.byRole(controlplane.RoleGateway))), "the servers left")
			assert.Len(t, h.eventsNaming("stops building its servers again"), 1, "the events: %v", h.events)
		})
	}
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
