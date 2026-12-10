package controlplane_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// staleOnlyGateway is a plane in one location reading each standby, and its only gateway, built by the release before.
func staleOnlyGateway(t *testing.T) (*harness, controlplane.Server) {
	t.Helper()
	controlplane.SwapToolsImage(t, earlierToolsImage)
	h := newHarness(t, sequential, probingStandbys)
	h.built()
	old := h.gatewayIn(controlplane.GatewayLocation)
	controlplane.SwapToolsImage(t, recordedToolsImage)
	h.images = []report.ImageRef{{Image: earlierToolsImage, Digest: earlierRelease}}
	return h, old
}

// beginUpgrade sends the upgrade's own call and leaves the plane to the calls after it.
func (h *harness) beginUpgrade() {
	h.t.Helper()
	h.plane.Upgrading = true
	require.NoError(h.t, h.ensure())
	h.plane.Upgrading = false
}

// requireTheRoutedAddressHeld holds the network to its one default route via the gateway address, held by a running
// gateway, so the node reports, which reach the platform through it, never stop.
func (h *harness) requireTheRoutedAddressHeld() {
	h.t.Helper()
	routes := h.network().Routes
	require.Len(h.t, routes, 1, "the network's routes")
	require.Equal(h.t, controlplane.GatewayAddress, routes[0].Gateway, "the gateway the default route names")
	require.True(h.t, h.reportsStopAt.IsZero(), "no running gateway held %s since %s", controlplane.GatewayAddress, h.reportsStopAt)
}

func (h *harness) gatewaysIn(loc string) []controlplane.Server {
	return controlplane.ServersIn(h.byRole(controlplane.RoleGateway), loc)
}

// successorOf is the gateway that names old as the one it succeeds, found false while none does.
func (h *harness) successorOf(old controlplane.Server) (controlplane.Server, bool) {
	for _, gw := range h.gatewaysIn(old.Location) {
		if gw.Labels[controlplane.KeyGatewaySucceeds] == strconv.FormatInt(old.ID, 10) {
			return gw, true
		}
	}
	return controlplane.Server{}, false
}

func TestPlane_AnUpgradeOntoAnotherToolsImageOfAPlaneInOneLocationWhoseReportReadsTheStandbySucceedsItsGatewayKeepingTheRoutedAddressServedAndNamesNoOutage(t *testing.T) {
	h, old := staleOnlyGateway(t)
	from := len(h.events)

	h.upgrade(h.requireTheRoutedAddressHeld)

	deleted := h.deletedGateways(from)
	require.Len(t, deleted, 1, "gateways deleted")
	assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, succeeded by gateway ", old.ID)), "the deletion: %s", deleted[0])
	assert.NotContains(t, deleted[0], "outage", "the deletion of a gateway whose successor holds its address")
	assert.NotContains(t, h.network().Labels, controlplane.KeyGatewayUpgrade, "the network's labels once the upgrade ends")
}

func TestPlane_AnUpgradeOfAPlaneInOneLocationBuildsTheSuccessorAtAStandbyAddressAndMovesTheRoutedAddressOnlyOnceAReportReadsItServingThere(t *testing.T) {
	h, old := staleOnlyGateway(t)
	standby := controlplane.GatewayStandbys[0]
	h.failing = []string{standby}
	h.beginUpgrade()
	h.drive("the successor's build", func() bool {
		successor, ok := h.successorOf(old)
		return ok && successor.Status == controlplane.ServerRunning
	}, func() {})

	network := h.network()
	built, _ := h.successorOf(old)
	assert.Equal(t, standby, built.PrivateIPs[network.ID], "the successor's private address")
	assert.Empty(t, built.AliasIPs[network.ID], "the successor's alias addresses while no report reads it serving")
	succeeded := slices.IndexFunc(h.gatewaysIn(controlplane.GatewayLocation), func(gw controlplane.Server) bool { return gw.ID == old.ID })
	require.GreaterOrEqual(t, succeeded, 0, "the gateway the successor succeeds is gone while no report reads it serving")
	assert.Equal(t, controlplane.GatewayAddress, h.gatewaysIn(controlplane.GatewayLocation)[succeeded].PrivateIPs[network.ID],
		"the address of the gateway the successor succeeds, meanwhile")
	assert.Equal(t, network.Labels[controlplane.KeyGatewayUpgrade], built.Labels[controlplane.KeyGatewayList], "the successor's list")
	assert.NotEqual(t, old.Name, built.Name, "the successor's name beside the gateway it succeeds")

	h.failing = nil
	h.drive("the succession", func() bool { return len(h.plane.Problems(context.Background(), h.read())) == 0 }, h.requireTheRoutedAddressHeld)

	gateways := h.gatewaysIn(controlplane.GatewayLocation)
	require.Len(t, gateways, 1, "the gateways in fsn1 once the succession ends")
	assert.Equal(t, built.ID, gateways[0].ID, "the gateway in fsn1")
	assert.Equal(t, standby, gateways[0].PrivateIPs[network.ID], "the successor's private address")
	assert.Equal(t, []string{controlplane.GatewayAddress}, gateways[0].AliasIPs[network.ID], "the successor's alias addresses")
}

func TestPlane_ASuccessorNoReportReadsServingByItsDeadlineIsDeletedAndTheGatewayItWouldSucceedKeepsTheRoutedAddress(t *testing.T) {
	h, old := staleOnlyGateway(t)
	h.failing = []string{controlplane.GatewayStandbys[0]}
	h.beginUpgrade()
	var built controlplane.Server
	from := len(h.events)

	var deletedAt time.Time
	h.drive("the successor's deadline", func() bool {
		if successor, ok := h.successorOf(old); ok && built.ID == 0 {
			built = successor
		}
		deletedAt = h.now
		return built.ID != 0 && len(h.deletedGateways(from)) > 0
	}, h.requireTheRoutedAddressHeld)

	deleted := h.deletedGateways(from)
	require.Len(t, deleted, 1, "gateways deleted")
	assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, ", built.ID)), "the deletion: %s", deleted[0])
	assert.Contains(t, deleted[0], fmt.Sprintf("gateway %d keeps serving at %s", old.ID, controlplane.GatewayAddress), "the deletion")
	assert.False(t, deletedAt.Before(built.Created.Add(gateway.Deadline)), "the successor was deleted at %s, before its deadline", deletedAt)
	kept := slices.IndexFunc(h.gatewaysIn(controlplane.GatewayLocation), func(gw controlplane.Server) bool { return gw.ID == old.ID })
	require.GreaterOrEqual(t, kept, 0, "the gateway the successor would have succeeded is gone")
	assert.Equal(t, controlplane.GatewayAddress, h.gatewaysIn(controlplane.GatewayLocation)[kept].PrivateIPs[h.network().ID],
		"the address of the gateway the successor would have succeeded")
}

func TestPlane_ASuccessorWhoseAliasFailsAfterTheGatewayWasDetachedTakesTheRoutedAddressOnTheNextCall(t *testing.T) {
	h, old := staleOnlyGateway(t)
	h.failing = []string{controlplane.GatewayStandbys[0]}
	h.beginUpgrade()
	h.drive("the successor's build", func() bool {
		successor, ok := h.successorOf(old)
		return ok && successor.Status == controlplane.ServerRunning
	}, func() {})
	built, _ := h.successorOf(old)
	h.failing = nil
	h.cloud.HoldNext[controlplane.RoleGateway] = cloudtest.ChangeAliasIPsCommand
	var err error
	for range 50 {
		if err = h.converge(); err != nil || slices.Contains(h.cloud.ActionsSent(built.ID), cloudtest.ChangeAliasIPsCommand) {
			break
		}
		h.now = h.now.Add(time.Minute)
	}
	require.ErrorIs(t, err, context.DeadlineExceeded, "the call whose alias change outlived it")
	h.cloud.FailAction(built.ID)

	h.drive("the recovery", func() bool { return len(h.plane.Problems(context.Background(), h.read())) == 0 }, func() {})

	gateways := h.gatewaysIn(controlplane.GatewayLocation)
	require.Len(t, gateways, 1, "the gateways in fsn1 once the succession ends")
	assert.Equal(t, built.ID, gateways[0].ID, "the gateway in fsn1")
	assert.Equal(t, []string{controlplane.GatewayAddress}, gateways[0].AliasIPs[h.network().ID], "the successor's alias addresses")
}

func TestPlane_AnUpgradeOfAPlaneInThreeLocationsWhoseReportsReadTheStandbysReplacesEachGatewayAtItsOwnAddressWithNoSuccessor(t *testing.T) {
	h := newHarness(t, withReports, func(h *harness) { h.probesStandbys = true })
	h.built()
	old := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
	h.relabelGateways("an-earlier-list")

	h.upgrade(func() {})

	network := h.network()
	for _, loc := range controlplane.Locations {
		gw := h.gatewayIn(loc)
		assert.NotContains(t, old, gw.ID, "the gateway in %s was not replaced", loc)
		assert.Equal(t, controlplane.GatewayAddresses[loc], gw.PrivateIPs[network.ID], "the replacement's address in %s", loc)
		assert.Empty(t, gw.AliasIPs[network.ID], "the replacement's alias addresses in %s", loc)
		assert.NotContains(t, gw.Labels, controlplane.KeyGatewaySucceeds, "the replacement's labels in %s", loc)
	}
}

func TestPlane_AnUpgradeOfASuccessorBuildsTheNextAtTheOtherStandbyAddressAndTakesTheRoutedAddressOffItsAliases(t *testing.T) {
	h, _ := staleOnlyGateway(t)
	h.upgrade(func() {})
	first := h.gatewayIn(controlplane.GatewayLocation)
	network := h.network()
	require.Equal(t, controlplane.GatewayStandbys[0], first.PrivateIPs[network.ID], "the first successor's private address")
	h.relabelGateways("a-second-earlier-list")
	from := len(h.events)

	h.upgrade(h.requireTheRoutedAddressHeld)

	second := h.gatewayIn(controlplane.GatewayLocation)
	assert.Equal(t, controlplane.GatewayStandbys[1], second.PrivateIPs[network.ID], "the second successor's private address")
	assert.Equal(t, []string{controlplane.GatewayAddress}, second.AliasIPs[network.ID], "the second successor's alias addresses")
	deleted := h.deletedGateways(from)
	require.Len(t, deleted, 1, "gateways deleted")
	assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, ", first.ID)), "the deletion: %s", deleted[0])
}

func TestPlane_RenewsTheOnlyGatewayOfAPlaneInOneLocationWhoseReportReadsTheStandbyInPlaceNamingNoOutage(t *testing.T) {
	h := newHarness(t, probingStandbys)
	h.built()
	old := h.gatewayIn(controlplane.GatewayLocation)
	h.reachRenewal()
	from := len(h.events)

	h.drive("the renewal", func() bool { return h.renewedIn(controlplane.GatewayLocation) }, h.requireTheRoutedAddressHeld)

	renewed := h.gatewayIn(controlplane.GatewayLocation)
	assert.Equal(t, []string{controlplane.GatewayAddress}, renewed.AliasIPs[h.network().ID], "the renewed gateway's alias addresses")
	deleted := h.deletedGateways(from)
	require.Len(t, deleted, 1, "gateways deleted")
	assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, ", old.ID)), "the deletion: %s", deleted[0])
	assert.NotContains(t, deleted[0], "outage", "the deletion of a gateway whose successor holds its address")
}

func TestPlane_ReplacesTheFailedOnlyGatewayOfAPlaneInOneLocationNamingTheOutageEvenWhenItsReportReadsTheStandby(t *testing.T) {
	h := newHarness(t, probingStandbys)
	h.built()
	failed, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)

	gatewayFailures[0].fail(h, failed)
	require.NoError(t, h.advance(2*time.Hour, func() bool {
		_, succeeded := h.successorOf(failed)
		require.False(t, succeeded, "a successor stands beside the failed gateway")
		if !slices.Contains(h.gatewayIDs(), failed.ID) {
			h.failing = nil
		}
		return h.servesInPlaceOf(failed)
	}))

	deleted := h.deletedGateways(from)
	require.Len(t, deleted, 1, "gateways deleted")
	assert.Contains(t, deleted[0], outage, "the deletion names the outage and its bound")
}

func TestState_ReadsAGatewayAndItsSuccessorAsTheLocationsGatewayWhicheverHoldsTheRoutedAddressAndNoDuplicate(t *testing.T) {
	const network = 3
	role := map[string]string{controlplane.KeyRole: string(controlplane.RoleGateway)}
	old := controlplane.Server{ID: 7, Location: "fsn1", Labels: role, PrivateIPs: map[int64]string{network: controlplane.GatewayAddress}}
	successor := controlplane.Server{ID: 8, Location: "fsn1",
		Labels:     map[string]string{controlplane.KeyRole: string(controlplane.RoleGateway), controlplane.KeyGatewaySucceeds: "7"},
		PrivateIPs: map[int64]string{network: controlplane.GatewayStandbys[0]}}
	moved, released, stranger := successor, old, successor
	moved.AliasIPs = map[int64][]string{network: {controlplane.GatewayAddress}}
	released.PrivateIPs = map[int64]string{}
	stranger.Labels = role

	for name, tc := range map[string]struct {
		gateways []controlplane.Server
		want     int64
	}{
		"before the address moves":         {[]controlplane.Server{old, successor}, old.ID},
		"once the successor holds it":      {[]controlplane.Server{released, moved}, successor.ID},
		"a second gateway succeeding none": {[]controlplane.Server{old, stranger}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			st := controlplane.State{
				Networks: []controlplane.Network{{ID: network}},
				Servers:  map[controlplane.Role][]controlplane.Server{controlplane.RoleGateway: tc.gateways},
			}

			gw, ok := st.GatewayIn("fsn1")

			assert.Equal(t, tc.want, gw.ID, "the gateway in fsn1")
			assert.Equal(t, tc.want != 0, ok, "whether fsn1 has its gateway")
			assert.Equal(t, tc.want == 0, len(st.Duplicates()) > 0, "duplicates: %v", st.Duplicates())
		})
	}
}
