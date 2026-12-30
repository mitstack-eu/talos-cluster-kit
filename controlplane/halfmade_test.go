package controlplane_test

// An install cut off before it made every server, or before the block kept its gateway CA, is built anew once no call can
// still be making it, and never once another call went on with it.

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

const installWait = 5 * time.Minute

// installedHarness is a harness whose install has made every server, with none on the network.
func installedHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	install, _ := h.nextOfTwo("create the gateway and the builders")
	require.NoError(t, h.take(install))
	return h
}

func TestPlane_AnInstallCutOffIsLeftWhileACallMayStillMakeItAndThenBuiltAnew(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cutOff func(h *harness)
	}{
		{"before its last server", func(h *harness) {
			require.NoError(h.t, h.cloud.DeleteServer(context.Background(), h.byRole(controlplane.RoleWorkerBuilder)[0].ID))
		}},
		{"before the block kept its gateway CA", func(h *harness) { h.ca, h.plane.GatewayCA = nil, nil }},
		{"while the block keeps the gateway CA of an install before it", func(h *harness) { h.ca = h.gatewayPlane(h.t).GatewayCA }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := installedHarness(t)
			tc.cutOff(h)
			cut := h.servers()

			h.now = h.now.Add(installWait - time.Minute)
			require.NoError(t, h.converge())
			assert.Equal(t, cut, h.servers(), "the servers while a call may still make the install")

			h.now = h.now.Add(time.Minute)
			h.built()
			assert.Equal(t, 2, len(h.installed), "installs")
			for _, server := range h.servers() {
				assert.False(t, slices.ContainsFunc(cut, func(s controlplane.Server) bool { return s.ID == server.ID }), "server %d of the install cut off", server.ID)
			}
		})
	}
}

func TestPlane_AnInstallAnotherCallWentOnWithIsNotBuiltAnewAndTheCallNamesTheServerThatJoined(t *testing.T) {
	h := installedHarness(t)
	h.ca, h.plane.GatewayCA = nil, nil
	h.now = h.now.Add(installWait)
	anew, ok, err := h.next()
	require.NoError(t, err)
	require.True(t, ok, "a step")
	require.Contains(t, anew.What, "cut off", "the step that builds the install anew")
	gateway := h.gatewayIn(controlplane.GatewayLocation)
	require.NoError(t, h.cloud.AttachServerToNetwork(context.Background(), gateway.ID, h.network().ID, controlplane.GatewayAddress))
	joined := h.servers()

	err = h.take(anew)

	assert.ErrorContains(t, err, fmt.Sprintf("server %d", gateway.ID), "the server that joined")
	assert.Equal(t, joined, h.servers(), "the servers of the install")
}

func TestPlane_AnInstallWhoseGatewayCarriesNoMarkIsNeverBuiltAnew(t *testing.T) {
	h := installedHarness(t)
	for _, gw := range h.byRole(controlplane.RoleGateway) {
		delete(gw.Labels, controlplane.KeyMadeBy)
		require.NoError(t, h.cloud.SetServerLabels(context.Background(), gw.ID, gw.Labels))
	}
	require.NoError(t, h.cloud.DeleteServer(context.Background(), h.byRole(controlplane.RoleBuilder)[0].ID))
	gateways := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
	h.now = h.now.Add(time.Hour)

	err := h.converge()

	assert.Equal(t, "cluster-secrets-lost", refusalClass(t, err))
	assert.Equal(t, gateways, controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID), "the gateways")
}
