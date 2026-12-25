package controlplane_test

// The route keeper reads the Hetzner token on the control plane alone, and leaves a planned replacement of the gateways
// to move the default route itself.

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/routekeeper"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	keeperAccount     = components.AutoscalerNamespace + "/" + components.RouteKeeperName
	controllerAccount = components.AutoscalerNamespace + "/sealed-secrets-controller"
)

func releaseDocs(t *testing.T, release rollout.Release) []map[string]any {
	t.Helper()
	var docs []map[string]any
	for _, m := range release.Components {
		docs = append(docs, testutil.Documents(t, m.Bytes)...)
	}
	return docs
}

func TestRelease_TheRouteKeeperAddsItsOwnAccountAndTheControllersToTheReadersOfItsTokenAndRunsBothOnTheControlPlaneAlone(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		// held are the two accounts the cluster runs without the keeper.
		held []string
	}{
		{"a cluster that runs no Sealed Secrets controller without it", nil, nil},
		{"a cluster that hosts the platform, whose controller moves", []func(*harness){hosting}, []string{controllerAccount}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, append([]func(*harness){withReports, appsOnWorkers}, tc.opts...)...)
			plane := h.plane
			without := releaseDocs(t, h.releaseOf(plane))
			plane.RouteKeeper = true

			release := h.releaseOf(plane)

			docs := releaseDocs(t, release)
			readers := testutil.SecretReaders(t, docs, components.AutoscalerNamespace, components.AutoscalerSecret)
			before := testutil.SecretReaders(t, without, components.AutoscalerNamespace, components.AutoscalerSecret)
			added := slices.DeleteFunc([]string{keeperAccount, controllerAccount}, func(account string) bool { return slices.Contains(tc.held, account) })
			assert.ElementsMatch(t, append(before, added...), readers, "the accounts that may read the token's Secret")
			for _, account := range []string{keeperAccount, controllerAccount} {
				running := slices.DeleteFunc(testutil.Workloads(t, docs), func(w testutil.Workload) bool { return w.Account != account })
				require.Len(t, running, 1, "the workloads that run as %s", account)
				assert.True(t, testutil.RunsOnControlPlane(running[0].Spec()), "%s runs on the control plane alone", running[0])
			}
			assert.True(t, plane.SealsCloudToken(), "the plane seals the token its route keeper reads")
			assert.Contains(t, string(testutil.Manifest(t, "mitstack-node-report", release.Components).Bytes), "READ_SEALING_CERTIFICATE",
				"the node report reads the certificate the token is sealed to")
			for _, m := range release.Components {
				assert.NotContains(t, string(m.Bytes), "kind: Secret\nmetadata:\n  name: "+components.AutoscalerSecret, "%s carries the token's Secret unsealed", m.Name)
			}
		})
	}
}

// A node pulls from its gateways alone, so a gateway built before the plane sealed the token must mirror what opens it.
func TestRelease_StartsWhatSealingTheTokenAddsFromImagesTheGatewaysMirroredBefore(t *testing.T) {
	for _, tc := range []struct {
		name  string
		seals func(*controlplane.Plane)
	}{
		{"for the route keeper", func(p *controlplane.Plane) { p.RouteKeeper = true }},
		{"while a worker outside Hetzner Cloud is awaited", func(p *controlplane.Plane) { p.AwaitsWorker = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, withReports, appsOnWorkers)
			mirrored := h.mirrored(h.gatewayIn(controlplane.GatewayLocation))
			plane := h.plane
			tc.seals(&plane)

			release := h.releaseOf(plane)

			require.Contains(t, manifestNames(release.Components), "sealed-secrets")
			for _, m := range release.Components {
				images, err := m.Images()
				require.NoError(t, err)
				for _, image := range images {
					assert.Contains(t, mirrored, image.Ref(), "%s starts an image no gateway mirrors", m.Name)
				}
			}
			awaits, err := plane.GatewaysAwaitRelease(h.read())
			require.NoError(t, err)
			assert.False(t, awaits, "the gateways need replacing")
		})
	}
}

// keeperBeside is the route keeper of h's cluster, to which a gateway answers while it runs at its address and its start
// is as long ago as a report takes to read it serving.
func keeperBeside(h *harness) (*routekeeper.Keeper, *bytes.Buffer) {
	var log bytes.Buffer
	answers := func(_ context.Context, gateway netip.Addr) error {
		for _, gw := range h.byRole(controlplane.RoleGateway) {
			if gw.Status == controlplane.ServerRunning && slices.Contains(addressesOf(gw), gateway.String()) && !gw.Created.Add(h.servesAfter).After(h.now) {
				return nil
			}
		}
		return errors.New("i/o timeout")
	}
	return &routekeeper.Keeper{
		Selector: h.plane.Selector(), Gateways: controlplane.GatewayAddrs(), Answers: answers,
		Through: func(ctx context.Context, gateway netip.Addr) (routekeeper.Cloud, error) {
			return h.cloud, answers(ctx, gateway)
		},
		Hold: func(context.Context) (time.Time, error) { return time.Now().Add(time.Minute), nil },
		Now:  func() time.Time { return h.now },
		Log:  &log,
	}, &log
}

func TestPlane_AnUpgradeThatReplacesEveryGatewayMovesTheRouteItselfWhileTheRouteKeeperWatchesAndChangesNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		// stale has the keeper read the network again only once it is about to change it.
		stale bool
	}{
		{"a keeper that reads each route in time", false},
		{"a keeper that finds the gateway of the route it last read gone", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, withReports, routeKeeping, func(h *harness) { h.servesAfter = 2 * time.Minute })
			h.now = h.now.Add(h.servesAfter)
			keeper, moves := keeperBeside(h)
			if started := h.now; tc.stale {
				keeper.Now = func() time.Time { return started }
			}
			_, err := keeper.Pass(t.Context())
			require.NoError(t, err, "a pass before the upgrade")
			old := h.gatewayIDs()
			h.plane.GatewayEgressPorts = []int{80}
			failed, adopted := 0, 0

			h.upgrade(func() {
				// More passes than the keeper needs to change a route follow each call.
				for range 5 {
					if _, err := keeper.Pass(t.Context()); err != nil {
						failed++
						if strings.Contains(err.Error(), "was set to") {
							adopted++
						}
					}
				}
				h.requireRouteOnARunningGateway()
			})

			for _, id := range h.gatewayIDs() {
				assert.NotContains(t, old, id, "a gateway from before the upgrade")
			}
			assert.Equal(t, tc.stale, failed > 0, "%d passes failed", failed)
			assert.Equal(t, tc.stale, adopted > 0, "the keeper took over a route the upgrade had set %d times", adopted)
			assert.Empty(t, moves.String(), "the changes the keeper made to the route")
			_, err = keeper.Pass(t.Context())
			assert.NoError(t, err, "a pass after the upgrade")
		})
	}
}

// withoutRoute runs once, between a delete of the default route and the add that follows it.
type withoutRoute struct {
	controlplane.API
	run func()
}

func (w *withoutRoute) DeleteRoute(ctx context.Context, networkID int64, r controlplane.Route) error {
	err := w.API.DeleteRoute(ctx, networkID, r)
	if run := w.run; err == nil && run != nil {
		w.run = nil
		run()
	}
	return err
}

func TestPlane_AnUpgradeEndsWithARouteWhetherOrNotTheRouteKeeperSetsOneWhileTheUpgradeHasDeletedItsOwn(t *testing.T) {
	for _, tc := range []struct {
		name   string
		passes int
		sets   bool
	}{
		{"the upgrade adds its route within two passes", 2, false},
		{"the upgrade takes longer than three passes", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, withReports, routeKeeping, func(h *harness) { h.servesAfter = 2 * time.Minute })
			h.now = h.now.Add(h.servesAfter)
			keeper, moves := keeperBeside(h)
			passes := 0
			keeper.Now = func() time.Time { return h.now.Add(time.Duration(passes) * time.Hour) }
			gap := &withoutRoute{API: h.plane.API}
			gap.run = func() {
				require.Empty(t, h.network().Routes, "the routes between the upgrade's delete and its add")
				for passes = 1; passes <= tc.passes; passes++ {
					_, _ = keeper.Pass(t.Context())
				}
			}
			h.plane.API = gap
			h.plane.GatewayEgressPorts = []int{80}
			old := h.gatewayIDs()
			h.beginUpgrade()

			var refused error
			for calls := 0; gap.run != nil; calls++ {
				require.Less(t, calls, 400, "no call moved the route")
				refused = h.ensure()
				h.now = h.now.Add(time.Minute)
				h.cloud.Advance(h.buildTakes, h.imageTakes)
			}
			h.requireRouteOnARunningGateway()
			h.drive("the upgrade", func() bool { return len(h.plane.Problems(t.Context(), h.read())) == 0 }, h.requireRouteOnARunningGateway)

			assert.Equal(t, tc.sets, moves.Len() > 0, "what the keeper changed: %s", moves)
			assert.Equal(t, tc.sets, refused != nil, "the call that found the keeper's route in place of its own: %v", refused)
			for _, id := range h.gatewayIDs() {
				assert.NotContains(t, old, id, "a gateway from before the upgrade")
			}
		})
	}
}
