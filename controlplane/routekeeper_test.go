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
			for _, secret := range testutil.Kind(docs, "Secret") {
				assert.NotEqual(t, components.AutoscalerSecret, testutil.Field(t, secret, "metadata", "name"), "the token's Secret, unsealed")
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

			assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
			assert.Equal(t, tc.stale, failed > 0, "%d passes failed", failed)
			assert.Equal(t, tc.stale, adopted > 0, "the keeper took over a route the upgrade had set %d times", adopted)
			assert.Empty(t, moves.String(), "the changes the keeper made to the route")
			_, err = keeper.Pass(t.Context())
			assert.NoError(t, err, "a pass after the upgrade")
		})
	}
}

// withoutRoute runs run once, after a delete of the default route and before the add of the one via wanted, and lists no
// route while unlisted.
type withoutRoute struct {
	controlplane.API
	run      func(wanted string)
	unlisted bool
}

func (w *withoutRoute) ListNetworks(ctx context.Context, selector string) ([]controlplane.Network, error) {
	networks, err := w.API.ListNetworks(ctx, selector)
	for i := range networks {
		if w.unlisted {
			networks[i].Routes = nil
		}
	}
	return networks, err
}

func (w *withoutRoute) AddRoute(ctx context.Context, networkID int64, r controlplane.Route) error {
	if run := w.run; run != nil {
		w.run = nil
		run(r.Gateway)
	}
	return w.API.AddRoute(ctx, networkID, r)
}

func TestPlane_AnUpgradeGoesOnFromTheRouteAnotherCallerSetBeforeItsOwnAddAndDeletesNoGatewayThatRouteGoesVia(t *testing.T) {
	for name, tc := range map[string]struct {
		// others is the gateway of the other caller's route, by the one the upgrade moves it off and the one it wants.
		others func(from, wanted string) string
		// unlisted is how many more calls end before Hetzner lists that route, whose add it still runs.
		unlisted int
		says     string
	}{
		"via the gateway the upgrade wants":        {func(_, wanted string) string { return wanted }, 0, "routed the network's default route via gateway"},
		"via the gateway the upgrade will replace": {func(from, _ string) string { return from }, 0, "left the network's default route via 10.0.0.2, which another caller set"},
		"via the gateway the upgrade will replace, which Hetzner lists two calls later": {func(from, _ string) string { return from }, 2,
			"left the network's default route to another caller, since another default route stands at Hetzner, which lists none yet"},
	} {
		t.Run(name, func(t *testing.T) {
			h := builtHarness(t, withReports)
			old, from := h.gatewayIDs(), h.network().Routes[0].Gateway
			gap := &withoutRoute{API: h.plane.API}
			var set, kept []controlplane.Route
			gap.run = func(wanted string) {
				set = []controlplane.Route{{Destination: controlplane.DefaultRoute, Gateway: tc.others(from, wanted)}}
				require.NoError(t, h.cloud.AddRoute(t.Context(), h.network().ID, set[0]))
				gap.unlisted = tc.unlisted > 0
			}
			h.plane.API, h.plane.GatewayEgressPorts = gap, []int{80}

			h.upgrade(func() {
				h.requireRouteOnARunningGateway()
				if gap.unlisted {
					require.Equal(t, set, h.network().Routes, "the routes while Hetzner lists none")
					gap.unlisted = tc.unlisted > 0
					tc.unlisted--
				}
				if set != nil && kept == nil {
					kept = h.network().Routes
				}
			})

			require.NotNil(t, set, "the upgrade moved the route")
			assert.Equal(t, set, kept, "the routes as the call whose add Hetzner refused ended")
			assert.Contains(t, strings.Join(h.events, "\n"), tc.says)
			assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
		})
	}
}

func TestPlane_AnUpgradeEndsWithARouteAndNoFailedCallWhetherOrNotTheRouteKeeperSetsOneWhileTheUpgradeHasDeletedItsOwn(t *testing.T) {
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
			gap.run = func(string) {
				require.Empty(t, h.network().Routes, "the routes between the upgrade's delete and its add")
				for passes = 1; passes <= tc.passes; passes++ {
					_, _ = keeper.Pass(t.Context())
				}
			}
			h.plane.API, h.plane.GatewayEgressPorts = gap, []int{80}
			old := h.gatewayIDs()

			h.upgrade(h.requireRouteOnARunningGateway)

			assert.Nil(t, gap.run, "the upgrade moved the route")
			assert.Equal(t, tc.sets, moves.Len() > 0, "what the keeper changed: %s", moves)
			assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
		})
	}
}
