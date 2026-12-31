package controlplane_test

// The route keeper reads the Hetzner token on the control plane alone, and moves the default route off a gateway to be
// replaced where the plane can ask it to.

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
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
			var set, kept []controlplane.Route
			h.cloud.BeforeAddRoute = func(wanted controlplane.Route) {
				set = []controlplane.Route{{Destination: controlplane.DefaultRoute, Gateway: tc.others(from, wanted.Gateway)}}
				require.NoError(t, h.cloud.AddRoute(t.Context(), h.network().ID, set[0]))
				h.cloud.UnlistedRoutes = tc.unlisted > 0
			}
			h.plane.GatewayEgressPorts = []int{80}

			h.upgrade(func() {
				unlisted := h.cloud.UnlistedRoutes
				h.cloud.UnlistedRoutes = false
				h.requireRouteOnARunningGateway()
				if set != nil && kept == nil {
					kept = h.network().Routes
				}
				if unlisted {
					require.Equal(t, set, h.network().Routes, "the routes while Hetzner lists none")
					h.cloud.UnlistedRoutes = tc.unlisted > 0
					tc.unlisted--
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
			h.cloud.BeforeAddRoute = func(controlplane.Route) {
				require.Empty(t, h.network().Routes, "the routes between the upgrade's delete and its add")
				for passes = 1; passes <= tc.passes; passes++ {
					_, _ = keeper.Pass(t.Context())
				}
			}
			h.plane.GatewayEgressPorts = []int{80}
			old := h.gatewayIDs()

			h.upgrade(h.requireRouteOnARunningGateway)

			assert.Nil(t, h.cloud.BeforeAddRoute, "the upgrade moved the route")
			assert.Equal(t, tc.sets, moves.Len() > 0, "what the keeper changed: %s", moves)
			assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
		})
	}
}

// behindTheRoute is Hetzner as called from the cluster whose default route is its only way out, so a call that deletes
// that route hangs until a pass of the cluster's route keeper set another.
type behindTheRoute struct {
	controlplane.API
	h    *harness
	pass func()
}

func (b behindTheRoute) DeleteRoute(ctx context.Context, networkID int64, r controlplane.Route) error {
	if err := b.API.DeleteRoute(ctx, networkID, r); err != nil {
		return err
	}
	for range 10 {
		if _, ok := controlplane.DefaultRouteOf(b.h.network()); ok {
			return nil
		}
		b.pass()
	}
	return context.DeadlineExceeded
}

// keptCluster is a cluster whose reports list its route keepers' pods, with one keeper that reaches each gateway no
// applied policy denies it, and the pass that keeper makes far enough after its last to read the network again.
func keptCluster(t *testing.T) (h *harness, c *cluster, keeper *routekeeper.Keeper, pass func(), moves *bytes.Buffer) {
	t.Helper()
	h, c = withCluster(t, routeKeeping)
	c.keepers = "running"
	h.now = h.now.Add(reportEvery)
	keeper, moves = keeperBeside(h)
	reaches, passes := keeper.Answers, 0
	keeper.Answers = func(ctx context.Context, gateway netip.Addr) error {
		if c.denies(gateway.String()) {
			return errors.New("i/o timeout")
		}
		return reaches(ctx, gateway)
	}
	keeper.Now = func() time.Time { return h.now.Add(time.Duration(passes) * 3 * time.Minute) }
	return h, c, keeper, func() { passes++; _, _ = keeper.Pass(t.Context()) }, moves
}

// commitsUntil calls the upgraded plane until it wrote a file to the cluster repository.
func (h *harness) commitsUntil(c *cluster) {
	h.t.Helper()
	h.beginUpgrade()
	for range 30 {
		if len(c.commits) > 0 {
			return
		}
		h.pass(1, func() {})
	}
	require.NotEmpty(h.t, c.commits, "the files the plane wrote to the cluster repository")
}

// keepersHave is how long the route keepers have to move the route.
const keepersHave = 20 * time.Minute

// untilRefused calls the plane each minute until it refuses since the keepers did not move the route, and returns that
// refusal and how long the calls took.
func (h *harness) untilRefused(each func()) (*controlplane.Refusal, time.Duration) {
	h.t.Helper()
	began := h.now
	err := h.ensure()
	for err == nil && h.now.Sub(began) < 2*time.Hour {
		each()
		h.now = h.now.Add(time.Minute)
		err = h.ensure()
	}
	var refused *controlplane.Refusal
	require.ErrorAs(h.t, err, &refused, "the call that ends the wait")
	require.Equal(h.t, "route-not-moved", refused.Class)
	return refused, h.now.Sub(began)
}

func TestPlane_TheRouteKeeperMovesTheRouteOffEachGatewayToBeReplacedSoTheOperatorNeedsNoWayOutOfItsOwn(t *testing.T) {
	behind := func(h *harness, _ *routekeeper.Keeper, pass func()) { h.plane.API = behindTheRoute{h.cloud, h, pass} }
	upgrade := func(h *harness, check func()) {
		h.plane.GatewayEgressPorts = []int{80}
		h.upgrade(check)
	}
	for _, tc := range []struct {
		name    string
		arrange func(h *harness, keeper *routekeeper.Keeper, pass func())
		replace func(h *harness, check func())
	}{
		{"an upgrade by an operator behind the route it moves", behind, upgrade},
		{"an upgrade by an operator outside the cluster", func(*harness, *routekeeper.Keeper, func()) {}, upgrade},
		{"an upgrade beside a keeper that tries the gateways in another order", func(h *harness, keeper *routekeeper.Keeper, pass func()) {
			behind(h, keeper, pass)
			slices.Reverse(keeper.Gateways)
		}, upgrade},
		{"the renewal of the gateways' certificates by an operator behind the route", behind, func(h *harness, check func()) {
			h.reachRenewal()
			h.renew(check)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, c, keeper, pass, moves := keptCluster(t)
			tc.arrange(h, keeper, pass)
			old, labels, files, from := h.gatewayIDs(), h.network().Labels, c.argo.Files(), len(h.events)

			tc.replace(h, func() {
				for range 5 {
					pass()
				}
				h.requireRouteOnARunningGateway()
			})

			assert.Empty(t, h.stillStanding(old), "the gateways from before")
			assert.NotEmpty(t, moves.String(), "the routes the keeper moved")
			assert.NotContains(t, strings.Join(h.events[from:], "\n"), "default route", "the route changes the operator made")
			assert.Equal(t, files, c.argo.Files(), "the cluster repository's files once every gateway is replaced")
			assert.Equal(t, labels, h.network().Labels, "the network's labels once every gateway is replaced")
		})
	}
}

func TestPlane_AnUpgradeWhoseRouteKeepersDoNotMoveTheRouteRefusesAtADeadlineWithTheRouteInPlaceAndGoesOnOnceTheyDo(t *testing.T) {
	for name, state := range map[string]string{"keepers that run": "running", "keepers that do not run": "waiting"} {
		t.Run(name, func(t *testing.T) {
			h, c, _, pass, _ := keptCluster(t)
			c.keepers = state
			old, route := h.gatewayIDs(), h.network().Routes
			h.plane.GatewayEgressPorts = []int{80}
			h.commitsUntil(c)
			gateway := "gateway " + strconv.FormatInt(h.gatewayIn("fsn1").ID, 10) + " in fsn1"

			refused, waited := h.untilRefused(func() {
				assert.Contains(t, h.problems(), "waits for the cluster's route keepers to move the default route off "+gateway)
			})

			assert.Contains(t, refused.Message, gateway)
			assert.Contains(t, refused.Message, "send the upgrade again")
			assert.Contains(t, refused.Message, "the keepers do not use that gateway while it does")
			assert.InDelta(t, keepersHave, waited, float64(time.Minute), "how long the upgrade waited")
			assert.Equal(t, old, h.gatewayIDs(), "the gateways")
			assert.Equal(t, route, h.network().Routes, "the network's routes")
			assert.Len(t, c.commits, 1, "the plane's commits: %v", c.commits)

			for range 5 {
				pass()
			}
			h.drive("the upgrade", func() bool { return h.problems() == "" }, func() {
				for range 5 {
					pass()
				}
				h.requireRouteOnARunningGateway()
			})
			assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
		})
	}
}

func TestPlane_AnUpgradeRefusesAtTheSameDeadlineWhenItsCallerNeverListsThePolicyItCommitted(t *testing.T) {
	h, c, _, _, _ := keptCluster(t)
	h.plane.Removals.Held = func(ctx context.Context) ([]string, error) {
		files, err := c.Held(ctx)
		return slices.DeleteFunc(files, func(path string) bool { return strings.HasPrefix(path, "cluster/route-keeper-leaves-") }), err
	}
	h.plane.GatewayEgressPorts = []int{80}
	h.commitsUntil(c)

	_, waited := h.untilRefused(func() {})

	assert.InDelta(t, keepersHave, waited, float64(time.Minute), "how long the upgrade waited")
}

func TestPlane_AnUpgradeAfterARefusalGivesTheRouteKeepersTheirWholeTimeAgain(t *testing.T) {
	refusedUpgrade := func(h *harness, c *cluster) {
		h.plane.GatewayEgressPorts = []int{80}
		h.commitsUntil(c)
		h.untilRefused(func() {})
	}
	for _, tc := range []struct {
		name     string
		refuse   func(h *harness, c *cluster)
		again    func(h *harness)
		dayLater bool
	}{
		{"the same upgrade sent again", refusedUpgrade, (*harness).beginUpgrade, true},
		{"an upgrade to another list", refusedUpgrade, func(h *harness) {
			h.plane.GatewayEgressPorts = []int{25, 80}
			h.beginUpgrade()
		}, true},
		{"an upgrade after a renewal kept the gateway", func(h *harness, _ *cluster) {
			h.reachRenewal()
			h.drive("the renewal of the others", func() bool { return h.renewedIn("nbg1", "hel1") }, func() {})
		}, func(h *harness) {
			h.plane.GatewayEgressPorts = []int{80}
			h.beginUpgrade()
		}, true},
		{"a caller that keeps asking", refusedUpgrade, func(*harness) {}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, c, _, pass, _ := keptCluster(t)
			labels, files := h.network().Labels, c.argo.Files()
			tc.refuse(h, c)
			old, route := h.gatewayIDs(), h.network().Routes

			for range 2 {
				if tc.dayLater {
					h.now = h.now.Add(24 * time.Hour)
				}
				tc.again(h)
				_, waited := h.untilRefused(func() { assert.Equal(t, route, h.network().Routes, "the network's routes") })
				assert.Equal(t, keepersHave, waited, "how long the upgrade waited")
				assert.Equal(t, old, h.gatewayIDs(), "the gateways")
			}

			tc.again(h)
			h.drive("the upgrade", func() bool { return h.problems() == "" }, func() {
				for range 5 {
					pass()
				}
				h.requireRouteOnARunningGateway()
			})
			assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
			assert.Equal(t, files, c.argo.Files(), "the cluster repository's files")
			assert.Equal(t, labels, h.network().Labels, "the network's labels")
		})
	}
}

func TestPlane_ARefusalWhoseRecordFailsStillRefusesAndSaysSo(t *testing.T) {
	h, c, _, _, _ := keptCluster(t)
	h.plane.GatewayEgressPorts = []int{80}
	h.commitsUntil(c)
	h.now = h.now.Add(keepersHave)
	h.cloud.FailLabelsHolding = map[string]error{controlplane.KeyRouteLeaves: errors.New("Hetzner answers 503")}

	for range 2 {
		_, waited := h.untilRefused(func() {})
		assert.Zero(t, waited, "how long a call after the wait takes to refuse")
	}

	assert.Contains(t, strings.Join(h.events, "\n"), "Hetzner answers 503")
	_, waited := h.untilRefused(func() {})
	assert.Equal(t, keepersHave, waited, "how long the upgrade waited once the record was written")
}

func TestPlane_AnUpgradeAfterTheRouteMovedWhileAReleaseThatKnowsNoPolicyRanTakesThePolicyOutAndGoesOn(t *testing.T) {
	for name, stamp := range map[string]string{"after a refusal": "", "after a wait that ended without one": "_1700000000"} {
		t.Run(name, func(t *testing.T) {
			h, c, _, pass, _ := keptCluster(t)
			old, labels, files := h.gatewayIDs(), h.network().Labels, c.argo.Files()
			h.plane.GatewayEgressPorts = []int{80}
			h.commitsUntil(c)
			h.pass(int(reportEvery/time.Minute), func() {})
			h.labelNetwork("10.0.0.2"+stamp, controlplane.KeyRouteLeaves)
			for range 5 {
				pass()
			}
			require.NotEqual(t, controlplane.GatewayAddress, h.network().Routes[0].Gateway, "the gateway the keepers moved the route to")
			require.NotEqual(t, files, c.argo.Files(), "the files with the policy the older release left")
			h.now = h.now.Add(24 * time.Hour)

			h.plane.GatewayEgressPorts = []int{25, 80}
			h.upgrade(func() {
				for range 5 {
					pass()
				}
				h.requireRouteOnARunningGateway()
			})

			assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
			assert.Equal(t, files, c.argo.Files(), "the cluster repository's files")
			assert.Equal(t, labels, h.network().Labels, "the network's labels")
		})
	}
}

func TestPlane_AnUpgradeWhoseRouteKeepersTakeTheirWholeTimeAndWhoseReplacementsServeAtTheLastReportEndsWithinGatewayUpgradeBound(t *testing.T) {
	h, _, _, pass, _ := keptCluster(t)
	h.servesAfter = gateway.Deadline - reportEvery
	h.now = h.now.Add(h.servesAfter)
	h.plane.GatewayEgressPorts = []int{80}
	old, began, asked := h.gatewayIDs(), h.now, h.now

	h.upgrade(func() {
		if _, keptOff := h.network().Labels[controlplane.KeyRouteLeaves]; !keptOff {
			asked = h.now
		}
		if h.now.Sub(asked) < keepersHave-time.Minute {
			return
		}
		for range 5 {
			pass()
		}
	})

	assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
	assert.LessOrEqual(t, h.now.Sub(began), controlplane.GatewayUpgradeBound, "how long the upgrade took")
	assert.Equal(t, 5*time.Hour+16*time.Minute, controlplane.GatewayUpgradeBound)
}

func TestPlane_AnUpgradeWhosePolicyCouldNotBeCommittedForLongerThanTheDeadlineGoesOnOnceItCan(t *testing.T) {
	h, _, _, pass, _ := keptCluster(t)
	commit, until := h.plane.Removals.Commit, h.now.Add(24*time.Hour)
	h.plane.Removals.Commit = func(ctx context.Context, path string, content []byte) error {
		if h.now.Before(until) {
			return errors.New("the repository's host answers 503")
		}
		return commit(ctx, path, content)
	}
	h.plane.GatewayEgressPorts = []int{80}
	h.beginUpgrade()
	for h.ensure() == nil && h.now.Before(until) {
		h.now = h.now.Add(time.Minute)
	}
	until = h.now.Add(6 * reportEvery)
	for h.now.Before(until) {
		assert.ErrorContains(t, h.ensure(), "answers 503")
		h.now = h.now.Add(time.Minute)
	}

	h.drive("the upgrade", func() bool { return h.problems() == "" }, pass)
}

func TestPlane_ARenewalWhoseRouteKeepersDoNotMoveTheRouteRenewsTheOthersAndLeavesTheClusterWithoutAProblem(t *testing.T) {
	h, _, _, pass, _ := keptCluster(t)
	routed := h.gatewayIn("fsn1").ID
	h.reachRenewal()

	h.drive("the renewal of the others", func() bool { return h.renewedIn("nbg1", "hel1") }, h.requireRouteOnARunningGateway)

	assert.Equal(t, routed, h.gatewayIn("fsn1").ID, "the gateway the route goes via")
	assert.Contains(t, strings.Join(h.events, "\n"), "the cluster's route keepers did not move it within 20m0s")
	assert.NotContains(t, strings.Join(h.events, "\n"), "send the upgrade again")
	h.pass(120, func() { assert.Empty(t, h.problems(), "the problems of a cluster that serves") })

	h.renew(pass)
}

func TestPlane_AGatewayThatNeedsNoReplacementAnyMoreIsGivenBackToTheRouteKeepers(t *testing.T) {
	h, c, _, _, _ := keptCluster(t)
	old, labels, files := h.gatewayIDs(), h.network().Labels, c.argo.Files()
	h.plane.GatewayEgressPorts = []int{80}
	h.commitsUntil(c)

	h.plane.GatewayEgressPorts = nil
	h.pass(10, func() {})

	left := h.network().Labels
	delete(left, controlplane.KeyGatewayUpgrade)
	assert.Equal(t, files, c.argo.Files(), "the cluster repository's files")
	assert.Equal(t, labels, left, "the network's labels beside the mark of the upgrade that was given up")
	assert.Equal(t, old, h.gatewayIDs(), "the gateways")
	assert.Empty(t, h.problems())
}

func TestPlane_ARouteMissingWhileAGatewayIsToBeReplacedGoesBackToThatGatewayOnlyWhenNoOtherServes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failing []string
		back    bool
	}{
		{"the others serve", nil, false},
		{"no other serves", []string{controlplane.GatewayAddresses["nbg1"], controlplane.GatewayAddresses["hel1"]}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, c, _, _, _ := keptCluster(t)
			h.plane.GatewayEgressPorts = []int{80}
			h.commitsUntil(c)
			network := h.network()
			require.NoError(t, h.cloud.DeleteRoute(t.Context(), network.ID, network.Routes[0]))
			h.failing = tc.failing
			h.now = h.now.Add(reportEvery)

			require.NoError(t, h.ensure())

			h.requireRouteOnARunningGateway()
			assert.Equal(t, tc.back, h.network().Routes[0] == network.Routes[0], "whether the route the plane set goes via the gateway to be replaced")
		})
	}
}

func TestPlane_AnUpgradeOfAClusterWithoutRouteKeepersMovesTheRouteItself(t *testing.T) {
	h, c, _, _, _ := keptCluster(t)
	c.keepers = ""
	old := h.gatewayIDs()
	h.plane.GatewayEgressPorts = []int{80}

	h.upgrade(h.requireRouteOnARunningGateway)

	assert.Empty(t, h.stillStanding(old), "the gateways from before the upgrade")
	assert.Empty(t, c.commits, "the files the plane wrote to the cluster repository")
}
