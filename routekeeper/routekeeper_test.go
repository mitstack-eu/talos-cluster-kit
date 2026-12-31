// The route keeper moves a cluster's default route off a gateway that passes no call on to Hetzner's Cloud API.
package routekeeper_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/routekeeper"
)

const fsn1, nbg1, hel1 = "10.0.0.2", "10.0.0.248", "10.0.0.249"

// cluster is a network in the fake cloud with its keeper, which gateways do not answer, and whether another keeper holds
// the lock; onLock runs as the keeper asks for the lock.
type cluster struct {
	t       *testing.T
	cloud   *cloudtest.Fake
	network controlplane.Network
	dead    map[string]bool
	locked  bool
	onLock  func()
	now     time.Time
	keeper  *routekeeper.Keeper
}

func newCluster(t *testing.T, routes ...controlplane.Route) *cluster {
	t.Helper()
	c := &cluster{t: t, dead: map[string]bool{}, now: time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC), onLock: func() {}}
	c.cloud = cloudtest.New(func() time.Time { return c.now })
	network, err := c.cloud.CreateNetwork(t.Context(), controlplane.NetworkSpec{Name: "shop", IPRange: "10.0.0.0/16",
		Labels: map[string]string{"mitstack.dev/subscription": "sub_0123"}, Routes: routes})
	require.NoError(t, err)
	c.network = network
	answers := func(_ context.Context, gateway netip.Addr) error {
		if c.dead[gateway.String()] {
			return errors.New("i/o timeout")
		}
		return nil
	}
	c.keeper = &routekeeper.Keeper{
		Selector: "mitstack.dev/subscription=sub_0123",
		Gateways: []netip.Addr{netip.MustParseAddr(fsn1), netip.MustParseAddr(nbg1), netip.MustParseAddr(hel1)},
		Answers:  answers,
		Through: func(ctx context.Context, gateway netip.Addr) (routekeeper.Cloud, error) {
			return c.cloud, answers(ctx, gateway)
		},
		Hold: func(context.Context) (time.Time, error) {
			c.onLock()
			if c.locked {
				return time.Time{}, nil
			}
			return time.Now().Add(time.Minute), nil
		},
		Now: func() time.Time { return c.now },
		Log: &bytes.Buffer{},
	}
	return c
}

func via(gateway string) controlplane.Route {
	return controlplane.Route{Destination: "0.0.0.0/0", Gateway: gateway}
}

func (c *cluster) passes(n int) (err error) {
	c.t.Helper()
	for range n {
		_, err = c.keeper.Pass(c.t.Context())
		c.now = c.now.Add(10 * time.Second)
	}
	return err
}

func (c *cluster) routes() []controlplane.Route { return c.cloud.Networks[c.network.ID].Routes }

func TestPass_MovesTheRouteToAGatewayThatAnswersOnceItsOwnFailedThreePassesInARow(t *testing.T) {
	c := newCluster(t, via(fsn1))
	require.NoError(t, c.passes(1))

	c.dead[fsn1] = true
	require.Error(t, c.passes(2))
	c.dead[fsn1] = false
	require.NoError(t, c.passes(1))
	c.dead[fsn1] = true
	require.Error(t, c.passes(2))
	before := c.routes()
	require.NoError(t, c.passes(1), "the pass that moves the route")

	assert.Equal(t, []controlplane.Route{via(fsn1)}, before, "the routes after two failed passes, one that answered and two failed ones")
	assert.Equal(t, []controlplane.Route{via(nbg1)}, c.routes(), "the routes after three failed passes in a row")
}

func TestPass_LeavesTheRouteWhereItMovedItOnceTheOldGatewayReturnsUnlessThatOneAloneAnswers(t *testing.T) {
	c := newCluster(t, via(fsn1))
	c.dead[fsn1] = true
	require.NoError(t, c.passes(3))
	c.dead[fsn1] = false

	require.NoError(t, c.passes(30))
	returned := c.routes()
	c.dead[nbg1], c.dead[hel1] = true, true
	require.NoError(t, c.passes(3))

	assert.Equal(t, []controlplane.Route{via(nbg1)}, returned, "the routes five minutes after the old gateway returned")
	assert.Equal(t, []controlplane.Route{via(fsn1)}, c.routes(), "the routes once the old gateway alone answers")
}

func TestPass_ChangesNothingWhileAnotherKeeperHoldsTheLockAndMovesTheRouteAtOnceWhenItTakesTheLockOver(t *testing.T) {
	c := newCluster(t, via(fsn1))
	c.dead[fsn1], c.locked = true, true

	err := c.passes(6)
	held := c.routes()
	c.locked = false
	require.NoError(t, c.passes(1))

	assert.ErrorContains(t, err, "another keeper")
	assert.Equal(t, []controlplane.Route{via(fsn1)}, held, "the routes while another keeper holds the lock")
	assert.Equal(t, []controlplane.Route{via(nbg1)}, c.routes(), "the routes on the first pass with the lock")
}

func TestPass_AddsTheRouteOnTheNextPassWhenItsAddFailedAfterItsDelete(t *testing.T) {
	c := newCluster(t, via(fsn1))
	c.dead[fsn1] = true
	c.cloud.FailRoute["add"] = errors.New("service unavailable")

	require.ErrorContains(t, c.passes(3), "service unavailable")
	lost := c.routes()
	require.NoError(t, c.passes(1))

	assert.Empty(t, lost, "the routes once the delete landed and the add did not")
	assert.Equal(t, []controlplane.Route{via(nbg1)}, c.routes(), "the routes one pass later")
}

func TestPass_AddsARouteTheNetworkLacksOnlyOnceThreePassesFoundNone(t *testing.T) {
	c := newCluster(t)

	err := c.passes(2)
	left := c.routes()
	require.NoError(t, c.passes(1))

	assert.ErrorContains(t, err, "no default route")
	assert.Empty(t, left, "the routes while an operator may stand between its delete and its add")
	assert.Equal(t, []controlplane.Route{via(fsn1)}, c.routes(), "the routes on the third pass")
}

func TestPass_KeepsTheRouteAnotherCallerSetsMeanwhileUntilItsGatewayFailedThreePassesInARow(t *testing.T) {
	for name, tc := range map[string]struct {
		routes                   []controlplane.Route
		gateway, says            string
		afterItsDelete, unlisted bool
	}{
		"before the keeper moves its own":      {[]controlplane.Route{via(fsn1)}, hel1, "set to 10.0.0.249 meanwhile", false, false},
		"before the keeper adds a missing one": {nil, hel1, "set to 10.0.0.249 meanwhile", false, false},
		"once the keeper deleted its own":      {[]controlplane.Route{via(fsn1)}, hel1, "set to 10.0.0.249 meanwhile", true, false},
		"while Hetzner does not list it yet":   {[]controlplane.Route{via(fsn1)}, hel1, "which lists none yet", true, true},
		"via the gateway the keeper chose":     {[]controlplane.Route{via(fsn1)}, nbg1, "<nil>", true, false},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, tc.routes...)
			c.dead[fsn1], c.dead[hel1] = true, true
			set := func() {
				c.onLock, c.cloud.UnlistedRoutes = func() {}, tc.unlisted
				c.cloud.Networks[c.network.ID].Routes = []controlplane.Route{via(tc.gateway)}
			}
			if c.onLock = set; tc.afterItsDelete {
				c.onLock, c.cloud.BeforeAddRoute = func() {}, func(controlplane.Route) { set() }
			}

			assert.Contains(t, fmt.Sprint(c.passes(3)), tc.says, "how the pass that met the other caller ended")
			c.cloud.UnlistedRoutes = false
			_ = c.passes(2)
			assert.Equal(t, []controlplane.Route{via(tc.gateway)}, c.routes(), "the routes two passes later")
			require.NoError(t, c.passes(1))
			assert.Equal(t, []controlplane.Route{via(nbg1)}, c.routes(), "the routes three passes later")
		})
	}
}

func TestPass_MovesTheRouteOffAGatewayAnOperatorChoseThatDoesNotAnswerOnceItReadsTheNetworkAgain(t *testing.T) {
	c := newCluster(t, via(fsn1))
	require.NoError(t, c.passes(1))
	c.dead[nbg1] = true
	require.NoError(t, c.cloud.DeleteRoute(t.Context(), c.network.ID, via(fsn1)))
	require.NoError(t, c.cloud.AddRoute(t.Context(), c.network.ID, via(nbg1)))

	require.NoError(t, c.passes(16))

	assert.Equal(t, []controlplane.Route{via(fsn1)}, c.routes(), "the routes 160 seconds after the operator's move")
}

func TestPass_ChangesNothingWithoutAGatewayThatAnswersOrTheOneNetworkOfTheCluster(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(c *cluster)
		want   string
	}{
		"no gateway answers":            {func(c *cluster) { c.dead[nbg1], c.dead[hel1] = true, true }, "no gateway"},
		"the selector finds no network": {func(c *cluster) { c.keeper.Selector = "mitstack.dev/subscription=another" }, "0 networks"},
		"the selector finds two networks": {func(c *cluster) {
			_, err := c.cloud.CreateNetwork(c.t.Context(), controlplane.NetworkSpec{Name: "twin", Labels: c.network.Labels})
			require.NoError(c.t, err)
		}, "2 networks"},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, via(fsn1))
			c.dead[fsn1] = true
			tc.change(c)
			before := c.cloud.Writes()

			err := c.passes(6)

			assert.ErrorContains(t, err, tc.want)
			assert.Equal(t, before, c.cloud.Writes(), "the calls that changed the project")
		})
	}
}

// The clock runs through what route-keeper spends: five seconds on a gateway that does not answer, a minute's watch of one
// that does, and a pause after each pass that grows to ten seconds with the failed ones.
func TestPass_AnotherKeeperRestoresTheRouteWhenOneDiesBetweenItsDeleteAndItsAdd(t *testing.T) {
	for _, tc := range []struct {
		name string
		// denied is whether the other keeper too is kept off the gateway the route went via.
		denied bool
		within time.Duration
	}{
		{"another kept off that gateway too", true, 2 * time.Minute},
		{"another that still finds that gateway answering", false, 4 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCluster(t, via(fsn1))
			clock := func() time.Time { return c.now }
			api := &leaseAPI{}
			denied := false
			other := *c.keeper
			other.Hold = keeperLease(t, api, "b", clock).Hold
			other.Answers = func(_ context.Context, gateway netip.Addr) error {
				if denied && gateway.String() == fsn1 {
					c.now = c.now.Add(5 * time.Second)
					return errors.New("i/o timeout")
				}
				return nil
			}
			other.Through = func(ctx context.Context, gateway netip.Addr) (routekeeper.Cloud, error) {
				return c.cloud, other.Answers(ctx, gateway)
			}
			c.keeper.Hold = keeperLease(t, api, "a", clock).Hold
			_, err := other.Pass(t.Context())
			require.NoError(t, err)
			c.dead[fsn1] = true
			c.cloud.FailRoute["add"] = errors.New("the pod is gone")
			require.ErrorContains(t, c.passes(3), "the pod is gone")
			require.Empty(t, c.routes(), "the routes as the first keeper dies")
			denied = tc.denied

			died, failed := c.now, 0
			for len(c.routes()) == 0 && c.now.Sub(died) < time.Hour {
				_, err := other.Pass(t.Context())
				switch {
				case len(c.routes()) > 0:
				case err != nil:
					failed++
					c.now = c.now.Add(min(time.Duration(failed+1)*time.Second, 10*time.Second))
				default:
					failed = 0
					c.now = c.now.Add(time.Minute + time.Second)
				}
			}

			t.Logf("the network had no default route for %s", c.now.Sub(died))
			assert.LessOrEqual(t, c.now.Sub(died), tc.within, "how long the network had no default route")
			require.Len(t, c.routes(), 1)
			if tc.denied {
				assert.NotEqual(t, via(fsn1), c.routes()[0], "the route the other keeper set")
			}
		})
	}
}

func TestPass_NeitherMovesTheRouteNorCountsTowardsAMoveOnAFailedReadOfHetzner(t *testing.T) {
	c := newCluster(t, via(fsn1))
	require.NoError(t, c.passes(1))
	before := c.cloud.Writes()
	c.now = c.now.Add(3 * time.Minute)
	c.dead[fsn1], c.cloud.FailNetworks = true, errors.New("service unavailable")

	unread := c.passes(6)
	c.cloud.FailNetworks = nil
	judged := c.passes(2)
	c.onLock = func() { c.cloud.FailNetworks = errors.New("bad gateway") }
	underLock := c.passes(1)
	changed := c.cloud.Writes()
	c.onLock, c.cloud.FailNetworks = func() {}, nil
	moved := c.passes(1)

	assert.ErrorContains(t, unread, "service unavailable", "the pass says which read failed")
	assert.ErrorContains(t, judged, fsn1+" passes no call on", "the second pass that judged the gateway, after six failed reads")
	assert.ErrorContains(t, underLock, "bad gateway", "the pass whose read failed as it was about to move the route")
	assert.Equal(t, before, changed, "the calls that changed the project, up to and with that pass")
	assert.NoError(t, moved, "the next pass, which reads the network and judged the gateway failing for the fourth time")
	assert.Equal(t, []controlplane.Route{via(nbg1)}, c.routes(), "the routes after it")
}

func TestPass_ReadsTheNetworkOnceEveryTwoMinutesWhileItsGatewayAnswers(t *testing.T) {
	c := newCluster(t, via(fsn1))
	before := c.cloud.Reads()

	require.NoError(t, c.passes(60))

	assert.Equal(t, cloudtest.Reads{"ListNetworks": 5}, c.cloud.Reads().Since(before), "the reads of ten minutes, out of the project's hourly allowance")
}
