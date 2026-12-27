// The route keeper moves a cluster's default route off a gateway that passes no call on to Hetzner's Cloud API.
package routekeeper_test

import (
	"bytes"
	"context"
	"errors"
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

// cluster is a network in the fake cloud with its keeper, which gateways do not answer, the error each read of the
// network fails with, whether a read lists no route, and whether another keeper holds the lock; onLock runs as the keeper
// asks for the lock, and onAdd as it asks for a route.
type cluster struct {
	t                *testing.T
	cloud            *cloudtest.Fake
	network          controlplane.Network
	dead             map[string]bool
	unread           error
	unlisted, locked bool
	onLock, onAdd    func()
	now              time.Time
	keeper           *routekeeper.Keeper
}

// keepersCloud is the fake cloud as c's keeper calls it.
type keepersCloud struct {
	*cloudtest.Fake
	c *cluster
}

func (k keepersCloud) ListNetworks(ctx context.Context, selector string) ([]controlplane.Network, error) {
	if k.c.unread != nil {
		return nil, k.c.unread
	}
	networks, err := k.Fake.ListNetworks(ctx, selector)
	for i := range networks {
		if k.c.unlisted {
			networks[i].Routes = nil
		}
	}
	return networks, err
}

func (k keepersCloud) AddRoute(ctx context.Context, networkID int64, r controlplane.Route) error {
	k.c.onAdd()
	return k.Fake.AddRoute(ctx, networkID, r)
}

func newCluster(t *testing.T, routes ...controlplane.Route) *cluster {
	t.Helper()
	c := &cluster{t: t, dead: map[string]bool{}, now: time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC), onLock: func() {}, onAdd: func() {}}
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
			return keepersCloud{c.cloud, c}, answers(ctx, gateway)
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

func TestPass_IsDoneOnceAnotherCallerSetTheRouteViaTheSameGatewayBetweenItsDeleteAndItsAdd(t *testing.T) {
	c := newCluster(t, via(fsn1))
	c.dead[fsn1] = true
	c.onAdd = func() { require.NoError(t, c.cloud.AddRoute(t.Context(), c.network.ID, via(nbg1))) }

	require.NoError(t, c.passes(3), "the pass whose add Hetzner refused")
	changes := c.cloud.Writes()
	require.NoError(t, c.passes(20))

	assert.Equal(t, []controlplane.Route{via(nbg1)}, c.routes(), "the routes")
	assert.Equal(t, changes, c.cloud.Writes(), "the changes once that pass ended")
}

func TestPass_ChecksTheRouteAnotherCallerIsAddingThreeTimesOnceHetznerListsIt(t *testing.T) {
	c := newCluster(t, via(fsn1))
	c.dead[fsn1], c.dead[hel1] = true, true
	c.onAdd = func() {
		c.onAdd = func() {}
		require.NoError(t, c.cloud.AddRoute(t.Context(), c.network.ID, via(hel1)))
		c.unlisted = true
	}

	err := c.passes(3)
	c.unlisted = false
	require.Error(t, c.passes(2))
	before := c.routes()
	require.NoError(t, c.passes(1), "the third pass that finds the route's gateway failing")

	assert.ErrorContains(t, err, "another default route stands at Hetzner, which lists none yet")
	assert.Equal(t, []controlplane.Route{via(hel1)}, before, "the routes two passes after Hetzner listed the other caller's")
	assert.Equal(t, []controlplane.Route{via(nbg1)}, c.routes(), "the routes three passes after")
}

func TestPass_SaysItCouldNotReadTheRouteWhenTheReadAfterItsFailedAddFailsTooAndAddsItOnTheNextPass(t *testing.T) {
	c := newCluster(t, via(fsn1))
	c.dead[fsn1] = true
	c.cloud.FailRoute["add"] = errors.New("service unavailable")
	c.onAdd = func() { c.unread = errors.New("bad gateway") }

	err := c.passes(3)
	c.unread, c.onAdd = nil, func() {}
	require.NoError(t, c.passes(1))

	assert.ErrorContains(t, err, "service unavailable")
	assert.ErrorContains(t, err, "reading whether the network has another: bad gateway")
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

func TestPass_KeepsTheRouteAnOperatorSetsAsTheKeeperIsAboutToChangeIt(t *testing.T) {
	for name, tc := range map[string]struct {
		routes []controlplane.Route
		// moment is when the operator acts.
		moment func(c *cluster) *func()
	}{
		"moving it off the failed gateway": {[]controlplane.Route{via(fsn1)}, func(c *cluster) *func() { return &c.onLock }},
		"moving it, with its own deleted":  {[]controlplane.Route{via(fsn1)}, func(c *cluster) *func() { return &c.onAdd }},
		"adding one the network lacked":    {nil, func(c *cluster) *func() { return &c.onLock }},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, tc.routes...)
			c.dead[fsn1] = true
			moment := tc.moment(c)
			*moment = func() {
				*moment = func() {}
				for _, r := range c.routes() {
					require.NoError(t, c.cloud.DeleteRoute(t.Context(), c.network.ID, r))
				}
				require.NoError(t, c.cloud.AddRoute(t.Context(), c.network.ID, via(hel1)))
			}

			require.ErrorContains(t, c.passes(3), "set to "+hel1+" meanwhile", "the pass that found a route whose gateway it never asked")
			require.NoError(t, c.passes(10))

			assert.Equal(t, []controlplane.Route{via(hel1)}, c.routes(), "the operator's route")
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

func TestPass_NeitherMovesTheRouteNorCountsTowardsAMoveOnAFailedReadOfHetzner(t *testing.T) {
	c := newCluster(t, via(fsn1))
	require.NoError(t, c.passes(1))
	before := c.cloud.Writes()
	c.now = c.now.Add(3 * time.Minute)
	c.dead[fsn1], c.unread = true, errors.New("service unavailable")

	unread := c.passes(6)
	c.unread = nil
	judged := c.passes(2)
	c.onLock = func() { c.unread = errors.New("bad gateway") }
	underLock := c.passes(1)
	changed := c.cloud.Writes()
	c.onLock, c.unread = func() {}, nil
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
