package robotcluster_test

// Within one request the cluster renders its release once and hashes it once for its rendering, and renders again
// for any change of the plane, state, hosting or repository it renders from, and in every other request.

import (
	"context"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/reqcache"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func inRequest() context.Context { return reqcache.With(context.Background()) }

// rendersOf is how many releases call renders, and how many times it hashes one for its rendering.
func rendersOf(e *robotclustertest.Env, call func()) (releases, keys int64) {
	releases, keys = robotcluster.ReleaseRenders(e.Cluster), robotcluster.RenderingKeys(e.Cluster)
	call()
	return robotcluster.ReleaseRenders(e.Cluster) - releases, robotcluster.RenderingKeys(e.Cluster) - keys
}

func TestValidate_RendersTheReleaseOnceAndHashesItOnceInOneRequest(t *testing.T) {
	e := onDedicatedServer(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)

	t.Run("a validate", func(t *testing.T) {
		releases, keys := rendersOf(e, func() { validate(t, reqcache.With(context.Background()), e, e.Desired()) })
		assert.Equal(t, int64(1), releases, "the releases one validate renders")
		assert.Equal(t, int64(1), keys, "the times one validate hashes its release for its rendering")
	})
	t.Run("a subscribe that changes nothing", func(t *testing.T) {
		releases, keys := rendersOf(e, func() {
			ctx := reqcache.With(context.Background())
			_, _, err := e.Cluster.EnsureResourcesOwning(ctx, e.Desired())
			assert.NoError(t, err, "the subscribe of a cluster that is already present")
			observeEach(t, ctx, e, e.Desired())
		})
		assert.Equal(t, int64(1), releases, "the releases one subscribe that changes nothing renders")
		assert.Equal(t, int64(1), keys, "the times one subscribe that changes nothing hashes its release for its rendering")
	})
	t.Run("two validates, each its own request", func(t *testing.T) {
		releases, _ := rendersOf(e, func() {
			validate(t, reqcache.With(context.Background()), e, e.Desired())
			validate(t, reqcache.With(context.Background()), e, e.Desired())
		})
		assert.Equal(t, int64(2), releases, "the releases two requests render")
	})
}

func TestReleaseOf_RendersAgainForAnyChangeOfWhatItRendersFromWithinOneRequest(t *testing.T) {
	e := onDedicatedServer(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	p, err := e.Cluster.PlaneFor(e.Cloud, e.Desired())
	require.NoError(t, err, "the subscription's plane")
	st, err := p.Read(context.Background())
	require.NoError(t, err, "the subscription's resources")
	require.NotEmpty(t, st.Servers[controlplane.RoleGateway], "the gateways of the settled cluster")
	repo := clusterrepo.For(robotclustertest.Owner, robotclustertest.App)
	other := clusterrepo.For(robotclustertest.Owner, robotclustertest.App+"-other")

	type inputs struct {
		p       controlplane.Plane
		st      controlplane.State
		hosting bool
		repo    clusterrepo.Repo
	}
	mintCA := func() *gateway.CA {
		ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{netip.MustParseAddr("10.0.1.1")})
		require.NoError(t, err, "a gateway CA")
		return &ca
	}
	withCA := func() controlplane.Plane {
		q := p
		q.GatewayCA = mintCA()
		return q
	}
	for _, tc := range []struct {
		name    string
		ctx     func() context.Context
		second  func(first inputs) inputs
		renders int64
	}{
		{"the same plane, state, hosting and repository render once", inRequest, func(first inputs) inputs { return first }, 1},
		{"a copy of the plane and the state, equal to the first, renders once", inRequest, func(first inputs) inputs {
			again := first
			again.st.Servers = map[controlplane.Role][]controlplane.Server{}
			for role, servers := range first.st.Servers {
				again.st.Servers[role] = append([]controlplane.Server(nil), servers...)
			}
			return again
		}, 1},
		{"a server's status changed renders again", inRequest, func(first inputs) inputs {
			changed := first
			changed.st.Servers = map[controlplane.Role][]controlplane.Server{}
			for role, servers := range first.st.Servers {
				changed.st.Servers[role] = append([]controlplane.Server(nil), servers...)
			}
			changed.st.Servers[controlplane.RoleGateway][0].Status = controlplane.ServerOff
			return changed
		}, 2},
		{"another platform address renders again", inRequest, func(first inputs) inputs {
			changed := first
			changed.p.PlatformURL += "/other"
			return changed
		}, 2},
		{"the gateway CA changed in place behind the same pointer renders again", inRequest, func(first inputs) inputs {
			*first.p.GatewayCA = *mintCA()
			return first
		}, 2},
		{"other functions in the plane render once", inRequest, func(first inputs) inputs {
			changed := first
			changed.p.Notify = func(context.Context, string) {}
			changed.p.Records = append(slices.Clone(first.p.Records), func(context.Context, controlplane.Plane, controlplane.State, map[string]string) (string, error) {
				return "", nil
			})
			changed.p.Now = func() time.Time { return time.Time{} }
			return changed
		}, 1},
		{"a hosting cluster renders again", inRequest, func(first inputs) inputs {
			changed := first
			changed.hosting = true
			return changed
		}, 2},
		{"another repository renders again", inRequest, func(first inputs) inputs {
			changed := first
			changed.repo = other
			return changed
		}, 2},
		{"a context outside any request renders each time", context.Background, func(first inputs) inputs { return first }, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := tc.ctx()
			first := inputs{p: withCA(), st: st, repo: repo}
			releases, _ := rendersOf(e, func() {
				_, err := robotcluster.ReleaseOf(ctx, e.Cluster, first.p, first.st, first.hosting, first.repo)
				require.NoError(t, err, "the first release")
				second := tc.second(first)
				_, err = robotcluster.ReleaseOf(ctx, e.Cluster, second.p, second.st, second.hosting, second.repo)
				require.NoError(t, err, "the second release")
			})
			assert.Equal(t, tc.renders, releases, "the releases the two reads render")
		})
	}
}

func TestReleaseFor_RendersWithNoCallToTheCloudOrToAnyFunctionOfThePlane(t *testing.T) {
	e := onDedicatedServer(t)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	p, err := e.Cluster.PlaneFor(e.Cloud, e.Desired())
	require.NoError(t, err, "the subscription's plane")
	st, err := p.Read(context.Background())
	require.NoError(t, err, "the subscription's resources")

	ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{netip.MustParseAddr("10.0.1.1")})
	require.NoError(t, err, "a gateway CA")
	p.GatewayCA = &ca
	var called []string
	p.API = nil
	p.Now = func() time.Time { called = append(called, "Now"); return time.Now() }
	p.MintSecrets = func(time.Time) (*nodeconfig.Secrets, error) { called = append(called, "MintSecrets"); return nil, nil }
	p.Installed = func(context.Context, controlplane.Network, nodeconfig.Cluster, gateway.CA) error {
		called = append(called, "Installed")
		return nil
	}
	p.ReadGateway = func(context.Context, string, time.Time) (controlplane.GatewayReading, error) {
		called = append(called, "ReadGateway")
		return controlplane.GatewayReading{}, nil
	}
	p.ReadReport = func(context.Context, time.Time) (*report.Read, error) {
		called = append(called, "ReadReport")
		return nil, nil
	}
	p.Guard = func(redundant.Set, string, time.Time) error { called = append(called, "Guard"); return nil }
	p.Notify = func(context.Context, string) { called = append(called, "Notify") }
	p.Records = []controlplane.Record{func(context.Context, controlplane.Plane, controlplane.State, map[string]string) (string, error) {
		called = append(called, "Records")
		return "", nil
	}}
	p.Removals = &controlplane.Removals{
		Held:   func(context.Context) ([]string, error) { called = append(called, "Removals.Held"); return nil, nil },
		Commit: func(context.Context, string, []byte) error { called = append(called, "Removals.Commit"); return nil },
	}
	for _, hosting := range []bool{false, true} {
		_, err = robotcluster.ReleaseFor(p, st, hosting, clusterrepo.For(robotclustertest.Owner, robotclustertest.App))
		assert.NoError(t, err, "the release of a plane holding no Cloud API, hosting %v", hosting)
	}
	assert.Empty(t, called, "the plane's functions the release calls")
}
