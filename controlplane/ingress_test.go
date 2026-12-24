package controlplane_test

// Each location's ingress load balancer sends its traffic to the servers that run apps, and one an Update adds takes
// none until every Traefik trusts it.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	workerAddress = "10.0.1.2"
	workerSubnet  = "10.0.1.0/24"
	vswitchID     = 7
)

// appsOnWorkers runs apps on a Robot worker whose vSwitch subnet the install couples to the network, as a block's does.
func appsOnWorkers(h *harness) {
	h.plane.AppsOnWorkers, h.plane.WorkerAddresses = true, []string{workerAddress}
	installed := h.plane.Installed
	h.plane.Installed = func(ctx context.Context, n controlplane.Network, c nodeconfig.Cluster, ca gateway.CA) error {
		if err := h.cloud.AddVSwitchSubnet(ctx, n.ID, vswitchID, workerSubnet); err != nil {
			return err
		}
		return installed(ctx, n, c, ca)
	}
}

func TestPlane_TheIngressTargetsEachWorkerAndNoControlPlaneNodeWhenAppsRunOnWorkers(t *testing.T) {
	for _, tc := range []struct {
		name          string
		opts          []func(*harness)
		nodes         bool
		wantAddresses []string
		wantDetail    string
	}{
		{name: "a plane that runs apps itself", nodes: true, wantDetail: "an API load balancer in fsn1 and an ingress load balancer in fsn1, nbg1, hel1 reach them"},
		{name: "a plane whose apps run on workers", opts: []func(*harness){appsOnWorkers}, wantAddresses: []string{workerAddress},
			wantDetail: "an API load balancer in fsn1 reaches them, and its ingress load balancer in fsn1, nbg1, hel1 the workers at 10.0.1.2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)

			h.built()

			nodes := []string{h.plane.RoleSelector(controlplane.RoleNode)}
			ingress := h.loadBalancer(controlplane.RoleIngress)
			if tc.nodes {
				assert.Equal(t, nodes, ingress.TargetSelectors, "the ingress load balancer's label targets")
			} else {
				assert.Empty(t, ingress.TargetSelectors, "the ingress load balancer's label targets")
			}
			assert.Equal(t, tc.wantAddresses, ingress.TargetIPs, "the ingress load balancer's address targets")
			api := h.loadBalancer(controlplane.RoleAPI)
			assert.Equal(t, nodes, api.TargetSelectors, "the API load balancer's label targets")
			assert.Empty(t, api.TargetIPs, "the API load balancer's address targets")
			_, detail := h.plane.Outputs(h.read())
			assert.True(t, strings.HasSuffix(detail, tc.wantDetail), "the detail %q ends %q", detail, tc.wantDetail)
		})
	}
}

func TestPlane_AClusterBuiltBeforeAppsRanOnWorkersLosesItsControlPlaneIngressTarget(t *testing.T) {
	h := newHarness(t)
	h.built()
	ctx := context.Background()
	h.plane.AppsOnWorkers, h.plane.WorkerAddresses = true, []string{workerAddress}
	require.NoError(t, h.cloud.AddVSwitchSubnet(ctx, h.network().ID, vswitchID, workerSubnet))

	assert.Len(t, h.plane.Problems(ctx, h.read()), 2*len(controlplane.Locations), "the problems of each ingress on the control plane and not the worker")
	require.NoError(t, h.converge())

	ingress := h.loadBalancer(controlplane.RoleIngress)
	assert.Empty(t, ingress.TargetSelectors, "the ingress load balancer's label targets")
	assert.Equal(t, []string{workerAddress}, ingress.TargetIPs, "the ingress load balancer's address targets")
	assert.Equal(t, []string{h.plane.RoleSelector(controlplane.RoleNode)}, h.loadBalancer(controlplane.RoleAPI).TargetSelectors,
		"the API load balancer's label targets")
	assert.Empty(t, h.plane.Problems(ctx, h.read()), "the plane's problems once the ingress targets the worker")
}

func TestPlane_AnIngressKeepsItsControlPlaneTargetUntilItCanTargetTheWorker(t *testing.T) {
	h := newHarness(t)
	h.built()
	ctx := context.Background()
	h.plane.AppsOnWorkers, h.plane.WorkerAddresses = true, []string{workerAddress}

	require.NoError(t, h.converge())

	ingress := h.loadBalancer(controlplane.RoleIngress)
	assert.Equal(t, []string{h.plane.RoleSelector(controlplane.RoleNode)}, ingress.TargetSelectors,
		"the ingress load balancer's label targets before the worker's subnet is coupled")
	assert.Empty(t, ingress.TargetIPs, "the ingress load balancer's address targets before the worker's subnet is coupled")
	assert.Contains(t, h.plane.Problems(ctx, h.read()), fmt.Sprintf("load balancer %d does not target the worker at %s", ingress.ID, workerAddress))
}

func TestPlane_AppsOnWorkersWithNoWorkerAddressIsAProblem(t *testing.T) {
	h := newHarness(t)
	h.built()

	h.plane.AppsOnWorkers = true

	assert.Contains(t, h.plane.Problems(context.Background(), h.read()),
		"apps run on workers, but the plane names no worker address for the ingress load balancer to target")
}

// appsOnCloudPool runs apps on the Cloud pool's workers alone, as a cluster with no Robot worker does.
func appsOnCloudPool(h *harness) {
	h.plane.AppsOnWorkers, h.plane.IngressTargetsCloudPool = true, true
}

// alsoOnCloudPool makes the ingress load balancer target the Cloud pool's workers beside any worker address.
func alsoOnCloudPool(h *harness) { h.plane.IngressTargetsCloudPool = true }

// builtOnCloudPool builds the plane and grows its Cloud pool to one worker once the worker image exists, as a block does.
func (h *harness) builtOnCloudPool() {
	h.t.Helper()
	imageReady := func() bool {
		images := h.workerImages()
		return len(images) == 1 && images[0].Status == controlplane.SnapshotAvailable
	}
	require.NoError(h.t, h.settle(imageReady))
	require.True(h.t, imageReady(), "the worker image never became available")
	h.poolWorkers(1, "fsn1")
	h.built()
}

const emptyPoolProblem = "the ingress load balancer targets the Cloud pool's workers, but the pool has no worker"

func TestPlane_TheIngressTargetsTheCloudPoolsWorkersByLabelWhenThePlaneSaysSo(t *testing.T) {
	for _, tc := range []struct {
		name          string
		opts          []func(*harness)
		wantAddresses []string
		wantDetail    string
	}{
		{name: "a plane whose apps run on the Cloud pool's workers alone", opts: []func(*harness){appsOnCloudPool},
			wantDetail: "an API load balancer in fsn1 reaches them, and its ingress load balancer in fsn1, nbg1, hel1 the Cloud pool's workers"},
		{name: "a plane whose apps run on a Robot worker and the Cloud pool's workers",
			opts: []func(*harness){appsOnWorkers, alsoOnCloudPool}, wantAddresses: []string{workerAddress},
			wantDetail: "an API load balancer in fsn1 reaches them, and its ingress load balancer in fsn1, nbg1, hel1 the Cloud pool's workers and the workers at " + workerAddress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)

			h.builtOnCloudPool()

			ingress := h.loadBalancer(controlplane.RoleIngress)
			assert.Equal(t, []string{h.plane.RoleSelector(controlplane.RoleCloudWorker)}, ingress.TargetSelectors,
				"the ingress load balancer's label targets")
			assert.Equal(t, tc.wantAddresses, ingress.TargetIPs, "the ingress load balancer's address targets")
			api := h.loadBalancer(controlplane.RoleAPI)
			assert.Equal(t, []string{h.plane.RoleSelector(controlplane.RoleNode)}, api.TargetSelectors, "the API load balancer's label targets")
			assert.Empty(t, api.TargetIPs, "the API load balancer's address targets")
			_, detail := h.plane.Outputs(h.read())
			assert.True(t, strings.HasSuffix(detail, tc.wantDetail), "the detail %q ends %q", detail, tc.wantDetail)
		})
	}
}

func TestPlane_ALoadBalancerOfAPlaneWhoseIngressIsNotOnTheCloudPoolDropsAStaleLabelTargetWhileNoNodeStands(t *testing.T) {
	h := newHarness(t)
	h.built()
	ctx := context.Background()
	const stale = "mitstack.dev/role=retired"
	require.NoError(t, h.cloud.AddLoadBalancerTarget(ctx, h.loadBalancer(controlplane.RoleAPI).ID, stale))
	for _, node := range h.byRole(controlplane.RoleNode) {
		require.NoError(t, h.cloud.DeleteServer(ctx, node.ID))
	}
	h.steps = nil

	require.NoError(t, h.ensure())

	assert.Equal(t, []string{"stop the api load balancer in fsn1 targeting the servers " + stale + " selects"}, h.steps,
		"the step a plane takes while no node stands")
}

func TestPlane_AClusterBuiltWithItsIngressOnTheControlPlaneMovesItToTheCloudPoolsWorkers(t *testing.T) {
	h := newHarness(t)
	h.built()
	h.poolWorkers(1, "fsn1")
	ctx := context.Background()
	appsOnCloudPool(h)
	ingress := h.loadBalancer(controlplane.RoleIngress)

	before := h.plane.Problems(ctx, h.read())
	require.NoError(t, h.converge())

	assert.Contains(t, before, fmt.Sprintf("load balancer %d does not target the subscription's nodes by label", ingress.ID),
		"the problems of an ingress not yet on the Cloud pool's workers")
	assert.Contains(t, before, fmt.Sprintf("load balancer %d still targets the servers %s selects", ingress.ID,
		h.plane.RoleSelector(controlplane.RoleNode)), "the problems of an ingress still on the control plane")
	assert.Equal(t, []string{h.plane.RoleSelector(controlplane.RoleCloudWorker)}, h.loadBalancer(controlplane.RoleIngress).TargetSelectors,
		"the ingress load balancer's label targets once moved")
	assert.Empty(t, h.plane.Problems(ctx, h.read()), "the plane's problems once the ingress targets the Cloud pool's workers")
}

func TestPlane_AnIngressMovedToAnEmptyCloudPoolKeepsItsControlPlaneTargetAndReadsAProblemUntilAWorkerJoins(t *testing.T) {
	h := newHarness(t)
	h.built()
	ctx := context.Background()
	appsOnCloudPool(h)
	nodes, pool := h.plane.RoleSelector(controlplane.RoleNode), h.plane.RoleSelector(controlplane.RoleCloudWorker)

	require.NoError(t, h.converge())

	assert.ElementsMatch(t, []string{nodes, pool}, h.loadBalancer(controlplane.RoleIngress).TargetSelectors,
		"the ingress load balancer's label targets while the Cloud pool has no worker")
	assert.Contains(t, h.plane.Problems(ctx, h.read()), emptyPoolProblem, "the problems of an ingress on an empty Cloud pool")

	h.poolWorkers(1, "fsn1")
	require.NoError(t, h.converge())

	assert.Equal(t, []string{pool}, h.loadBalancer(controlplane.RoleIngress).TargetSelectors,
		"the ingress load balancer's label targets once a Cloud worker joined")
	assert.Empty(t, h.plane.Problems(ctx, h.read()), "the plane's problems once a Cloud worker joined")
}

func TestPlane_AnIngressOnTheCloudPoolOfAPlaneWhoseAppsAlsoRunOnTheControlPlaneIsAProblem(t *testing.T) {
	h := newHarness(t)
	h.built()
	h.poolWorkers(1, "fsn1")

	h.plane.IngressTargetsCloudPool = true

	assert.Contains(t, h.plane.Problems(context.Background(), h.read()),
		"the ingress load balancer targets the Cloud pool's workers, but apps also run on the control-plane nodes")
}

// robotWorkerRecord is the golden file's record of a plane whose apps run on a Robot worker.
type robotWorkerRecord struct {
	Steps    []string
	API      controlplane.LoadBalancer
	Ingress  controlplane.LoadBalancer
	Problems []string
	Detail   string
}

func TestPlane_APlaneWhoseAppsRunOnARobotWorkerBuildsAndReadsAsItsGoldenRecords(t *testing.T) {
	h := newHarness(t, appsOnWorkers)

	h.built()

	_, detail := h.plane.Outputs(h.read())
	record := robotWorkerRecord{
		Steps: h.steps, API: h.loadBalancer(controlplane.RoleAPI), Ingress: h.loadBalancer(controlplane.RoleIngress),
		Problems: h.plane.Problems(context.Background(), h.read()), Detail: detail,
	}
	got, err := json.MarshalIndent(record, "", "  ")
	require.NoError(t, err)
	testutil.Golden(t, "testdata/robot-worker-ingress.golden", append(got, '\n'))
}

const traefikBehind = "the newest node report reads Traefik on an earlier release"

// builtWithOneIngress is a cluster an earlier release built with one ingress load balancer, in fsn1, whose Traefik does
// not yet trust the ones an Update adds.
func builtWithOneIngress(t *testing.T, opts ...func(*harness)) *harness {
	t.Helper()
	h := newHarness(t, append([]func(*harness){withReports}, opts...)...)
	h.built()
	for _, loc := range controlplane.Locations[1:] {
		require.NoError(t, h.cloud.DeleteLoadBalancer(context.Background(), h.ingressIn(loc).ID))
	}
	h.relabelGateways("an-earlier-list")
	h.untrusted, h.steps = traefikBehind, nil
	return h
}

func (h *harness) ingressWait() string {
	h.t.Helper()
	wait, err := h.plane.IngressWait(context.Background(), h.read())
	require.NoError(h.t, err)
	return wait
}

func (h *harness) publicIPs() map[string]string {
	h.t.Helper()
	outputs, _ := h.plane.Outputs(h.read())
	return publicByLocation(h.t, outputs)
}

// requireFirstEntranceUnchanged holds the load balancer visitors already use to its id, addresses, services and targets.
func (h *harness) requireFirstEntranceUnchanged(want controlplane.LoadBalancer) {
	h.t.Helper()
	require.Equal(h.t, want, h.loadBalancer(controlplane.RoleIngress), "the ingress load balancer in fsn1")
}

func (h *harness) requireClosed(locations ...string) {
	h.t.Helper()
	for _, loc := range locations {
		lb := h.ingressIn(loc)
		require.Empty(h.t, lb.Services, "the services of the ingress load balancer in %s", loc)
		require.Empty(h.t, slices.Concat(lb.TargetSelectors, lb.TargetIPs), "the targets of the ingress load balancer in %s", loc)
	}
}

func (h *harness) requireOpen(like controlplane.LoadBalancer) {
	h.t.Helper()
	for _, loc := range controlplane.Locations {
		lb := h.ingressIn(loc)
		require.Equal(h.t, like.Services, lb.Services, "the services of the ingress load balancer in %s", loc)
		require.Equal(h.t, like.TargetSelectors, lb.TargetSelectors, "the label targets of the ingress load balancer in %s", loc)
		require.Equal(h.t, like.TargetIPs, lb.TargetIPs, "the address targets of the ingress load balancer in %s", loc)
	}
}

func (h *harness) firewallIn(loc string) string {
	h.t.Helper()
	config := decodeCloudConfig(h.t, gatewayParts(h.t, h.cloud.UserData[h.gatewayIn(loc).ID])[0])
	return config.file(h.t, "/etc/nftables.conf").Content
}

func TestPlane_AClusterAnEarlierReleaseBuiltKeepsItsOneIngressLoadBalancerAndReadsNoProblemUntilItsUpdate(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	first, before := h.loadBalancer(controlplane.RoleIngress), h.cloud.Writes()

	require.NoError(t, h.converge())

	assert.Equal(t, before, h.cloud.Writes(), "changes without an Update: %v", h.steps)
	assert.Empty(t, h.problems(), "the plane's problems")
	assert.Empty(t, h.ingressWait(), "what the plane waits on")
	assert.Equal(t, map[string]string{"fsn1": first.AssignedPublicIPv4}, h.publicIPs(), "publicIpByLocation")
}

func TestPlane_AnUpdateAddsEmptyIngressLoadBalancersThenGatewaysThatKnowThemAndOpensThemOnceTraefikTrustsThem(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	first, earlier := h.loadBalancer(controlplane.RoleIngress), h.gatewayIDs()

	h.upgrade(func() {
		h.requireFirstEntranceUnchanged(first)
		if len(h.stillStanding(earlier)) < len(earlier) {
			h.requireClosed("nbg1", "hel1")
		}
	})

	assert.Empty(t, h.stillStanding(earlier), "the gateways of the earlier list")
	for _, loc := range controlplane.Locations {
		assert.Contains(t, h.firewallIn(loc), h.port80Rule(), "the firewall of the gateway in %s", loc)
	}
	h.requireClosed("nbg1", "hel1")
	assert.Empty(t, h.problems(), "the plane's problems while the new load balancers are empty")
	assert.Equal(t, fmt.Sprintf("the ingress load balancer %d in nbg1 takes no visitor until every Traefik trusts it: %s", h.ingressIn("nbg1").ID, traefikBehind),
		h.ingressWait(), "what the plane waits on")
	assert.Equal(t, map[string]string{"fsn1": first.AssignedPublicIPv4}, h.publicIPs(), "publicIpByLocation while the new load balancers are empty")

	h.untrusted = ""
	require.NoError(t, h.converge())

	h.requireFirstEntranceUnchanged(first)
	h.requireOpen(first)
	assert.Empty(t, h.problems(), "the plane's problems once every load balancer is open")
	assert.Empty(t, h.ingressWait(), "what the plane waits on once every load balancer is open")
	assert.Equal(t, map[string]string{"fsn1": first.AssignedPublicIPv4, "nbg1": h.ingressIn("nbg1").AssignedPublicIPv4, "hel1": h.ingressIn("hel1").AssignedPublicIPv4},
		h.publicIPs(), "publicIpByLocation once every load balancer is open")
}

func TestPlane_AnUpdateThatStopsAtAnIngressLoadBalancersStepAndRunsAgainFinishesWithTheFirstEntranceServing(t *testing.T) {
	for _, step := range []string{"attach", "add-service", "add-target"} {
		t.Run(step, func(t *testing.T) {
			h := builtWithOneIngress(t, hosting)
			first := h.loadBalancer(controlplane.RoleIngress)
			intact := func() { h.requireFirstEntranceUnchanged(first) }
			failure := errors.New("hetzner answered 503 to the " + step)
			h.cloud.FailLBStep[step] = failure
			stopped := func() error {
				h.beginUpgrade()
				if err := h.settle(nil); err != nil {
					return err
				}
				h.untrusted = ""
				return h.converge()
			}
			require.ErrorIs(t, stopped(), failure, "the Update that stops")
			intact()
			assert.Equal(t, map[string]string{"fsn1": first.AssignedPublicIPv4}, h.publicIPs(), "publicIpByLocation where the Update stopped")

			h.upgrade(intact)
			h.untrusted = ""
			h.drive("opening the load balancers", func() bool { return h.problems() == "" }, intact)

			h.requireOpen(first)
			assert.Len(t, h.read().LoadBalancers[controlplane.RoleIngress], len(controlplane.Locations), "the ingress load balancers")
		})
	}
}

func TestPlane_AnUpdateSentAgainAtEveryStepFinishesWithTheFirstEntranceServing(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	first, earlier := h.loadBalancer(controlplane.RoleIngress), h.gatewayIDs()
	h.plane.Upgrading = true

	h.drive("the Update sent again at every step", func() bool { return h.problems() == "" && h.untrusted == "" }, func() {
		h.requireFirstEntranceUnchanged(first)
		if len(h.stillStanding(earlier)) == 0 {
			h.untrusted = ""
		}
	})

	h.requireOpen(first)
	assert.Len(t, h.deletedGateways(0), len(controlplane.Locations), "the gateways the Update replaced: %v", h.events)
}

func TestPlane_AGatewayLostBeforeTheUpdateIsBuiltAgainWithNoNewIngressLoadBalancerAndTheUpdateReplacesItToo(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	first := h.loadBalancer(controlplane.RoleIngress)
	unchanged := func() { h.requireFirstEntranceUnchanged(first) }
	require.NoError(t, h.cloud.DeleteServer(context.Background(), h.gatewayIn("nbg1").ID))

	h.drive("building the gateway in nbg1 again", func() bool { return h.problems() == "" }, unchanged)
	rebuilt, before := h.gatewayIn("nbg1"), len(h.read().LoadBalancers[controlplane.RoleIngress])
	h.upgrade(unchanged)
	h.untrusted = ""
	require.NoError(t, h.converge())

	assert.Equal(t, 1, before, "the ingress load balancers before the Update")
	assert.NotEqual(t, rebuilt.ID, h.gatewayIn("nbg1").ID, "the gateway in nbg1 after the Update")
	for _, loc := range controlplane.Locations {
		assert.Contains(t, h.firewallIn(loc), h.port80Rule(), "the firewall of the gateway in %s after the Update", loc)
	}
	h.requireOpen(first)
}

func TestPlane_TheStatusNamesTheEmptyIngressLoadBalancersWhileTheGatewaysAwaitALaterRelease(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	h.upgrade(func() {})

	h.plane.GatewayEgressPorts = []int{80}

	assert.Empty(t, h.ingressWait(), "what the plane waits on, since only an Update brings Traefik's trust")
	_, detail := h.plane.Outputs(h.read())
	assert.Contains(t, detail, "the ones in nbg1, hel1 take no visitor until an Update brings the Traefik that trusts them", "the status detail")
}

func TestPlane_TheAddedIngressLoadBalancersDeletedWhileEveryGatewayAwaitsALaterReleaseAreBuiltAgain(t *testing.T) {
	h := newHarness(t, hosting, withReports)
	h.built()
	h.plane.GatewayEgressPorts = []int{80}
	for _, loc := range controlplane.Locations[1:] {
		require.NoError(t, h.cloud.DeleteLoadBalancer(context.Background(), h.ingressIn(loc).ID))
	}

	problems := h.problems()
	require.NoError(t, h.converge())

	for _, loc := range controlplane.Locations[1:] {
		assert.Contains(t, problems, "no ingress load balancer in "+loc+" carries this subscription's labels")
	}
	h.requireOpen(h.loadBalancer(controlplane.RoleIngress))
}

func TestPlane_TheRouteLeavesALostGatewayWhileHetznerRefusesANewIngressLoadBalancer(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	h.beginUpgrade()
	failure := errors.New("the project is at its load balancer limit")
	h.cloud.FailLBStep["attach"] = failure
	require.NoError(t, h.cloud.DeleteServer(context.Background(), h.gatewayIn(controlplane.GatewayLocation).ID))

	err := h.converge()

	require.ErrorIs(t, err, failure, "the call that adds the load balancer")
	routes := h.network().Routes
	require.Len(t, routes, 1, "the network's routes")
	assert.NotEqual(t, controlplane.GatewayAddress, routes[0].Gateway, "the gateway the default route names")
}

func TestPlane_AnUpdateAtTheLoadBalancerLimitBuildsALostGatewayAgainAndReplacesNoOtherUntilHetznerAcceptsTheNewOnes(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	first := h.loadBalancer(controlplane.RoleIngress)
	h.beginUpgrade()
	h.cloud.LoadBalancerLimit = len(h.cloud.LoadBalancers) + 1
	require.NoError(t, h.cloud.DeleteServer(context.Background(), h.gatewayIn("nbg1").ID))
	kept := h.gatewayIDs()

	var refused error
	for range 5 {
		refused = h.converge()
		h.now = h.now.Add(reportEvery)
		h.cloud.Advance(h.buildTakes, h.imageTakes)
	}

	assert.ErrorContains(t, refused, "creating the cluster's ingress load balancer in hel1: resource_limit_exceeded", "the call once no node step is left")
	assert.Len(t, h.gatewaysIn("nbg1"), 1, "the gateways in the location that lost its own")
	assert.Equal(t, kept, h.stillStanding(kept), "the gateways left in place while no new one could know every load balancer")

	h.cloud.LoadBalancerLimit = 0
	h.upgrade(func() { h.requireFirstEntranceUnchanged(first) })
	h.untrusted = ""
	require.NoError(t, h.converge())

	h.requireOpen(first)
	assert.Empty(t, h.stillStanding(kept), "the earlier gateways once Hetzner accepted the load balancers")
}

func TestPlane_AnUpdateWithOneEntrancesPublicInterfaceOffReplacesEveryGatewayAndKeepsEveryAddress(t *testing.T) {
	for _, loc := range controlplane.Locations {
		t.Run(loc, func(t *testing.T) {
			h, earlier := builtFromAnEarlierList(t, hosting, withReports)
			published, off := h.publicIPs(), h.ingressIn(loc).ID
			require.NoError(t, h.cloud.DisableLoadBalancerPublicInterface(context.Background(), off))

			h.upgrade(func() {
				require.Equal(t, published, h.publicIPs(), "publicIpByLocation during the Update")
			})
			cause, detail, err := h.plane.Unhealthy(context.Background(), h.read())

			require.NoError(t, err)
			assert.Contains(t, cause, "public interface is off", "the cause the status names")
			assert.Contains(t, detail, fmt.Sprintf("load balancer %d in %s", off, loc), "the load balancer the status names")
			assert.Empty(t, h.plane.RolloutBlockers(context.Background(), h.read()), "what keeps the machine configuration's rollout from starting")
			assert.False(t, h.ingressIn(loc).PublicInterface, "the interface a person switched off")
			assert.Empty(t, h.stillStanding(earlier), "the gateways of the earlier list")
			for _, gateway := range controlplane.Locations {
				for _, address := range published {
					assert.Contains(t, h.firewallIn(gateway), address, "the firewall of the gateway in %s", gateway)
				}
			}
			plane, err := h.plane.WithGatewayCA()
			require.NoError(t, err)
			assert.Equal(t, []string{testutil.PublishedAddressArg + published[controlplane.GatewayLocation]},
				testutil.IngressEndpointArgs(t, testutil.Manifest(t, "traefik", h.releaseOf(plane).Components)), "the address Traefik writes on every Ingress")
		})
	}
}

func TestPlane_TheAPILoadBalancersPublicInterfaceHoldsTheUpdateAndTheRolloutWhileItIsOn(t *testing.T) {
	h := newHarness(t, withReports)
	h.built()
	api := h.loadBalancer(controlplane.RoleAPI).ID
	h.cloud.LoadBalancers[api].PublicInterface = true
	want := []string{fmt.Sprintf("load balancer %d's public interface is on, want off", api)}

	assert.Equal(t, want, h.plane.Problems(context.Background(), h.read()), "problems")
	assert.Equal(t, want, h.plane.RolloutBlockers(context.Background(), h.read()), "what keeps the rollout from starting")
}

func TestPlane_AnIngressLoadBalancerHoldsTheUpdateAndTheRolloutOnlyOnceItHasNoAddressWhetherItsPublicInterfaceIsOnOrOff(t *testing.T) {
	for _, loc := range controlplane.Locations {
		for _, on := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s with its interface on %t", loc, on), func(t *testing.T) {
				h := newHarness(t, withReports)
				h.built()
				lb := h.cloud.LoadBalancers[h.ingressIn(loc).ID]
				lb.PublicInterface = on
				want := []string{fmt.Sprintf("load balancer %d in %s has no public address", lb.ID, loc)}

				problems, blockers := h.plane.Problems(context.Background(), h.read()), h.plane.RolloutBlockers(context.Background(), h.read())
				lb.AssignedPublicIPv4 = ""
				problemsWithout, blockersWithout := h.plane.Problems(context.Background(), h.read()), h.plane.RolloutBlockers(context.Background(), h.read())

				assert.Empty(t, problems, "the problems while it has an address")
				assert.Empty(t, blockers, "what keeps the rollout from starting while it has an address")
				assert.Equal(t, want, problemsWithout, "the problems without an address")
				assert.Equal(t, want, blockersWithout, "what keeps the rollout from starting without an address")
			})
		}
	}
}

func TestPlane_AnUpdateRemovesNoGatewayWhileAnIngressLoadBalancerHoldsNoAddress(t *testing.T) {
	for _, loc := range controlplane.Locations {
		t.Run(loc, func(t *testing.T) {
			h, earlier := builtFromAnEarlierList(t, hosting, withReports)
			h.cloud.LoadBalancers[h.ingressIn(loc).ID].AssignedPublicIPv4 = ""

			h.plane.Upgrading = true
			err := h.settle(nil)

			assert.ErrorContains(t, err, "the ingress load balancer in "+loc+" has no public address", "the Update's answer")
			assert.Equal(t, earlier, h.stillStanding(earlier), "the gateways left in place")
		})
	}
}

func TestPlane_AnUpdateOpensEveryIngressLoadBalancerOfAClusterThatHostsNoPlatformWithoutAskingForTraefiksTrust(t *testing.T) {
	h := builtWithOneIngress(t)
	first := h.loadBalancer(controlplane.RoleIngress)

	h.upgrade(func() { h.requireFirstEntranceUnchanged(first) })

	h.requireOpen(first)
}

// atWorkersRepair is hel1's ingress load balancer as the one step that repairs a lost worker finds it.
func (h *harness) atWorkersRepair() controlplane.LoadBalancer {
	h.t.Helper()
	var found []controlplane.LoadBalancer
	h.plane.WorkerStep = func(context.Context) (controlplane.Step, bool, error) {
		return controlplane.Step{What: "repair the lost worker", Run: func(context.Context) error {
			found = append(found, h.ingressIn("hel1"))
			return nil
		}}, len(found) == 0, nil
	}
	require.NoError(h.t, h.converge())
	require.Len(h.t, found, 1, "the repairs of the lost worker")
	return found[0]
}

func TestPlane_AnIngressLoadBalancerLeftHalfMadeIsFinishedOnceTheLostWorkersAreRepaired(t *testing.T) {
	for name, ports := range map[string]int{"with no port": 0, "with port 80 alone": 1, "with both ports and no target": 2} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, hosting, withReports, appsOnWorkers)
			h.built()
			lb := h.cloud.LoadBalancers[h.ingressIn("hel1").ID]
			lb.Services, lb.TargetIPs = lb.Services[:ports:ports], nil
			half := h.ingressIn("hel1")

			atRepair := h.atWorkersRepair()
			require.NoError(t, h.converge())

			assert.Equal(t, half, atRepair, "the load balancer when the lost worker is repaired")
			h.requireOpen(h.loadBalancer(controlplane.RoleIngress))
		})
	}
}

func TestPlane_AnOpenIngressLoadBalancerTakesANewWorkerBeforeALostOneIsRepaired(t *testing.T) {
	h := newHarness(t, hosting, withReports, appsOnWorkers)
	h.built()
	h.plane.WorkerAddresses = []string{workerAddress, "10.0.1.3"}

	assert.Equal(t, h.plane.WorkerAddresses, h.atWorkersRepair().TargetIPs, "the load balancer's targets when the lost worker is repaired")
}

func TestPlane_AnIngressLoadBalancerMissingAWebPortIsAProblemUntilItIsAdded(t *testing.T) {
	h := newHarness(t)
	h.built()
	lb := h.ingressIn("hel1")
	h.cloud.LoadBalancers[lb.ID].Services = lb.Services[:1]

	problems, published := h.problems(), h.publicIPs()
	require.NoError(t, h.converge())

	assert.Equal(t, fmt.Sprintf("load balancer %d serves no port 443", lb.ID), problems)
	assert.NotContains(t, published, "hel1", "publicIpByLocation while the port is missing")
	assert.Empty(t, h.problems(), "the plane's problems once the port is added")
}

func TestPlane_AnIngressLoadBalancerDeletedFromARunningClusterIsAProblemUntilItIsBuiltAgainInItsLocation(t *testing.T) {
	for _, loc := range controlplane.Locations {
		t.Run(loc, func(t *testing.T) {
			h := newHarness(t, hosting, withReports)
			h.built()
			require.NoError(t, h.cloud.DeleteLoadBalancer(context.Background(), h.ingressIn(loc).ID))

			problems := h.problems()
			require.NoError(t, h.converge())

			assert.Equal(t, "no ingress load balancer in "+loc+" carries this subscription's labels", problems)
			assert.Empty(t, h.problems(), "the plane's problems once it is built again")
			h.requireOpen(h.loadBalancer(controlplane.RoleIngress))
		})
	}
}

func TestPlane_AnIngressLoadBalancerStaysEmptyWhileTraefiksTrustCannotBeReadAndTheWaitNamesWhy(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	h.upgrade(func() {})
	unread := errors.New("the cluster repository answered 503")
	h.plane.IngressTrust = func(context.Context) (string, error) { return "", unread }

	err := h.ensure()
	_, waitErr := h.plane.IngressWait(context.Background(), h.read())

	assert.NoError(t, err, "the call, whose block still has steps of its own to take")
	assert.ErrorIs(t, waitErr, unread, "the wait a block reads once no step is left")
	assert.Contains(t, h.problems(), unread.Error(), "the plane's problems")
	h.requireClosed("nbg1", "hel1")
}

func TestPlane_ALostGatewayIsBuiltAgainWhileTraefiksTrustCannotBeRead(t *testing.T) {
	h := builtWithOneIngress(t, hosting)
	h.upgrade(func() {})
	unread := errors.New("the cluster repository answered 503")
	h.plane.IngressTrust = func(context.Context) (string, error) { return "", unread }
	require.NoError(t, h.cloud.DeleteServer(context.Background(), h.gatewayIn("nbg1").ID))

	for range 3 {
		require.NoError(t, h.converge())
		h.now = h.now.Add(reportEvery)
		h.cloud.Advance(h.buildTakes, h.imageTakes)
	}

	assert.Len(t, h.gatewaysIn("nbg1"), 1, "the gateways in nbg1")
	h.requireClosed("nbg1", "hel1")
}
