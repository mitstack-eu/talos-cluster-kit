package robotcluster_test

// An upgrade opens the ingress load balancers it adds once a node report made after the change reads every Traefik on a
// manifest that trusts them.

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	traefikApp   = rollout.ApplicationPrefix + "traefik"
	trustsFirst  = "proxyProtocol.trustedIPs=10.0.0.4/32"
	trustsEach   = trustsFirst + ",10.0.0.242/32,10.0.0.243/32"
	ingressEmpty = "in nbg1 takes no visitor until every Traefik trusts it: "
)

func mainTrustsEach(e *robotclustertest.Env) bool {
	return strings.Contains(e.GitHub.RepoFiles(e.Repo())[traefikFile], trustsEach)
}

// hostingWithOneIngress is a hosting cluster an earlier release built, with one ingress load balancer, in fsn1, which
// its Traefik trusts alone.
func hostingWithOneIngress(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := hostingOnHel1(t)
	for _, loc := range controlplane.Locations[1:] {
		require.NoError(t, e.Cloud.DeleteLoadBalancer(t.Context(), ingressIn(e, loc).ID))
	}
	require.True(t, mainTrustsEach(e), "Traefik's manifest as this release commits it")
	e.GitHub.Plant(e.Repo(), traefikFile, strings.ReplaceAll(e.GitHub.RepoFiles(e.Repo())[traefikFile], trustsEach, trustsFirst))
	relabelGateways(e, "an-earlier-list")
	e.Progress()
	return e
}

// carriedToMain is hostingWithOneIngress with its upgrade driven until main holds a Traefik that trusts each ingress
// load balancer, which no node report has read yet.
func carriedToMain(t *testing.T) *robotclustertest.Env {
	t.Helper()
	e := hostingWithOneIngress(t)
	_, last := e.DrivenUntil("upgrade", func() bool { return mainTrustsEach(e) })
	require.NoError(t, last.Err(), "the upgrade")
	require.True(t, mainTrustsEach(e), "Traefik's manifest on main after the upgrade: %s", last.Detail)
	return e
}

func openLocations(e *robotclustertest.Env) (open []string) {
	for _, loc := range controlplane.Locations {
		if len(ingressIn(e, loc).Services) > 0 {
			open = append(open, loc)
		}
	}
	return open
}

func TestObserve_ReadsAClusterAnEarlierReleaseBuiltWithOneIngressLoadBalancerPresentUntilItsUpgrade(t *testing.T) {
	t.Parallel()
	e := hostingWithOneIngress(t)
	writes := e.Cloud.Writes()

	redriven := e.Post("subscribe")
	obs := e.Observe()

	require.NoError(t, redriven.Err(), "a subscribe before the upgrade")
	assert.Equal(t, writes, e.Cloud.Writes(), "the Cloud writes of a subscribe before the upgrade")
	assert.Equal(t, contract.Present, obs.State, "the cluster before its upgrade: %s", obs.StatusDetail)
	assert.JSONEq(t, `{"fsn1":"`+ingressLoadBalancer(e).PublicIPv4+`"}`, obs.Outputs["publicIpByLocation"], "publicIpByLocation before the upgrade")
}

func TestUpgrade_AddsTheMissingIngressLoadBalancersAndOpensThemOnlyOnceMainsTrustReadsBackWhileTheFirstServesUnchanged(t *testing.T) {
	t.Parallel()
	e := hostingWithOneIngress(t)
	first := ingressLoadBalancer(e)
	added := func() []controlplane.LoadBalancer {
		_, st := planeAndState(e)
		return slices.DeleteFunc(st.LoadBalancers[controlplane.RoleIngress], func(lb controlplane.LoadBalancer) bool { return lb.ID == first.ID })
	}

	upgrade, settled := e.DrivenUntil("upgrade", func() bool {
		require.Equal(t, first, ingressLoadBalancer(e), "the ingress load balancer visitors already use")
		if open := slices.ContainsFunc(added(), func(lb controlplane.LoadBalancer) bool { return len(lb.Services) > 0 }); open {
			require.True(t, mainTrustsEach(e), "a load balancer opened while main holds a Traefik that trusts the first alone")
			require.Empty(t, slices.DeleteFunc(gatewayRows(e), func(row string) bool { return !strings.Contains(row, "an-earlier-list") }), "a load balancer opened while an earlier gateway stood")
		}
		return false
	})
	obs := e.Observe()

	require.NoError(t, upgrade.Err(), "the upgrade")
	require.Equal(t, http.StatusOK, settled.Status, "the settle check: %s", settled.Detail)
	assert.False(t, settled.Pending, "the settle check: %s", settled.Detail)
	assert.Equal(t, contract.Present, obs.State, "the cluster after its upgrade: %s", obs.StatusDetail)
	assert.Equal(t, controlplane.Locations, openLocations(e), "the locations whose ingress load balancer serves")
	assert.JSONEq(t, `{"fsn1":"`+first.PublicIPv4+`","nbg1":"`+ingressIn(e, "nbg1").PublicIPv4+`","hel1":"`+ingressIn(e, "hel1").PublicIPv4+`"}`,
		obs.Outputs["publicIpByLocation"], "publicIpByLocation after the upgrade")
	assertTraefikTrustsOnlyTheIngressLoadBalancers(e, "after the upgrade")
	assert.True(t, publishesIngressAddress(e), "each Ingress still names the first load balancer's address")
}

func TestUpgrade_KeepsTheNewIngressLoadBalancersEmptyAndReadsUnknownUntilANodeReportProvesEveryTraefiksTrust(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		unprove func(e *robotclustertest.Env)
		want    string
	}{
		{"one node still runs the earlier Traefik", func(e *robotclustertest.Env) { e.AppHealth = map[string]string{traefikApp: "Progressing"} },
			"the Application component-traefik reads Synced and Progressing"},
		{"a Traefik does not run", func(e *robotclustertest.Env) { e.AppHealth = map[string]string{traefikApp: "Degraded"} },
			"the Application component-traefik reads Synced and Degraded"},
		{"Argo CD has not applied the manifest", func(e *robotclustertest.Env) {
			e.Apps = map[string]robotclustertest.AppState{traefikApp: {Health: "Healthy", Sync: "OutOfSync"}}
		}, "the Application component-traefik reads OutOfSync and Healthy"},
		{"the sync that applies it failed", func(e *robotclustertest.Env) {
			e.Apps = map[string]robotclustertest.AppState{traefikApp: {Health: "Healthy", Sync: "Synced", LastSync: "Failed"}}
		}, "reads Synced and Healthy with its last sync Failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := carriedToMain(t)
			first := ingressLoadBalancer(e)
			tc.unprove(e)
			e.Progress()

			redriven, waiting, obs := e.Post("subscribe"), e.Post("validate"), e.Observe()
			held := openLocations(e)
			e.AppHealth, e.Apps = nil, nil
			final := e.SettleHooks(nil)

			require.NoError(t, redriven.Err(), "a subscribe while the trust is unproven")
			assert.Equal(t, []string{"fsn1"}, held, "the locations whose ingress load balancer serves while the trust is unproven")
			assert.Equal(t, contract.Unknown, obs.State, "the cluster while the trust is unproven")
			assert.Nil(t, obs.Unhealthy, "no failure is named while the trust is unproven")
			assert.Contains(t, obs.StatusDetail, ingressEmpty, "what the cluster waits on")
			assert.Contains(t, obs.StatusDetail, tc.want, "why the trust is unproven")
			assert.True(t, waiting.Pending, "the settle check while the trust is unproven: %s", waiting.Detail)
			assert.False(t, waiting.Redrive, "a subscribe asked for that would change nothing: %s", waiting.Detail)
			assert.False(t, final.Pending || final.Err() != nil, "the settle once the trust is proven: %s", final.Detail)
			assert.Equal(t, controlplane.Locations, openLocations(e), "the locations whose ingress load balancer serves once the trust is proven")
			assert.Equal(t, first, ingressLoadBalancer(e), "the ingress load balancer visitors already use")
		})
	}
}

func TestUpgrade_TakesNoProofOfTraefiksTrustFromAReportMadeBeforeTheChangeOrOnAnEarlierRevision(t *testing.T) {
	t.Parallel()
	e := carriedToMain(t)
	before := e.Reports[len(e.Reports)-1]

	require.NoError(t, e.Post("subscribe").Err(), "a subscribe while the newest report predates the change")
	onEarlierReport, atEarlierReport := openLocations(e), e.Observe().StatusDetail
	e.GitHub.Plant(e.Repo(), "docs/pushed-after.md", "pushed after the carriage\n")
	pushed := e.GitHub.Head(e.Repo())
	e.GitHub.Plant(e.Repo(), traefikFile, strings.ReplaceAll(e.GitHub.RepoFiles(e.Repo())[traefikFile], trustsEach, trustsFirst))
	earlier := e.GitHub.Head(e.Repo())
	e.GitHub.Plant(e.Repo(), traefikFile, strings.ReplaceAll(e.GitHub.RepoFiles(e.Repo())[traefikFile], trustsFirst, trustsEach))
	e.Now = e.Now.Add(report.Interval)
	e.Progress()
	e.AppRevision = map[string]string{traefikApp: earlier}
	require.NoError(t, e.Post("subscribe").Err(), "a subscribe while Traefik's Application last synced an earlier revision")
	onEarlierRevision, atEarlierRevision := openLocations(e), e.Observe().StatusDetail
	e.AppRevision = map[string]string{traefikApp: pushed}
	final := e.SettleHooks(nil)

	assert.Equal(t, []string{"fsn1"}, onEarlierReport, "the locations that serve on a report made before the change")
	assert.Contains(t, atEarlierReport, "the newest node report was made at "+before.ReceivedAt.UTC().Format("2006-01-02T15:04:05Z"), "why the earlier report is no proof")
	assert.Equal(t, []string{"fsn1"}, onEarlierRevision, "the locations that serve on Traefik's earlier revision")
	assert.Contains(t, atEarlierRevision, "last synced revision "+earlier+", whose Traefik trusts 10.0.0.4 alone", "why the earlier revision is no proof")
	assert.NoError(t, final.Err(), "the settle once Traefik's Application synced a revision that trusts each")
	assert.Equal(t, controlplane.Locations, openLocations(e), "the locations that serve on a revision before main's head that trusts each")
}

func TestObserve_NamesTheEmptyIngressLoadBalancerWhileTheNextSubscribeWouldBeRefused(t *testing.T) {
	t.Parallel()
	e := carriedToMain(t)
	e.NoRobotLogin = true

	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "the cluster with an empty load balancer: %s", obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, ingressEmpty+"the next subscribe refuses with missing-robot-access: ", "why the load balancer stays empty")
	assert.False(t, obs.Redrive, "a subscribe asked for that would be refused")
}

func TestValidate_ReadsTheIngressLoadBalancerOfEachLocationAndGivesItsAddressAsPublicOnlyOnceItListens(t *testing.T) {
	t.Parallel()
	e := carriedToMain(t)
	reading := func(loc string) contract.Observation {
		o, ok := e.Cluster.Observers()[robotcluster.Located(robotcluster.ResourceIngressLoadBalancer, loc)]
		require.True(t, ok, "an observer of the ingress load balancer in %s", loc)
		obs, err := o.ObserveResource(t.Context(), contract.ResourceRef{Desired: e.Desired()})
		require.NoError(t, err)
		return obs
	}

	empty := reading("hel1")
	e.SettleHooks(nil)

	assert.Equal(t, contract.Present, empty.State, "the empty load balancer: %s", empty.StatusDetail)
	assert.Equal(t, "private", empty.Outputs["exposure"], "whether the empty load balancer's address should answer")
	for _, loc := range controlplane.Locations {
		got := reading(loc)
		assert.Equal(t, contract.Present, got.State, "the ingress load balancer in %s: %s", loc, got.StatusDetail)
		assert.Equal(t, map[string]string{"publicIp": ingressIn(e, loc).PublicIPv4, "exposure": "public"}, got.Outputs, "the outputs of the ingress load balancer in %s", loc)
	}
	open := e.Cloud.LoadBalancers[ingressIn(e, "hel1").ID]
	open.TargetSelectors, open.TargetIPs = nil, nil
	assert.Equal(t, "public", reading("hel1").Outputs["exposure"], "whether an address that listens with no target behind it should answer")
}
