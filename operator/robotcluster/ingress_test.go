package robotcluster_test

// An upgrade opens the ingress load balancers it adds once a later node report reads every Traefik trusting them.

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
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

// hostingWithOneIngress is a hosting cluster an earlier release built, whose Traefik trusts its one load balancer, in fsn1.
func hostingWithOneIngress(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := subscribedOnHel1(t, append(opts, hostsPlatform(t))...)
	for _, loc := range controlplane.Locations[1:] {
		require.NoError(t, e.Cloud.DeleteLoadBalancer(t.Context(), ingressIn(e, loc).ID))
	}
	require.True(t, mainTrustsEach(e), "Traefik's manifest as this release commits it")
	e.GitHub.Plant(e.Repo(), traefikFile, strings.ReplaceAll(e.GitHub.RepoFiles(e.Repo())[traefikFile], trustsEach, trustsFirst))
	relabelGateways(e, "an-earlier-list")
	e.Progress()
	return e
}

// carriedToMain is hostingWithOneIngress upgraded until main's Traefik trusts each load balancer, which no report read yet.
func carriedToMain(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := hostingWithOneIngress(t, opts...)
	_, last := e.DrivenUntil("upgrade", func() bool { return mainTrustsEach(e) })
	require.NoError(t, last.Err(), "the upgrade")
	require.True(t, mainTrustsEach(e), "Traefik's manifest on main after the upgrade: %s", last.Detail)
	return e
}

func openLocations(e *robotclustertest.Env) []string {
	_, st := planeAndState(e)
	return slices.DeleteFunc(slices.Clone(controlplane.Locations), func(loc string) bool {
		lb, _ := st.LoadBalancerIn(controlplane.RoleIngress, loc)
		return len(lb.Services) == 0
	})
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
	assert.JSONEq(t, `{"fsn1":"`+ingressLoadBalancer(e).AssignedPublicIPv4+`"}`, obs.Outputs["publicIpByLocation"], "publicIpByLocation before the upgrade")
}

func TestUpgrade_AddsTheMissingIngressLoadBalancersAndOpensThemOnlyOnceMainsTrustReadsBackWhileTheFirstServesUnchanged(t *testing.T) {
	t.Parallel()
	e := hostingWithOneIngress(t)
	first := ingressLoadBalancer(e)

	upgrade, settled := e.DrivenUntil("upgrade", func() bool {
		require.Equal(t, first, ingressLoadBalancer(e), "the ingress load balancer visitors already use")
		if len(openLocations(e)) > 1 {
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
	assert.JSONEq(t, `{"fsn1":"`+first.AssignedPublicIPv4+`","nbg1":"`+ingressIn(e, "nbg1").AssignedPublicIPv4+`","hel1":"`+ingressIn(e, "hel1").AssignedPublicIPv4+`"}`,
		obs.Outputs["publicIpByLocation"], "publicIpByLocation after the upgrade")
	assertTraefikTrustsOnlyTheIngressLoadBalancers(e, "after the upgrade")
	assert.True(t, publishesIngressAddress(e), "each Ingress still names the first load balancer's address")
}

func TestUpgrade_FinishesWhileOneIngressLoadBalancersPublicInterfaceIsOffAndPublishesTheSameAddressesOnceItIsOn(t *testing.T) {
	t.Parallel()
	for _, loc := range controlplane.Locations {
		t.Run(loc, func(t *testing.T) {
			t.Parallel()
			e := hostingOnHel1(t)
			before := e.Observe().Outputs["publicIpByLocation"]
			relabelGateways(e, "an-earlier-list")
			off := ingressIn(e, loc).ID
			require.NoError(t, e.Cloud.DisableLoadBalancerPublicInterface(t.Context(), off))
			replaced := func() bool {
				return len(gatewayRows(e)) == len(controlplane.Locations) &&
					!slices.ContainsFunc(gatewayRows(e), func(row string) bool { return strings.Contains(row, "an-earlier-list") })
			}

			_, last := e.DrivenUntil("upgrade", replaced)
			during := e.Observe()
			e.Cloud.LoadBalancers[off].PublicInterface = true
			final := e.SettleHooks(nil)
			after := e.Observe()

			require.NoError(t, last.Err(), "the upgrade while the interface is off")
			require.True(t, replaced(), "the gateways after the upgrade: %v", gatewayRows(e))
			assert.Contains(t, during.StatusDetail, fmt.Sprintf("load balancer %d's public interface is off", off), "what the cluster reads while the interface is off")
			assert.NoError(t, final.Err(), "the settle once the interface is on")
			assert.Equal(t, contract.Present, after.State, "the cluster once the interface is on: %s", after.StatusDetail)
			assert.JSONEq(t, before, after.Outputs["publicIpByLocation"], "publicIpByLocation")
			assert.True(t, publishesIngressAddress(e), "each Ingress still names the first load balancer's address")
		})
	}
}

func TestUpgrade_KeepsTheNewIngressLoadBalancersEmptyAndReadsUnknownUntilANodeReportProvesEveryTraefiksTrust(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		traefik robotclustertest.AppState
		want    string
	}{
		"one node still runs the earlier Traefik": {robotclustertest.AppState{Health: "Progressing", Sync: "Synced"}, "reads Synced and Progressing"},
		"Argo CD has not applied the manifest":    {robotclustertest.AppState{Health: "Healthy", Sync: "OutOfSync"}, "reads OutOfSync and Healthy"},
		"the sync that applies it failed":         {robotclustertest.AppState{Health: "Healthy", Sync: "Synced", LastSync: "Failed"}, "reads Synced and Healthy with its last sync Failed"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := carriedToMain(t)
			first := ingressLoadBalancer(e)
			e.Apps = map[string]robotclustertest.AppState{traefikApp: tc.traefik}
			e.Progress()

			redriven, waiting, obs := e.Post("subscribe"), e.Post("validate"), e.Observe()
			held := openLocations(e)
			e.Apps = nil
			final := e.SettleHooks(nil)

			require.NoError(t, redriven.Err(), "a subscribe while the trust is unproven")
			assert.Equal(t, []string{"fsn1"}, held, "the locations whose ingress load balancer serves while the trust is unproven")
			assert.Equal(t, contract.Unknown, obs.State, "the cluster while the trust is unproven")
			assert.Nil(t, obs.Unhealthy, "no failure is named while the trust is unproven")
			assert.Contains(t, obs.StatusDetail, ingressEmpty, "what the cluster waits on")
			assert.Contains(t, obs.StatusDetail, "the Application component-traefik "+tc.want, "why the trust is unproven")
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

func TestSubscribe_RepairsEveryWorkerBeforeItAnswersWhyAnIngressLoadBalancerCannotBeAddedOrOpened(t *testing.T) {
	t.Parallel()
	for want, stop := range map[string]func(e *robotclustertest.Env){
		"reading whether every Traefik trusts the ingress load balancers": func(e *robotclustertest.Env) {
			e.AppRevision = map[string]string{traefikApp: strings.Repeat("0", 40)}
		},
		"creating the cluster's ingress load balancer in nbg1: resource_limit_exceeded": func(e *robotclustertest.Env) {
			delete(e.Cloud.LoadBalancers, ingressIn(e, "nbg1").ID)
			e.Cloud.LoadBalancerLimit = len(e.Cloud.LoadBalancers)
		},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()
			e := carriedToMain(t, withCloudPool("cpx32", "fsn1", 1))
			stop(e)
			e.Now = e.Now.Add(report.Interval)
			e.Progress()
			e.Robot.EditServer(hel1Server, func(_ *robottest.Server, st *robottest.State) { st.Name = "" })
			require.NoError(t, e.Cloud.DeleteServer(t.Context(), cloudWorkers(e)[0].ID))

			repaired, rebuilt, last := e.Ensure(), e.Ensure(), e.Ensure()

			assert.NoError(t, errors.Join(repaired, rebuilt), "the subscribes with a worker's step left")
			assert.Equal(t, robotcluster.RobotName(hel1Sub), e.Robot.State(hel1Server).Name, "the dedicated worker's name in Robot")
			assert.Len(t, cloudWorkers(e), 1, "the Cloud workers")
			assert.ErrorContains(t, last, want, "the subscribe with no worker's step left")
		})
	}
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
		return robotReading(t, e, robotcluster.Located(robotcluster.ResourceIngressLoadBalancer, loc))
	}

	empty := reading("hel1")
	e.SettleHooks(nil)

	assert.Equal(t, contract.Present, empty.State, "the empty load balancer: %s", empty.StatusDetail)
	assert.Equal(t, "private", empty.Outputs["exposure"], "whether the empty load balancer's address should answer")
	for _, loc := range controlplane.Locations {
		got := reading(loc)
		assert.Equal(t, contract.Present, got.State, "the ingress load balancer in %s: %s", loc, got.StatusDetail)
		assert.Equal(t, map[string]string{"publicIp": ingressIn(e, loc).AssignedPublicIPv4, "exposure": "public"}, got.Outputs, "the outputs of the ingress load balancer in %s", loc)
	}
	open := e.Cloud.LoadBalancers[ingressIn(e, "hel1").ID]
	open.TargetSelectors, open.TargetIPs = nil, nil
	assert.Equal(t, "public", reading("hel1").Outputs["exposure"], "whether an address that listens with no target behind it should answer")
}
