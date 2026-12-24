package components_test

// The Redis of Argo CD and of Harbor: three servers under Sentinel, one in each of three zones by a rule that binds.

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	redisImage   = "public.ecr.aws/docker/library/redis:8.2.13-alpine@sha256:c2f846a0f0768d6b8049518442de3de14b71e07e12a1450fcb2573602ac0dcf3"
	haproxyImage = "public.ecr.aws/docker/library/haproxy:3.4.10-alpine@sha256:eb760ad68bff4bef110822057c299adf13919dcf21bcd4883e16516e8c7f9388"

	harborSentinels = "harbor-redis-ha-announce-0:26379,harbor-redis-ha-announce-1:26379,harbor-redis-ha-announce-2:26379"
)

var threeZones = []string{"fsn1", "hel1", "nbg1"}

// argoCDOver is Argo CD's manifest in set, spread over zones.
func argoCDOver(t *testing.T, set components.Set, zones ...string) components.Manifest {
	t.Helper()
	spread, err := set.ControllersAcrossZones(zones, zones)
	require.NoError(t, err)
	return testutil.Manifest(t, "argocd", spread.Served)
}

// harborOver is Harbor's manifest on a cluster whose workers stand in zones.
func harborOver(t *testing.T, zones ...string) components.Manifest {
	t.Helper()
	in := harborInputs()
	harbor, err := components.HostingServed().Harbor(&in, harborSubscription, testutil.ToolsImage, snapshotPlatform)
	require.NoError(t, err)
	harbor, err = components.HarborAcrossZones(harbor, zones)
	require.NoError(t, err)
	require.Len(t, harbor, 1, "the manifests Harbor renders")
	return harbor[0]
}

// assertThreeSpread asserts that workload runs three instances over zones zones, by the one zone rule, which binds and
// lets no zone take a second while three stand.
func assertThreeSpread(t *testing.T, workload map[string]any, zones int) {
	t.Helper()
	name := testutil.Field(t, workload, "metadata", "name")
	pod := testutil.Field(t, workload, "spec", "template", "spec")
	rule := map[string]any{"maxSkew": 1, "topologyKey": components.ZoneLabel, "whenUnsatisfiable": "DoNotSchedule", "nodeTaintsPolicy": "Honor",
		"labelSelector": testutil.Field(t, workload, "spec", "selector")}
	if zones >= 3 {
		rule["minDomains"] = 3
	}

	assert.Equal(t, 3, testutil.Field(t, workload, "spec", "replicas"), "the instances of %s", name)
	assert.Equal(t, []any{rule}, testutil.Field(t, pod, "topologySpreadConstraints"), "the zone rule of %s over %d zones", name, zones)
	assert.Contains(t, testutil.Field(t, pod, "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms", "0", "matchExpressions"),
		map[string]any{"key": components.ZoneLabel, "operator": "Exists"}, "the node rule of %s, since the scheduler skips a zone rule on a node with no zone", name)
}

// assertLostInstanceReturns asserts that servers starts each instance without waiting for the one before it, since an
// instance a drain takes would otherwise never return while an earlier one waits for its zone.
func assertLostInstanceReturns(t *testing.T, servers map[string]any) {
	t.Helper()
	assert.Equal(t, "Parallel", testutil.Field(t, servers, "spec", "podManagementPolicy"), "the order %s starts its instances in", testutil.Field(t, servers, "metadata", "name"))
}

func TestControllersAcrossZones_RunsArgoCDsRedisAsThreeServersBehindThreeProxiesOneOfEachInEveryOneOfThreeZones(t *testing.T) {
	for name, set := range map[string]components.Set{"a cluster that hosts no platform": components.Default(), "a hosting cluster": components.HostingServed()} {
		t.Run(name, func(t *testing.T) {
			manifest := argoCDOver(t, set, threeZones...)

			docs := testutil.Documents(t, manifest.Bytes)
			servers, proxies := testutil.Named(t, docs, "StatefulSet", "argocd-redis-ha-server"), testutil.Named(t, docs, "Deployment", "argocd-redis-ha-haproxy")
			assertThreeSpread(t, servers, 3)
			assertThreeSpread(t, proxies, 3)
			assertLostInstanceReturns(t, servers)
			for _, workload := range []map[string]any{servers, proxies} {
				workloadName := testutil.Field(t, workload, "metadata", "name").(string)
				budget := testutil.Named(t, docs, "PodDisruptionBudget", workloadName)
				assert.Equal(t, map[string]any{"maxUnavailable": 2, "selector": testutil.Field(t, workload, "spec", "selector")}, budget["spec"],
					"the disruption budget of %s, under which a node drains while an instance waits for its zone", workloadName)
			}
			assert.Contains(t, manifest.Spread, components.ZoneSpread{Namespace: "argocd", Deployment: "argocd-redis-ha-haproxy", Zones: threeZones})
			assert.Contains(t, manifest.Spread, components.ZoneSpread{Namespace: "argocd", StatefulSet: "argocd-redis-ha-server", Zones: threeZones})
			assert.False(t, manifest.Votes, "whether an Update waits for each instance of a cache Argo CD rebuilds")
			assert.False(t, rendered(t, docs, "Deployment", "argocd-redis"), "the single Redis beside the three")
			assert.False(t, rendered(t, docs, "ConfigMap", "argocd-redis-health-configmap"), "the single Redis' checks")
		})
	}
}

func TestControllersAcrossZones_KeepsArgoCDsSingleRedisBelowThreeZones(t *testing.T) {
	for name, zones := range map[string][]string{"two zones": threeZones[:2], "one zone": threeZones[:1], "no known zone": nil} {
		t.Run(name, func(t *testing.T) {
			docs := testutil.Documents(t, argoCDOver(t, components.Default(), zones...).Bytes)

			assert.Equal(t, 1, testutil.Field(t, testutil.Named(t, docs, "Deployment", "argocd-redis"), "spec", "replicas"))
			assert.False(t, rendered(t, docs, "StatefulSet", "argocd-redis-ha-server"), "three servers, of which two would share a zone")
		})
	}
}

// Argo CD keeps the address it calls, so the Service and the two policies made for the single Redis must lead to the proxies.
func TestControllersAcrossZones_LeadsArgoCDsCallsToTheProxiesAndTheirsToTheServersInTheMeshAndOutside(t *testing.T) {
	docs := testutil.Documents(t, argoCDOver(t, components.Default(), threeZones...).Bytes)
	mesh := testutil.Documents(t, testutil.Manifest(t, "mitstack-mesh-argocd", components.Default().Served, components.Default().Inline).Bytes)
	servers, proxies := testutil.Named(t, docs, "StatefulSet", "argocd-redis-ha-server"), testutil.Named(t, docs, "Deployment", "argocd-redis-ha-haproxy")
	proxyLabels, serverLabels := testutil.Field(t, proxies, "spec", "template", "metadata", "labels"), testutil.Field(t, servers, "spec", "template", "metadata", "labels")

	service := testutil.Named(t, docs, "Service", "argocd-redis")
	assert.Subset(t, proxyLabels, testutil.Field(t, service, "spec", "selector"), "the pods behind the address Argo CD calls")
	assert.Equal(t, "redis", testutil.Field(t, service, "spec", "ports", "0", "targetPort"))
	assert.Equal(t, 6379, testutil.Item(t, testutil.Field(t, proxies, "spec", "template", "spec", "containers", "0"), "redis", "ports")["containerPort"])
	for _, policy := range []map[string]any{testutil.Named(t, docs, "NetworkPolicy", "argocd-redis"), testutil.Named(t, mesh, "NetworkPolicy", "mitstack-argocd-redis-mesh")} {
		selector := testutil.Field(t, policy, "spec", "podSelector", "matchLabels")
		assert.Subset(t, proxyLabels, selector, "the pods %v admits Argo CD to", testutil.Field(t, policy, "metadata", "name"))
		assert.NotSubset(t, serverLabels, selector, "the servers take calls from the proxies alone")
	}

	policy := testutil.Named(t, docs, "NetworkPolicy", "argocd-redis-ha-network-policy")
	assert.Subset(t, serverLabels, testutil.Field(t, policy, "spec", "podSelector", "matchLabels"), "the pods of the servers' policy")
	for _, tc := range []struct {
		direction, peer string
		labels          any
		ports           []int
	}{
		{"ingress", "from", proxyLabels, []int{6379, 26379, 15008}},
		{"ingress", "from", serverLabels, []int{6379, 26379, 15008}},
		{"egress", "to", serverLabels, []int{6379, 26379, 15008}},
	} {
		var open []int
		for _, rule := range testutil.Field(t, policy, "spec", tc.direction).([]any) {
			if slices.ContainsFunc(testutil.Field(t, rule, tc.peer).([]any), func(peer any) bool {
				selector, _ := peer.(map[string]any)["podSelector"].(map[string]any)
				return selector != nil && peer.(map[string]any)["namespaceSelector"] == nil && contains(tc.labels, testutil.Field(t, selector, "matchLabels"))
			}) {
				for _, port := range testutil.Field(t, rule, "ports").([]any) {
					open = append(open, testutil.Field(t, port, "port").(int))
				}
			}
		}
		for _, port := range tc.ports {
			assert.Contains(t, open, port, "the ports of the servers' %s for pods labelled %v, of which the mesh takes 15008", tc.direction, tc.labels)
		}
	}
}

// contains is whether labels hold each label of selector.
func contains(labels, selector any) bool {
	for key, value := range selector.(map[string]any) {
		if labels.(map[string]any)[key] != value {
			return false
		}
	}
	return true
}

// A proxy that kept a session with a server that no longer leads would refuse Argo CD's writes until the session ends.
func TestControllersAcrossZones_HasEachProxyOfArgoCDsRedisCutItsSessionsWithAServerThatNoLongerLeads(t *testing.T) {
	docs := testutil.Documents(t, argoCDOver(t, components.Default(), threeZones...).Bytes)

	config := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "argocd-redis-ha-configmap"), "data", "haproxy.cfg").(string)

	servers := regexp.MustCompile(`(?m)^\s*server R\d \S+:6379 .*$`).FindAllString(config, -1)
	require.Len(t, servers, 3, "the servers a proxy passes a session to")
	for _, server := range servers {
		assert.True(t, strings.HasSuffix(server, " on-marked-down shutdown-sessions"), "the line %q", server)
	}
}

func TestControllersAcrossZones_KeepsArgoCDsRedisBehindThePasswordArgoCDMakes(t *testing.T) {
	docs := testutil.Documents(t, argoCDOver(t, components.Default(), threeZones...).Bytes)

	assert.False(t, rendered(t, docs, "Secret", "argocd-redis"), "a password in the release")
	for _, workload := range []map[string]any{testutil.Named(t, docs, "StatefulSet", "argocd-redis-ha-server"), testutil.Named(t, docs, "Deployment", "argocd-redis-ha-haproxy")} {
		pod := testutil.Field(t, workload, "spec", "template", "spec")
		assert.Equal(t, map[string]any{"secretKeyRef": map[string]any{"name": "argocd-redis", "key": "auth"}},
			testutil.Item(t, testutil.Field(t, pod, "containers", "0"), "AUTH", "env")["valueFrom"], "the password of %v", testutil.Field(t, workload, "metadata", "name"))
		assert.Equal(t, false, testutil.Field(t, pod, "automountServiceAccountToken"), "a token no container uses")
	}
}

func TestControllersAcrossZones_PlacesArgoCDsRedisServersAndProxiesOnTheNodesItsSingleRedisMayUse(t *testing.T) {
	keptOff, err := components.HostingServed().KeepOffControlPlane()
	require.NoError(t, err)
	for name, tc := range map[string]struct {
		set       components.Set
		tolerates bool
	}{
		"a cluster whose first worker the release orders": {components.HostingServed(), true},
		"a cluster with workers of its own":               {keptOff, false},
	} {
		t.Run(name, func(t *testing.T) {
			docs := testutil.Documents(t, argoCDOver(t, tc.set, threeZones...).Bytes)

			for _, workload := range []map[string]any{testutil.Named(t, docs, "StatefulSet", "argocd-redis-ha-server"), testutil.Named(t, docs, "Deployment", "argocd-redis-ha-haproxy")} {
				pod := testutil.Field(t, workload, "spec", "template", "spec").(map[string]any)
				assert.Equal(t, tc.tolerates, testutil.ToleratesControlPlane(pod), "whether %v tolerates the control-plane taint", testutil.Field(t, workload, "metadata", "name"))
				assert.Contains(t, testutil.Field(t, pod, "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms", "0", "matchExpressions"),
					map[string]any{"key": components.BurstLabel, "operator": "DoesNotExist"}, "the node rule that keeps %v off a burst member", testutil.Field(t, workload, "metadata", "name"))
			}
		})
	}
}

// A gateway mirrors the images of Set.Images and HarborImages, before a cluster's zones are known.
func TestImages_HoldTheRedisAndTheProxyOfThreeZonesByTheirPinnedDigests(t *testing.T) {
	images, err := components.Default().Images()
	require.NoError(t, err)
	var refs []string
	for _, image := range images {
		refs = append(refs, image.Ref())
	}

	assert.Contains(t, refs, redisImage)
	assert.Contains(t, refs, haproxyImage)
	assert.Contains(t, components.HarborImages(), redisImage)
	for name, manifest := range map[string]components.Manifest{"Argo CD over three zones": argoCDOver(t, components.Default(), threeZones...),
		"Argo CD in one": argoCDOver(t, components.Default(), threeZones[:1]...), "Harbor": harborOver(t, threeZones...)} {
		ran, err := manifest.Images()
		require.NoError(t, err)
		redis := 0
		for _, image := range ran {
			if strings.Contains(image.Ref(), "/redis:") || strings.Contains(image.Ref(), "/haproxy:") {
				assert.Contains(t, []string{redisImage, haproxyImage}, image.Ref(), "the images of %s", name)
				redis++
			}
		}
		assert.Positive(t, redis, "the Redis images of %s", name)
	}
}

func TestHarborAcrossZones_RunsHarborsRedisAsThreeServersOneInEveryOneOfThreeZonesUnderABudgetThatKeepsItsMajority(t *testing.T) {
	for _, tc := range []struct {
		name  string
		zones []string
	}{
		{"three zones, one named twice", []string{"nbg1", "fsn1", "hel1", "nbg1"}}, {"two zones", threeZones[:2]}, {"one zone", threeZones[:1]}, {"no known zone", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := harborOver(t, tc.zones...)

			docs := testutil.Documents(t, manifest.Bytes)
			servers := testutil.Named(t, docs, "StatefulSet", "harbor-redis-ha-server")
			assertLostInstanceReturns(t, servers)
			var spread []components.ZoneSpread
			switch zones := len(slices.Compact(slices.Sorted(slices.Values(tc.zones)))); zones {
			case 3:
				spread = []components.ZoneSpread{{Namespace: "harbor", StatefulSet: "harbor-redis-ha-server", Zones: threeZones}}
				assertThreeSpread(t, servers, zones)
			case 2:
				assertThreeSpread(t, servers, zones)
			default:
				assert.Equal(t, 3, testutil.Field(t, servers, "spec", "replicas"))
				assert.Nil(t, testutil.Field(t, servers, "spec", "template", "spec").(map[string]any)["topologySpreadConstraints"], "a zone rule without zones to spread over")
			}
			assert.Equal(t, spread, manifest.Spread)
			assert.True(t, manifest.Votes, "whether an Update waits for each instance of a Redis that keeps jobs and sessions")
			budgets := slices.DeleteFunc(testutil.Kind(docs, "PodDisruptionBudget"), func(budget map[string]any) bool {
				return !contains(testutil.Field(t, servers, "spec", "template", "metadata", "labels"), testutil.Field(t, budget, "spec", "selector", "matchLabels"))
			})
			require.Len(t, budgets, 1, "the budgets of one pod, since Kubernetes evicts none under two")
			assert.Equal(t, 1, testutil.Field(t, budgets[0], "spec", "maxUnavailable"), "how many servers a drain may take, of which two choose the one that writes")
		})
	}
}

// Each part of Harbor asks the three Sentinels which server writes, so no address names one server.
func TestHarbor_FindsTheRedisThatWritesThroughItsThreeSentinels(t *testing.T) {
	docs := testutil.Documents(t, harborOver(t, threeZones...).Bytes)
	url := func(database string) string { return "redis+sentinel://:@" + harborSentinels + "/harbor/" + database }

	core := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "harbor-core"), "data").(map[string]any)
	jobservice := testutil.Documents(t, []byte(testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "harbor-jobservice"), "data", "config.yml").(string)))[0]
	registry := testutil.Documents(t, []byte(testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "harbor-registry"), "data", "config.yml").(string)))[0]

	assert.Equal(t, url("0?idle_timeout_seconds=30"), core["_REDIS_URL_CORE"], "where the core keeps its sessions")
	assert.Equal(t, url("2?idle_timeout_seconds=30"), core["_REDIS_URL_REG"], "where the core reads the registry's cache")
	assert.Equal(t, url("1"), testutil.Field(t, jobservice, "worker_pool", "redis_pool", "redis_url"), "where the jobs queue")
	assert.Equal(t, harborSentinels, testutil.Field(t, registry, "redis", "addr"))
	assert.Equal(t, "harbor", testutil.Field(t, registry, "redis", "sentinelMasterSet"))
	for i, service := range strings.Split(harborSentinels, ",") {
		name, _, _ := strings.Cut(service, ":")
		assert.Equal(t, 26379, testutil.Item(t, testutil.Named(t, docs, "Service", name), "tcp-sentinel", "spec", "ports")["port"], "the Sentinel of server %d", i)
	}
	assert.False(t, rendered(t, docs, "StatefulSet", "harbor-redis"), "the single Redis beside the three")
	assert.False(t, rendered(t, docs, "Service", "harbor-redis"), "the single Redis' address")
}
