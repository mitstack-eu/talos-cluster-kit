package components_test

// A cluster that runs the hosting set runs block-kit's egress guard, the one way out for a copy in a guard-only
// namespace, and lets the node report's policy writer change the guard's own objects alone.

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// releasedGuard is the image block-kit's v0.102.0 release published for the guard.
const releasedGuard = "ghcr.io/mitstack-eu/egress-guard:v0.102.0@sha256:1e03fe0cddd287f2eeb30c46194ccb0bec50242debd76b3f2d398a4892446286"

func guardDocs(t *testing.T) []map[string]any {
	t.Helper()
	return testutil.Documents(t, testutil.Manifest(t, "mitstack-egress-guard", components.HostingServed().Served).Bytes)
}

func TestHostingServed_RunsTwoReplicasOfTheReleasedGuardImageByDigest(t *testing.T) {
	guard := testutil.Named(t, guardDocs(t), "Deployment", components.EgressGuardName)

	assert.Equal(t, components.EgressGuardNamespace, testutil.Field(t, guard, "metadata", "namespace"))
	assert.EqualValues(t, 2, testutil.Field(t, guard, "spec", "replicas"), "two replicas, so a copy keeps its way out through one node's loss")
	containers := testutil.Field(t, guard, "spec", "template", "spec", "containers").([]any)
	require.Len(t, containers, 1)
	assert.Equal(t, releasedGuard, testutil.Field(t, containers[0], "image"))
	assert.Equal(t, releasedGuard, components.EgressGuardImage)
}

func TestHostingServed_RunsTheGuardWithTheKitsHardenedPodSettingsAndNoKubernetesToken(t *testing.T) {
	pod := testutil.Field(t, testutil.Named(t, guardDocs(t), "Deployment", components.EgressGuardName), "spec", "template", "spec")
	container := testutil.Field(t, pod, "containers").([]any)[0]

	assert.Equal(t, false, testutil.Field(t, pod, "automountServiceAccountToken"), "the guard calls no Kubernetes API")
	assert.Equal(t, true, testutil.Field(t, pod, "securityContext", "runAsNonRoot"))
	assert.Equal(t, "RuntimeDefault", testutil.Field(t, pod, "securityContext", "seccompProfile", "type"))
	assert.Equal(t, false, testutil.Field(t, container, "securityContext", "allowPrivilegeEscalation"))
	assert.Equal(t, true, testutil.Field(t, container, "securityContext", "readOnlyRootFilesystem"))
	assert.Equal(t, []any{"ALL"}, testutil.Field(t, container, "securityContext", "capabilities", "drop"))
	assert.NotNil(t, testutil.Field(t, container, "resources", "limits", "cpu"), "the resource-limit policy judges the guard's namespace")
	assert.NotNil(t, testutil.Field(t, container, "resources", "limits", "memory"))
}

// The guard starts only once the policy writer has filled every setting, so it never serves without its deny list.
func TestHostingServed_StartsTheGuardOnlyFromEveryRequiredKeyOfTheSettingsThePolicyWriterFills(t *testing.T) {
	container := testutil.Field(t, testutil.Named(t, guardDocs(t), "Deployment", components.EgressGuardName), "spec", "template", "spec", "containers").([]any)[0]
	byKey := map[string]bool{}
	for _, e := range testutil.Field(t, container, "env").([]any) {
		ref, _ := testutil.Field(t, e, "valueFrom", "configMapKeyRef").(map[string]any)
		if ref == nil {
			continue
		}
		assert.Equal(t, components.EgressGuardName, ref["name"])
		assert.NotEqual(t, true, ref["optional"], "a missing key keeps the guard from starting")
		byKey[ref["key"].(string)] = true
	}
	assert.Equal(t, map[string]bool{components.EgressGuardOriginKey: true, components.EgressGuardSubscriptionKey: true, components.EgressGuardDenyKey: true}, byKey)
	assert.Contains(t, testutil.Field(t, container, "args"), "-deny=$(MITSTACK_DENY_RANGES)")
}

func TestEgressGuardAddress_IsTheGuardServicesClusterNameOnItsTunnelPort(t *testing.T) {
	service := testutil.Named(t, guardDocs(t), "Service", components.EgressGuardName)
	port := testutil.Field(t, service, "spec", "ports").([]any)[0]

	assert.EqualValues(t, components.EgressGuardPort, testutil.Field(t, port, "port"))
	assert.Equal(t, "mitstack-egress-guard.mitstack-egress.svc.cluster.local:"+strconv.Itoa(components.EgressGuardPort), components.EgressGuardAddress)
}

func TestHostingServed_LetsThePolicyWriterChangeTheGuardsOwnObjectsAlone(t *testing.T) {
	docs := guardDocs(t)
	role := testutil.Named(t, docs, "Role", components.EgressPolicyWriter)
	binding := testutil.Named(t, docs, "RoleBinding", components.EgressPolicyWriter)

	assert.Equal(t, components.EgressGuardNamespace, testutil.Field(t, role, "metadata", "namespace"))
	for _, rule := range testutil.Field(t, role, "rules").([]any) {
		names := testutil.Field(t, rule, "resourceNames").([]any)
		assert.Len(t, names, 1, "each rule names one object: %v", rule)
		assert.Contains(t, []any{components.EgressGuardName, components.EgressGuardTokenSecret}, names[0])
		assert.Subset(t, []any{"create", "patch"}, testutil.Field(t, rule, "verbs"), "no read, list, watch or delete: %v", rule)
	}
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-node-report", "namespace": components.SnapshotNamespace}},
		testutil.Field(t, binding, "subjects"))
}

func guardFlows(t *testing.T) (map[string]testutil.CiliumEndpoint, []map[string]any) {
	t.Helper()
	flows := testutil.Documents(t, testutil.Manifest(t, "mitstack-hosting-flows", components.HostingServed().Served).Bytes)
	return map[string]testutil.CiliumEndpoint{
		"cluster DNS": testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
		"the guard":   testutil.Endpoint(components.EgressGuardNamespace, nil, map[string]string{"app.kubernetes.io/name": components.EgressGuardName, "mitstack.dev/app": components.EgressGuardName}),
		"a copy": testutil.Endpoint("copies-example-block", map[string]string{egressnames.GuardOnlyNamespaceLabel: egressnames.GuardOnlyNamespaceValue},
			map[string]string{"mitstack.dev/app": "example-block"}),
		"an app": testutil.Endpoint("app-shop", map[string]string{"mitstack.dev/subscription": "sub_1"}, map[string]string{"mitstack.dev/app": "shop"}),
	}, flows
}

func grantsOf(t *testing.T, pods map[string]testutil.CiliumEndpoint, flows []map[string]any, pod string) []string {
	t.Helper()
	var grants []string
	for _, policy := range flows {
		grants = append(grants, testutil.Grants(t, policy, pods, pod)...)
	}
	slices.Sort(grants)
	return slices.Compact(grants)
}

func TestHostingFlows_LetACopyLookUpAndReachTheGuardAlone(t *testing.T) {
	pods, flows := guardFlows(t)

	assert.Equal(t, []string{
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
		"egress with the guard on 4750/TCP 15008/TCP",
	}, grantsOf(t, pods, flows, "a copy"))
}

func TestHostingFlows_LetACopyLookUpTheGuardsExactNameAlone(t *testing.T) {
	_, flows := guardFlows(t)
	host, _, _ := strings.Cut(components.EgressGuardAddress, ":")
	var names []any
	for _, policy := range flows {
		for _, spec := range testutil.ListOf(policy["specs"]) {
			labels, _ := testutil.Field(t, spec, "endpointSelector", "matchLabels").(map[string]any)
			if _, guardOnly := labels["k8s:io.cilium.k8s.namespace.labels."+egressnames.GuardOnlyNamespaceLabel]; !guardOnly {
				continue
			}
			for _, rule := range testutil.ListOf(testutil.Field(t, spec, "egress")) {
				for _, tp := range testutil.ListOf(testutil.Field(t, rule, "toPorts")) {
					rules, _ := tp.(map[string]any)["rules"].(map[string]any)
					if dns, _ := rules["dns"].([]any); dns != nil {
						names = append(names, dns...)
					}
				}
			}
		}
	}
	assert.Equal(t, []any{map[string]any{"matchName": host}}, names, "no pattern and no other name")
}

func TestHostingFlows_LetTheGuardTakeTunnelsFromCopiesAlone(t *testing.T) {
	pods, flows := guardFlows(t)

	var ingress []string
	for _, g := range grantsOf(t, pods, flows, "the guard") {
		if strings.HasPrefix(g, "ingress") {
			ingress = append(ingress, g)
		}
	}
	assert.Equal(t, []string{"ingress with a copy on 4750/TCP 15008/TCP"}, ingress)
	assert.NotContains(t, grantsOf(t, pods, flows, "an app"), "egress with the guard on 4750/TCP 15008/TCP", "a pod outside a guard-only namespace")
}

func TestHostingSigners_AddsTheGuardsSignerOnceWithBlockKitsPipelineIdentity(t *testing.T) {
	block := components.Signer{Repository: "ghcr.io/acme/example-block", Issuer: "https://token.actions.githubusercontent.com",
		Subject: "https://github.com/acme/example-block/.github/workflows/release.yml@refs/heads/main"}

	signers := components.HostingSigners([]components.Signer{block})

	assert.Equal(t, []components.Signer{block, {Repository: "ghcr.io/mitstack-eu/egress-guard", Issuer: "https://token.actions.githubusercontent.com",
		Subject: "https://github.com/mitstack-eu/block-kit/.github/workflows/ci-go.yml@refs/heads/main"}}, signers)
	assert.Equal(t, signers, components.HostingSigners(signers), "a list that holds the guard's repository already")
}
