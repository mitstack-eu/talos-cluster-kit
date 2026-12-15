package components_test

// A cluster that runs the hosting set runs block-kit's egress guard, the one way out for a copy in a guard-only
// namespace, and lets the node report's policy writer change the guard's own objects alone.

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// The label and value a test block hands the kit for its guard-only namespaces.
const (
	guardOnlyLabel = "example.com/guard-only"
	guardOnlyValue = "yes"
)

func guardDocs(t *testing.T) []map[string]any {
	t.Helper()
	return testutil.Documents(t, testutil.Manifest(t, "mitstack-egress-guard", components.HostingServed().Served).Bytes)
}

// The guard's manifest is the one place its image is pinned, by a release tag and its digest.
func TestHostingServed_RunsTwoReplicasOfTheReleasedGuardImageByDigest(t *testing.T) {
	guard := testutil.Named(t, guardDocs(t), "Deployment", components.EgressGuardName)

	assert.Equal(t, components.EgressGuardNamespace, testutil.Field(t, guard, "metadata", "namespace"))
	assert.EqualValues(t, 2, testutil.Field(t, guard, "spec", "replicas"), "two replicas, so a copy keeps its way out through one node's loss")
	containers := testutil.Field(t, guard, "spec", "template", "spec", "containers").([]any)
	require.Len(t, containers, 1)
	assert.Regexp(t, regexp.MustCompile(`^ghcr\.io/[a-z0-9/-]+:v\d+\.\d+\.\d+@sha256:[0-9a-f]{64}$`), testutil.Field(t, containers[0], "image"))
	assert.Equal(t, testutil.Field(t, containers[0], "image"), components.EgressGuardImage)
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

	rule := func(group, resource, name string, verbs ...any) any {
		return map[string]any{"apiGroups": []any{group}, "resources": []any{resource}, "resourceNames": []any{name}, "verbs": verbs}
	}

	assert.Equal(t, components.EgressGuardNamespace, testutil.Field(t, role, "metadata", "namespace"))
	assert.Equal(t, []any{
		rule("", "serviceaccounts/token", components.EgressGuardName, "create"),
		// A server-side apply that creates its object is authorized as create of that name.
		rule("", "configmaps", components.EgressGuardName, "create", "patch"),
		rule("", "secrets", components.EgressGuardTokenSecret, "create", "patch"),
		rule("apps", "deployments", components.EgressGuardName, "patch"),
		rule("cilium.io", "ciliumnetworkpolicies", components.EgressGuardName, "create", "patch"),
	}, testutil.Field(t, role, "rules"), "each named object alone, with no read, list, watch or delete")
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": "mitstack-node-report", "namespace": components.SnapshotNamespace}},
		testutil.Field(t, binding, "subjects"))
}

func flowPods() map[string]testutil.CiliumEndpoint {
	return map[string]testutil.CiliumEndpoint{
		"cluster DNS": testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
		"the guard":   testutil.Endpoint(components.EgressGuardNamespace, nil, map[string]string{"app.kubernetes.io/name": components.EgressGuardName, "mitstack.dev/app": components.EgressGuardName}),
		"a copy": testutil.Endpoint("copies-example-block", map[string]string{guardOnlyLabel: guardOnlyValue},
			map[string]string{"mitstack.dev/app": "example-block"}),
		"a namespace whose label holds another value": testutil.Endpoint("copies-other-block", map[string]string{guardOnlyLabel: "no"},
			map[string]string{"mitstack.dev/app": "other-block"}),
		"an app": testutil.Endpoint("app-shop", map[string]string{"mitstack.dev/subscription": "sub_1"}, map[string]string{"mitstack.dev/app": "shop"}),
	}
}

func servedFlows(t *testing.T) []map[string]any {
	t.Helper()
	return testutil.Documents(t, testutil.Manifest(t, "mitstack-hosting-flows", components.HostingServed().Served).Bytes)
}

// guardFlows are the served hosting flows with the guard's flows rendered from the test block's label.
func guardFlows(t *testing.T) (map[string]testutil.CiliumEndpoint, []map[string]any) {
	t.Helper()
	rendered, err := components.EgressGuardFlows(guardOnlyLabel, guardOnlyValue)
	require.NoError(t, err)
	assert.Equal(t, components.EgressGuardFlowsName, rendered.Name)
	return flowPods(), append(servedFlows(t), testutil.Documents(t, rendered.Bytes)...)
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
			if _, guardOnly := labels["k8s:io.cilium.k8s.namespace.labels."+guardOnlyLabel]; !guardOnly {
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
	assert.Empty(t, grantsOf(t, pods, flows, "a namespace whose label holds another value"), "a namespace whose label holds another value")
}

// The served flows are the same for every cluster, so they name no label a block's framework owns and give the guard no
// way in, which the flows rendered from the block's label alone give.
func TestHostingServed_FlowsGiveTheGuardNoWayInAndACopyNoWayOut(t *testing.T) {
	pods := flowPods()
	flows := servedFlows(t)

	for _, g := range grantsOf(t, pods, flows, "the guard") {
		assert.False(t, strings.HasPrefix(g, "ingress"), "the served flows grant the guard %s", g)
	}
	assert.Empty(t, grantsOf(t, pods, flows, "a copy"))
	for _, m := range components.HostingServed().Served {
		assert.NotEqual(t, components.EgressGuardFlowsName, m.Name, "the guard's flows are rendered per cluster, never served alike")
	}
}

func TestEgressGuardFlows_RefusesAMissingOrMalformedLabelOrValue(t *testing.T) {
	for name, tc := range map[string]struct{ label, value string }{
		"no label":                          {"", guardOnlyValue},
		"no value":                          {guardOnlyLabel, ""},
		"a label with a space":              {"example.com/guard only", guardOnlyValue},
		"a label with a colon":              {"example.com/guard:only", guardOnlyValue},
		"a label with two slashes":          {"example.com/guard/only", guardOnlyValue},
		"a label with an upper-case prefix": {"Example.com/guard-only", guardOnlyValue},
		"a label name past 63":              {"example.com/" + strings.Repeat("a", 64), guardOnlyValue},
		"a value with a quote":              {guardOnlyLabel, `yes"`},
		"a value with a line break":         {guardOnlyLabel, "yes\nno"},
		"a value past 63":                   {guardOnlyLabel, strings.Repeat("a", 64)},
	} {
		t.Run(name, func(t *testing.T) {
			rendered, err := components.EgressGuardFlows(tc.label, tc.value)

			assert.ErrorContains(t, err, "guard-only namespace label")
			assert.Empty(t, rendered.Bytes)
		})
	}
}

func TestEgressGuardFlows_TakesALabelWithNoPrefix(t *testing.T) {
	rendered, err := components.EgressGuardFlows("guard-only", "true")

	require.NoError(t, err)
	pods := map[string]testutil.CiliumEndpoint{
		"cluster DNS": testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
		"the guard":   testutil.Endpoint(components.EgressGuardNamespace, nil, map[string]string{"app.kubernetes.io/name": components.EgressGuardName}),
		"a copy":      testutil.Endpoint("copies", map[string]string{"guard-only": "true"}, nil),
	}
	assert.Contains(t, grantsOf(t, pods, testutil.Documents(t, rendered.Bytes), "a copy"), "egress with the guard on 4750/TCP 15008/TCP")
}

func TestHostingServed_ServesTheGuardsRefusalCounterOnAMetricsPortOfItsOwnThatItsServiceLeavesOut(t *testing.T) {
	docs := guardDocs(t)
	container := testutil.Field(t, testutil.Named(t, docs, "Deployment", components.EgressGuardName), "spec", "template", "spec", "containers").([]any)[0]
	service := testutil.Named(t, docs, "Service", components.EgressGuardName)

	assert.NotEqual(t, components.EgressGuardPort, components.EgressGuardMetricsPort)
	assert.Contains(t, testutil.Field(t, container, "args"), "-metrics-listen=:"+strconv.Itoa(components.EgressGuardMetricsPort))
	assert.Contains(t, testutil.Field(t, container, "ports"), map[string]any{"name": "metrics", "containerPort": components.EgressGuardMetricsPort, "protocol": "TCP"})
	assert.Len(t, testutil.Field(t, service, "spec", "ports"), 1, "a copy's address names the tunnel port alone")
}

// A copy's call inside the mesh reaches Cilium on 15008 whatever port it is for, so the mesh keeps the metrics port
// for a caller outside it, and Cilium narrows that caller to the Collector.
func TestHostingFlows_LetTheCollectorsClusterCopyAloneReachTheGuardsMetricsPortAndOnlyFromOutsideTheMesh(t *testing.T) {
	pods, flows := guardFlows(t)
	collector := collectorDocs(t, components.HostingServed(), testutil.TelemetryExport())
	for _, which := range collectorCopies {
		pods["the Collector's "+which+" copy"] = testutil.Endpoint("kube-system", nil, testutil.Labels(t, podTemplate(t, collector, which), "metadata", "labels"))
	}
	ports := testutil.Named(t, guardDocs(t), "AuthorizationPolicy", "mitstack-egress-guard-ports")
	metrics := components.EgressGuardMetricsPort
	copyOf := "cluster.local/ns/copies-example-block/sa/mitstack-copy-example-block"

	grants := grantsOf(t, pods, flows, "the guard")
	onMetrics := slices.DeleteFunc(slices.Clone(grants), func(g string) bool { return !strings.Contains(g, strconv.Itoa(metrics)+"/TCP") })

	assert.Equal(t, []string{"ingress with the Collector's cluster copy on " + strconv.Itoa(metrics) + "/TCP"}, onMetrics, "who reaches the guard's metrics port")
	assert.Contains(t, grants, "ingress with a copy on 4750/TCP 15008/TCP", "a copy still reaches the tunnel port")
	assert.False(t, testutil.Denies(t, ports, "", metrics), "the cluster copy's call, which carries no workload identity")
	assert.True(t, testutil.Denies(t, ports, copyOf, metrics), "a copy's call, which Cilium admits on 15008 inside the mesh")
	assert.False(t, testutil.Denies(t, ports, copyOf, components.EgressGuardPort), "a copy's tunnel")
	assert.True(t, testutil.Denies(t, ports, copyOf, metrics+1), "a port the guard serves nothing on")
	assert.Equal(t, components.EgressGuardNamespace, testutil.Field(t, ports, "metadata", "namespace"))
	assert.Equal(t, map[string]any{"app.kubernetes.io/name": components.EgressGuardName}, testutil.Field(t, ports, "spec", "selector", "matchLabels"))
}

var blockKitRequirement = regexp.MustCompile(`(?m)^\s*github\.com/mitstack-eu/block-kit (v\S+)`)

var egressNamesImport = regexp.MustCompile(`(?m)^\s*(?:import\s+)?(?:[\w.]+\s+)?"github\.com/mitstack-eu/block-kit/helpers/egressnames"\s*$`)

// The guard's image and the egress names the kit's modules take from block-kit move as one release of it.
func TestEgressGuardImage_IsTheBlockKitReleaseEveryModuleTakingBlockKitsEgressNamesRequires(t *testing.T) {
	_, tagged, _ := strings.Cut(components.EgressGuardImage, ":")
	tag, _, _ := strings.Cut(tagged, "@")

	takingNames := modulesImporting(t, "..", egressNamesImport)

	require.NotEmpty(t, takingNames, "a module of the kit takes block-kit's egress names")
	for _, module := range takingNames {
		raw, err := os.ReadFile(filepath.Join(module, "go.mod"))
		require.NoError(t, err)
		found := blockKitRequirement.FindSubmatch(raw)
		require.NotNil(t, found, "%s/go.mod requires block-kit", module)
		assert.Equal(t, tag, string(found[1]), "the block-kit release %s/go.mod requires", module)
	}
}

// modulesImporting walks the kit from root and returns the directory of each module whose own Go files hold an import line matching imports.
func modulesImporting(t *testing.T, root string, imports *regexp.Regexp) []string {
	t.Helper()
	modules := map[string]bool{}
	var importers []string
	require.NoError(t, filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case entry.IsDir() && file != root && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "testdata"):
			return filepath.SkipDir
		case entry.Name() == "go.mod":
			modules[filepath.Dir(file)] = true
		case strings.HasSuffix(entry.Name(), ".go"):
			raw, err := os.ReadFile(file)
			if imports.Match(raw) {
				importers = append(importers, file)
			}
			return err
		}
		return nil
	}))

	var found []string
	for _, file := range importers {
		module := filepath.Dir(file)
		for !modules[module] && module != root {
			module = filepath.Dir(module)
		}
		if !slices.Contains(found, module) {
			found = append(found, module)
		}
	}
	return found
}

// The guard's signer is the trust anchor the kit holds once, for the repository its manifest pins the image from.
func TestHostingSigners_AddsTheGuardsSignerOnceForTheRepositoryOfThePinnedImage(t *testing.T) {
	block := components.Signer{Repository: "ghcr.io/acme/example-block", Issuer: "https://token.actions.githubusercontent.com",
		Subject: "https://github.com/acme/example-block/.github/workflows/release.yml@refs/heads/main"}
	repository, _, _ := strings.Cut(components.EgressGuardImage, ":")

	signers := components.HostingSigners([]components.Signer{block})

	assert.Equal(t, []components.Signer{block, components.EgressGuardSigner}, signers)
	assert.Equal(t, repository, components.EgressGuardSigner.Repository)
	assert.NotEmpty(t, components.EgressGuardSigner.Subject)
	assert.Equal(t, signers, components.HostingSigners(signers), "a list that holds the guard's repository already")
}
