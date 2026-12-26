package components_test

import (
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func manifest(t *testing.T, name string) components.Manifest {
	t.Helper()
	set := components.Default()
	return testutil.Manifest(t, name, set.Served, set.Inline)
}

// A GeneratingPolicy is read ready only once each Kyverno controller may read what it matches, so a manifest carrying
// one grants those reads before it: earlier in document order, which a node applies in, and at an earlier sync wave,
// which Argo CD applies in.
func TestAdmission_GrantsEachKyvernoControllerTheReadsOfAGeneratingPolicyBeforeThePolicyOnBothRoutes(t *testing.T) {
	for setName, set := range map[string]components.Set{"the default set": components.Default(), "the hosting set": components.HostingServed()} {
		manifests := slices.Concat(set.Served, set.Inline)
		kyverno := testutil.Documents(t, testutil.Manifest(t, "kyverno", manifests).Bytes)

		for _, m := range manifests {
			docs := testutil.Documents(t, m.Bytes)
			for i, policy := range docs {
				if policy["kind"] != "GeneratingPolicy" {
					continue
				}

				for _, matched := range matchedResources(t, policy) {
					for _, controller := range []string{"background-controller", "reports-controller"} {
						core := testutil.Named(t, kyverno, "ClusterRole", "kyverno:"+controller+":core")
						assert.True(t, grantsReads(t, core, matched) || grantedEarlier(t, docs[:i], policy, controller, matched),
							"in %s, %s's %s reads %s/%s only through a ClusterRole aggregated to it before the policy in document order and sync wave",
							setName, m.Name, controller, matched[0], matched[1])
					}
				}
			}
		}
	}
}

func matchedResources(t *testing.T, policy map[string]any) [][2]string {
	t.Helper()
	var matched [][2]string
	for _, rule := range testutil.Field(t, policy, "spec", "matchConstraints", "resourceRules").([]any) {
		for _, group := range testutil.Field(t, rule, "apiGroups").([]any) {
			for _, resource := range testutil.Field(t, rule, "resources").([]any) {
				matched = append(matched, [2]string{group.(string), resource.(string)})
			}
		}
	}
	return matched
}

func grantedEarlier(t *testing.T, before []map[string]any, policy map[string]any, controller string, matched [2]string) bool {
	t.Helper()
	for _, role := range testutil.Kind(before, "ClusterRole") {
		labels, _ := testutil.Field(t, role, "metadata").(map[string]any)["labels"].(map[string]any)
		if labels["rbac.kyverno.io/aggregate-to-"+controller] == "true" && testutil.SyncWave(t, role) < testutil.SyncWave(t, policy) && grantsReads(t, role, matched) {
			return true
		}
	}
	return false
}

func grantsReads(t *testing.T, role map[string]any, matched [2]string) bool {
	t.Helper()
	for _, rule := range testutil.Field(t, role, "rules").([]any) {
		r := rule.(map[string]any)
		if containsAll(r["apiGroups"], matched[0]) && containsAll(r["resources"], matched[1]) && containsAll(r["verbs"], "get", "list", "watch") {
			return true
		}
	}
	return false
}

func containsAll(list any, want ...string) bool {
	items, _ := list.([]any)
	for _, w := range want {
		if !slices.Contains(items, any(w)) {
			return false
		}
	}
	return true
}

func namedDocument(t *testing.T, m components.Manifest, kind, name string) map[string]any {
	t.Helper()
	return testutil.Named(t, testutil.Documents(t, m.Bytes), kind, name)
}

func TestAdmission_ExemptsTheSameSystemNamespacesInEveryPolicyAndKyvernosWebhooks(t *testing.T) {
	label := testutil.Documents(t, manifest(t, "mitstack-require-app-label").Bytes)[0]
	generate := testutil.Documents(t, manifest(t, "mitstack-generate-default-deny").Bytes)[0]
	kyvernoConfig := namedDocument(t, manifest(t, "kyverno"), "ConfigMap", "kyverno")

	labelExempt := testutil.Field(t, label, "spec", "matchConstraints", "namespaceSelector", "matchExpressions", "0", "values").([]any)
	var generateExempt []string
	for _, m := range regexp.MustCompile(`'([a-z0-9-]+)'`).FindAllStringSubmatch(testutil.Field(t, generate, "spec", "matchConditions", "0", "expression").(string), -1) {
		generateExempt = append(generateExempt, m[1])
	}
	var webhooks struct {
		NamespaceSelector struct{ MatchExpressions []struct{ Values []string } }
	}
	require.NoError(t, json.Unmarshal([]byte(testutil.Field(t, kyvernoConfig, "data", "webhooks").(string)), &webhooks))

	assert.Equal(t, fmt.Sprint(labelExempt), fmt.Sprint(generateExempt), "the default-deny generator exempts other namespaces than the label policy")
	assert.Equal(t, fmt.Sprint(labelExempt), fmt.Sprint(webhooks.NamespaceSelector.MatchExpressions[0].Values), "Kyverno's webhooks exempt other namespaces than the label policy")
	for _, policy := range []string{"mitstack-require-mesh", "mitstack-require-strict-mtls"} {
		doc := testutil.Documents(t, manifest(t, policy).Bytes)[0]
		exempt := testutil.Field(t, doc, "spec", "matchConstraints", "namespaceSelector", "matchExpressions", "0", "values")
		assert.Equal(t, labelExempt, exempt, "%s exempts other namespaces than the label policy", policy)
	}
	assert.Subset(t, labelExempt, []string{"kube-system", "argocd", "kyverno", "cnpg-system", "istio-system", nodeconfig.TalosAPINamespace})
}

var sliceEndpoints = map[string]testutil.CiliumEndpoint{
	"instance": testutil.Endpoint("app-pg", map[string]string{"mitstack.dev/database-slice": "true", "mitstack.dev/subscription": "sub-pg"},
		map[string]string{"cnpg.io/cluster": "shared", "cnpg.io/podRole": "instance", "mitstack.dev/app": "postgres"}),
	"job": testutil.Endpoint("app-pg", map[string]string{"mitstack.dev/database-slice": "true", "mitstack.dev/subscription": "sub-pg"},
		map[string]string{"cnpg.io/cluster": "shared", "cnpg.io/jobRole": "initdb", "mitstack.dev/app": "postgres"}),
	"app": testutil.Endpoint("app-a1", map[string]string{"mitstack.dev/subscription": "sub-a1"}, map[string]string{"mitstack.dev/app": "shop"}),
	"instance outside a database slice": testutil.Endpoint("app-b2", map[string]string{"mitstack.dev/subscription": "sub-b2"},
		map[string]string{"cnpg.io/cluster": "own", "cnpg.io/podRole": "instance", "mitstack.dev/app": "own"}),
	"operator":                     testutil.Endpoint("cnpg-system", nil, map[string]string{"app.kubernetes.io/name": "cloudnative-pg", "mitstack.dev/app": "cloudnative-pg"}),
	"node report":                  testutil.Endpoint("mitstack-node", nil, map[string]string{"app.kubernetes.io/name": "mitstack-node-report"}),
	"another pod in mitstack-node": testutil.Endpoint("mitstack-node", nil, map[string]string{"app.kubernetes.io/name": components.EtcdSnapshotJob}),
	"collector":                    testutil.Endpoint("mitstack-telemetry", nil, map[string]string{"app.kubernetes.io/name": "mitstack-telemetry-cluster"}),
	"another pod in the collector's namespace": testutil.Endpoint("mitstack-telemetry", nil, nil),
	"the collector's node copy":                testutil.Endpoint("kube-system", nil, map[string]string{"app.kubernetes.io/name": "mitstack-telemetry-node"}),
}

// A node that loses power leaves files Kyverno had just written empty, and it refuses each signed image while it holds
// such a file, so what it fetched from Sigstore must not outlive the node's start.
func TestAdmission_KyvernoKeepsWhatItFetchesFromSigstoreInMemory(t *testing.T) {
	const cache = "/.sigstore"
	mounts := map[string]bool{}
	for _, d := range testutil.Kind(testutil.Documents(t, manifest(t, "kyverno").Bytes), "Deployment") {
		name := testutil.Field(t, d, "metadata", "name").(string)
		pod := testutil.Field(t, d, "spec", "template", "spec").(map[string]any)
		for _, c := range pod["containers"].([]any) {
			held, _ := c.(map[string]any)["volumeMounts"].([]any)
			for _, m := range held {
				mount := m.(map[string]any)
				if mount["mountPath"] != cache {
					continue
				}
				mounts[name] = true
				i := slices.IndexFunc(pod["volumes"].([]any), func(v any) bool { return v.(map[string]any)["name"] == mount["name"] })
				require.GreaterOrEqual(t, i, 0, "%s mounts %s from a volume it does not declare", name, cache)
				volume := pod["volumes"].([]any)[i].(map[string]any)
				assert.Equal(t, map[string]any{"medium": "Memory"}, volume["emptyDir"], "the volume %s holds at %s", name, cache)
			}
		}
	}
	assert.Equal(t, map[string]bool{"kyverno-admission-controller": true, "kyverno-reports-controller": true}, mounts,
		"the controllers that keep Sigstore's files")
}

func TestDatabaseSlicesPolicy_GrantsEachPodExactlyItsAllows(t *testing.T) {
	policy := namedDocument(t, manifest(t, "mitstack-database-slices"), "CiliumClusterwideNetworkPolicy", "mitstack-database-slices")
	for pod, want := range map[string][]string{
		"instance": {
			"egress to entity kube-apiserver", "egress with instance on 5432/TCP 15008/TCP", "ingress with app on 5432/TCP 15008/TCP",
			"ingress with collector on 9187/TCP 15008/TCP", "ingress with instance on 5432/TCP 15008/TCP", "ingress with instance outside a database slice on 5432/TCP 15008/TCP",
			"ingress with job on 5432/TCP 15008/TCP", "ingress with node report on 8000/TCP 15008/TCP", "ingress with operator on 8000/TCP 15008/TCP",
		},
		"job":                               {"egress to entity kube-apiserver", "egress with instance on 5432/TCP 15008/TCP"},
		"app":                               {"egress with instance on 5432/TCP 15008/TCP"},
		"instance outside a database slice": {"egress with instance on 5432/TCP 15008/TCP"},
		"operator":                          nil,
		"node report":                       nil,
		"another pod in mitstack-node":      nil,
	} {
		t.Run(pod, func(t *testing.T) {
			assert.Equal(t, want, testutil.Grants(t, policy, sliceEndpoints, pod))
		})
	}
}

func TestLocalPathProvisioner_LabelsEveryPodItStartsAndOpensTheAPIServerToItsNamespaceAlone(t *testing.T) {
	label := testutil.Documents(t, manifest(t, "mitstack-require-app-label").Bytes)[0]
	exempt := testutil.Field(t, label, "spec", "matchConstraints", "namespaceSelector", "matchExpressions", "0", "values").([]any)
	provisioner := manifest(t, "local-path-provisioner")
	namespace := testutil.Documents(t, manifest(t, "local-path-provisioner-namespace").Bytes)[0]
	policy := namedDocument(t, manifest(t, "mitstack-local-path-flows"), "CiliumClusterwideNetworkPolicy", "mitstack-local-path-flows")
	pods := map[string]testutil.CiliumEndpoint{"a pod in local-path-storage": testutil.Endpoint("local-path-storage", nil, nil), "an app pod": sliceEndpoints["app"]}

	template := testutil.Field(t, namedDocument(t, provisioner, "Deployment", "local-path-provisioner"), "spec", "template")
	helper := testutil.Documents(t, []byte(testutil.Field(t, namedDocument(t, provisioner, "ConfigMap", "local-path-config"), "data", "helperPod.yaml").(string)))[0]

	for pod, labels := range map[string]any{"the provisioner": testutil.Field(t, template, "metadata", "labels"), "a helper pod": testutil.Field(t, helper, "metadata", "labels")} {
		assert.NotEmpty(t, labels.(map[string]any)["mitstack.dev/app"], "the app-label policy refuses %s", pod)
	}
	assert.NotContains(t, exempt, "local-path-storage", "the app-label policy skips the namespace")
	assert.NotContains(t, string(manifest(t, "mitstack-generate-default-deny").Bytes), "local-path-storage", "the namespace gets no mitstack-default-deny")
	assert.Equal(t, "privileged", testutil.Field(t, namespace, "metadata", "labels", "pod-security.kubernetes.io/enforce"), "Talos's default level, baseline, refuses a helper pod's hostPath volume")
	assert.Equal(t, []string{"egress to entity kube-apiserver"}, testutil.Grants(t, policy, pods, "a pod in local-path-storage"))
	assert.Empty(t, testutil.Grants(t, policy, pods, "an app pod"), "the policy opens the API server beyond local-path-storage")
}

func gitBlob(data []byte) string {
	return fmt.Sprintf("%x", sha1.Sum(append(fmt.Appendf(nil, "blob %d\x00", len(data)), data...)))
}

func TestCloudNativePG_IsClusterBasesV040sComponentWithPostgres16AsItsDefault(t *testing.T) {
	bases := strings.NewReplacer("# Copied from mitstack-eu/cluster-bases v0.4.0, its cloudnative-pg 0.29.1 chart render, with\n# POSTGRES_IMAGE_NAME set to the Postgres 16.15 image postgres-db-kube pins, with the line\n# scripts/render-components.sh ends a document with when its last value is a block scalar, and\n# with the node affinity it gives a workload's pods to keep them off a Cloud pool's burst members.\n", "# Generated by scripts/render-cloudnative-pg.sh from the cloudnative-pg 0.29.1 chart.\n# Edit render/cloudnative-pg/values.yaml and render again, never this file.\n", "postgresql:16.15-system-trixie@sha256:8ca5699981c25db72e549e9fa69561bac233df15b9b1e3a6282847b0629bb5ea", "postgresql:18.6-system-trixie@sha256:f7e00138159bb45d70b624ba25e446924cb3ed1bf366d13e936c3f81b914064e",
		"# Talos trims each document before it decodes it, so this line keeps the value above whole.\n", "",
		"      affinity:\n        nodeAffinity:\n          requiredDuringSchedulingIgnoredDuringExecution:\n            nodeSelectorTerms:\n              - matchExpressions:\n                  - key: mitstack.dev/burst\n                    operator: DoesNotExist\n", "").Replace(string(manifest(t, "cloudnative-pg").Bytes))
	assert.Equal(t, "790c97885e59c3eaddb627eb9d5f6847e86f0e0e", gitBlob([]byte(bases)))
	assert.Equal(t, "e232215537d185178fe8dbf9d1b81a49351a2e06", gitBlob(manifest(t, "cloudnative-pg-namespace").Bytes))
}
