package components_test

// The cluster autoscaler a cluster runs once its configuration switches it on: placed on the control plane with the
// one unsealer of its token, booting each Cloud worker from the worker snapshot, and keeping a pool's minimum steady.

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

const (
	autoscalerPrefix = "shop-sub-0123"
	autoscalerToken  = "hetzner-connection-token-0123456789abcdef"
)

func autoscalerInputs() components.AutoscalerInputs {
	return components.AutoscalerInputs{
		Pool: components.AutoscalerPool{Min: 2, Max: 20, ServerTypes: []string{"cx43", "cpx32"},
			Locations: []string{"fsn1", "nbg1", "hel1"}, IdleMinutes: 15},
		NamePrefix:     autoscalerPrefix,
		SnapshotLabels: "mitstack.dev/block=a-block,mitstack.dev/subscription=sub_0123,mitstack.dev/role=worker-image",
		Network:        "4711",
		Firewall:       "4712",
		ServerLabels:   map[string]string{"mitstack.dev/block": "a-block", "mitstack.dev/subscription": "sub_0123", "mitstack.dev/role": "cloud-worker"},
		OtherNodes:     1,
		Region:         "eu-central",
	}
}

// autoscalerManifests renders the switched-on autoscaler beside set, and returns the set it leaves and its manifests.
func autoscalerManifests(t *testing.T, set components.Set, in components.AutoscalerInputs) (components.Set, []components.Manifest) {
	t.Helper()
	set, manifests, err := set.Autoscaler(&in, testutil.ToolsImage)
	require.NoError(t, err)
	return set, manifests
}

func manifestDocs(t *testing.T, manifests []components.Manifest) []map[string]any {
	t.Helper()
	var docs []map[string]any
	for _, m := range manifests {
		docs = append(docs, testutil.Documents(t, m.Bytes)...)
	}
	return docs
}

// podContainer is the container name of the autoscaler's pod.
func podContainer(t *testing.T, docs []map[string]any, name string) map[string]any {
	t.Helper()
	pod := testutil.Field(t, testutil.Named(t, docs, "Deployment", components.AutoscalerName), "spec", "template", "spec")
	var names []string
	for _, c := range testutil.Field(t, pod, "containers").([]any) {
		container := c.(map[string]any)
		if container["name"] == name {
			return container
		}
		names = append(names, fmt.Sprint(container["name"]))
	}
	require.FailNow(t, "no container "+name+" in the autoscaler's pod", "it runs %v", names)
	return nil
}

func autoscalerContainer(t *testing.T, docs []map[string]any) map[string]any {
	t.Helper()
	return podContainer(t, docs, components.AutoscalerName)
}

func autoscalerArgs(t *testing.T, docs []map[string]any) []string {
	t.Helper()
	var args []string
	for _, a := range testutil.Field(t, autoscalerContainer(t, docs), "args").([]any) {
		args = append(args, a.(string))
	}
	return args
}

// clusterConfig is the Hetzner provider's cluster configuration the autoscaler reads from its ConfigMap.
type clusterConfig struct {
	ImagesForArch struct {
		Amd64 string `json:"amd64"`
		Arm64 string `json:"arm64"`
	} `json:"imagesForArch"`
	NodeConfigs map[string]struct {
		CloudInit    string            `json:"cloudInit"`
		Labels       map[string]string `json:"labels"`
		ServerLabels map[string]string `json:"serverLabels"`
		Taints       []any             `json:"taints"`
	} `json:"nodeConfigs"`
}

func autoscalerClusterConfig(t *testing.T, docs []map[string]any) clusterConfig {
	t.Helper()
	data := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", components.AutoscalerName+"-config"), "data", "cluster-config.json")
	var config clusterConfig
	require.NoError(t, json.Unmarshal([]byte(data.(string)), &config))
	return config
}

func placedOnTheControlPlaneOnly(t *testing.T, docs []map[string]any, deployment string) {
	t.Helper()
	pod := testutil.Field(t, testutil.Named(t, docs, "Deployment", deployment), "spec", "template", "spec").(map[string]any)
	assert.Equal(t, map[string]any{"node-role.kubernetes.io/control-plane": ""}, pod["nodeSelector"], "%s runs on a control-plane node only", deployment)
	assert.Contains(t, pod["tolerations"], map[string]any{"key": "node-role.kubernetes.io/control-plane", "operator": "Exists", "effect": "NoSchedule"},
		"%s tolerates the control plane's taint", deployment)
}

func TestAutoscaler_ASetWithTheSwitchOffRendersNoAutoscalerObject(t *testing.T) {
	set := components.Default()

	kept, manifests, err := set.Autoscaler(nil, testutil.ToolsImage)

	require.NoError(t, err)
	assert.Empty(t, manifests, "a cluster whose configuration leaves the autoscaler off renders none of it")
	assert.Equal(t, set, kept, "the set stays as it was")
}

func TestAutoscaler_RunsOnTheControlPlaneServerOnlyAndReadsItsTokenFromItsOneSecret(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	docs := manifestDocs(t, manifests)

	placedOnTheControlPlaneOnly(t, docs, components.AutoscalerName)
	env := testutil.Field(t, autoscalerContainer(t, docs), "env").([]any)
	assert.Contains(t, env, map[string]any{"name": "HCLOUD_TOKEN", "valueFrom": map[string]any{"secretKeyRef": map[string]any{
		"name": components.AutoscalerSecret, "key": components.AutoscalerTokenItem}}}, "the token comes from the one Secret")
	deployment := testutil.Named(t, docs, "Deployment", components.AutoscalerName)
	assert.Equal(t, components.AutoscalerNamespace, testutil.Field(t, deployment, "metadata", "namespace"))
	assert.Equal(t, "registry.k8s.io/autoscaling/cluster-autoscaler:v1.37.0@sha256:bad6629616b9544dc5e358ee030f6d1d4047192e484d2e15bffb0c9fcd90b949",
		testutil.Field(t, autoscalerContainer(t, docs), "image"), "the autoscaler matches the cluster's Kubernetes minor, pinned by digest")
}

func TestAutoscaler_TheSealedSecretsControllerThatOpensTheTokenRunsOnTheControlPlaneOnly(t *testing.T) {
	cases := []struct {
		name string
		set  components.Set
	}{
		{"a cluster that runs no Sealed Secrets gains the controller", components.Default()},
		{"a cluster that hosts the platform keeps its one controller, moved to the control plane", components.HostingServed()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kept, manifests := autoscalerManifests(t, tc.set, autoscalerInputs())

			all := slices.Concat(kept.Served, kept.Inline, manifests)
			controllers := slices.DeleteFunc(slices.Clone(all), func(m components.Manifest) bool { return m.Name != "sealed-secrets" })
			require.Len(t, controllers, 1, "one Sealed Secrets controller")
			placedOnTheControlPlaneOnly(t, testutil.Documents(t, controllers[0].Bytes), "sealed-secrets-controller")
		})
	}
}

// secretReaders names, as namespace/name, each subject a binding in docs lets read the Secret namespace/name.
func secretReaders(t *testing.T, docs []map[string]any, namespace, name string) []string {
	t.Helper()
	grants := func(role map[string]any) bool {
		rules, _ := role["rules"].([]any)
		for _, r := range rules {
			rule := r.(map[string]any)
			if !anyOf(rule["apiGroups"], "") || !anyOf(rule["resources"], "secrets") || !slices.ContainsFunc([]string{"get", "list", "watch", "*"}, func(v string) bool { return anyOf(rule["verbs"], v) }) {
				continue
			}
			names, _ := rule["resourceNames"].([]any)
			if len(names) == 0 || slices.Contains(names, any(name)) {
				return true
			}
		}
		return false
	}
	var readers []string
	for _, kind := range []string{"RoleBinding", "ClusterRoleBinding"} {
		for _, binding := range testutil.Kind(docs, kind) {
			if kind == "RoleBinding" && testutil.Field(t, binding, "metadata", "namespace") != namespace {
				continue
			}
			ref := testutil.Field(t, binding, "roleRef").(map[string]any)
			role := testutil.Named(t, docs, ref["kind"].(string), ref["name"].(string))
			if !grants(role) {
				continue
			}
			for _, s := range binding["subjects"].([]any) {
				subject := s.(map[string]any)
				ns, _ := subject["namespace"].(string)
				readers = append(readers, ns+"/"+subject["name"].(string))
			}
		}
	}
	slices.Sort(readers)
	return slices.Compact(readers)
}

func anyOf(list any, want string) bool {
	items, _ := list.([]any)
	return slices.Contains(items, any(want))
}

func TestAutoscaler_OnlyTheAutoscalerAndItsUnsealerMayReadTheTokensSecret(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	docs := manifestDocs(t, manifests)

	readers := secretReaders(t, docs, components.AutoscalerNamespace, components.AutoscalerSecret)

	assert.Equal(t, []string{
		components.AutoscalerNamespace + "/" + components.AutoscalerName,
		"kube-system/sealed-secrets-controller",
	}, readers, "the autoscaler reads its token, and the controller that opens it writes it; both run on the control plane")
}

func TestAutoscaler_NodeGroupsKeepTheMinimumSteadyAndOrderBurstMembersByThePoolsTypesThenLocations(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	docs := manifestDocs(t, manifests)

	args := autoscalerArgs(t, docs)

	var nodes []string
	for _, a := range args {
		if group, ok := strings.CutPrefix(a, "--nodes="); ok {
			nodes = append(nodes, group)
		}
	}
	assert.Equal(t, []string{
		"1:1:cx43:fsn1:shop-sub-0123-steady-fsn1",
		"1:1:cx43:nbg1:shop-sub-0123-steady-nbg1",
		"0:18:cx43:fsn1:shop-sub-0123-burst-cx43-fsn1",
		"0:18:cx43:nbg1:shop-sub-0123-burst-cx43-nbg1",
		"0:18:cx43:hel1:shop-sub-0123-burst-cx43-hel1",
		"0:18:cpx32:fsn1:shop-sub-0123-burst-cpx32-fsn1",
		"0:18:cpx32:nbg1:shop-sub-0123-burst-cpx32-nbg1",
		"0:18:cpx32:hel1:shop-sub-0123-burst-cpx32-hel1",
	}, nodes, "the minimum spread over the locations as steady groups, and each type and location above it as a burst group")
	for _, want := range []string{
		"--cloud-provider=hetzner",
		"--enforce-node-group-min-size=true",
		"--expander=priority",
		"--max-nodes-total=21",
		"--scale-down-unneeded-time=15m",
		"--startup-taint=" + components.AutoscalerStartupTaint,
	} {
		assert.Contains(t, args, want)
	}
	var priorities map[int][]string
	data := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "cluster-autoscaler-priority-expander"), "data", "priorities")
	require.NoError(t, yaml.Unmarshal([]byte(data.(string)), &priorities))
	assert.Equal(t, map[int][]string{
		60: {"^shop-sub-0123-burst-cx43-fsn1$"}, 50: {"^shop-sub-0123-burst-cx43-nbg1$"}, 40: {"^shop-sub-0123-burst-cx43-hel1$"},
		30: {"^shop-sub-0123-burst-cpx32-fsn1$"}, 20: {"^shop-sub-0123-burst-cpx32-nbg1$"}, 10: {"^shop-sub-0123-burst-cpx32-hel1$"},
	}, priorities, "the pool's first type and location first, the next when Hetzner cannot sell it")
}

func TestAutoscaler_APoolOfASetSizeHasSteadyGroupsAlone(t *testing.T) {
	in := autoscalerInputs()
	in.Pool.Min, in.Pool.Max = 4, 4
	_, manifests := autoscalerManifests(t, components.Default(), in)

	args := autoscalerArgs(t, manifestDocs(t, manifests))

	assert.Contains(t, args, "--nodes=2:2:cx43:fsn1:shop-sub-0123-steady-fsn1")
	assert.Contains(t, args, "--nodes=1:1:cx43:nbg1:shop-sub-0123-steady-nbg1")
	assert.Contains(t, args, "--nodes=1:1:cx43:hel1:shop-sub-0123-steady-hel1")
	assert.False(t, slices.ContainsFunc(args, func(a string) bool { return strings.Contains(a, "-burst-") }), "no member above the minimum, so no burst group")
}

func TestAutoscaler_EachWorkerBootsTheNewestWorkerSnapshotWithNoUserDataAndCarriesTheClustersLabels(t *testing.T) {
	in := autoscalerInputs()
	_, manifests := autoscalerManifests(t, components.Default(), in)
	docs := manifestDocs(t, manifests)

	config := autoscalerClusterConfig(t, docs)

	assert.Equal(t, in.SnapshotLabels, config.ImagesForArch.Amd64, "the newest available snapshot the worker-image label selects")
	require.Len(t, config.NodeConfigs, 8)
	for group, node := range config.NodeConfigs {
		burst := strings.Contains(group, "-burst-")
		assert.Empty(t, node.CloudInit, "%s boots with no user data", group)
		assert.Empty(t, node.Taints, "%s carries no taint once labelled", group)
		for k, v := range in.ServerLabels {
			assert.Equal(t, v, node.ServerLabels[k], "%s's servers carry the cluster's label %s", group, k)
		}
		if burst {
			assert.Equal(t, components.BurstValue, node.ServerLabels[components.BurstLabel], "%s's servers are burst", group)
			assert.Equal(t, components.BurstValue, node.Labels[components.BurstLabel], "%s's nodes are burst", group)
		} else {
			assert.NotContains(t, node.ServerLabels, components.BurstLabel, "%s's servers are steady", group)
			assert.NotContains(t, node.Labels, components.BurstLabel, "%s's nodes are steady", group)
		}
	}
	env := testutil.Field(t, autoscalerContainer(t, docs), "env").([]any)
	for name, value := range map[string]string{"HCLOUD_NETWORK": "4711", "HCLOUD_FIREWALL": "4712", "HCLOUD_PUBLIC_IPV4": "false",
		"HCLOUD_PUBLIC_IPV6": "false", "HCLOUD_CLUSTER_CONFIG_FILE": "/etc/cluster-autoscaler/cluster-config.json"} {
		assert.Contains(t, env, map[string]any{"name": name, "value": value})
	}
}

func TestAutoscaler_TheLabellerRunsInTheAutoscalersPodWithItsTokenAndLabelsEachJoinedWorkerByItsGroupBeforeItTakesAPod(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	docs := manifestDocs(t, manifests)

	container := podContainer(t, docs, "labeller")
	env := map[string]string{}
	for _, e := range container["env"].([]any) {
		entry := e.(map[string]any)
		if v, ok := entry["value"].(string); ok {
			env[entry["name"].(string)] = v
		}
	}
	assert.Equal(t, testutil.ToolsImage, container["image"])
	assert.Contains(t, container["env"], map[string]any{"name": "HCLOUD_TOKEN", "valueFrom": map[string]any{"secretKeyRef": map[string]any{
		"name": components.AutoscalerSecret, "key": components.AutoscalerTokenItem}}}, "the labeller finds each joined worker's server with the autoscaler's token")
	assert.Equal(t, components.AutoscalerStartupTaint, env["STARTUP_TAINT"])
	assert.Equal(t, "eu-central", env["TOPOLOGY_REGION"])
	assert.Equal(t, strings.Join([]string{
		"shop-sub-0123-steady-fsn1=fsn1=steady", "shop-sub-0123-steady-nbg1=nbg1=steady",
		"shop-sub-0123-burst-cx43-fsn1=fsn1=burst", "shop-sub-0123-burst-cx43-nbg1=nbg1=burst", "shop-sub-0123-burst-cx43-hel1=hel1=burst",
		"shop-sub-0123-burst-cpx32-fsn1=fsn1=burst", "shop-sub-0123-burst-cpx32-nbg1=nbg1=burst", "shop-sub-0123-burst-cpx32-hel1=hel1=burst",
	}, " "), env["NODE_GROUPS"], "each group with its zone and kind")
	for _, kind := range []string{"Deployment", "ServiceAccount", "ClusterRole", "ClusterRoleBinding"} {
		for _, doc := range testutil.Kind(docs, kind) {
			assert.NotEqual(t, components.AutoscalerName+"-labeller", testutil.Field(t, doc, "metadata", "name"),
				"the labeller runs as the autoscaler's service account, so no second account holds the token")
		}
	}
	role := testutil.Named(t, docs, "ClusterRole", components.AutoscalerName)
	assert.Contains(t, testutil.Field(t, role, "rules"), map[string]any{"apiGroups": []any{""}, "resources": []any{"nodes"},
		"verbs": []any{"watch", "list", "get", "update", "patch", "delete"}}, "the labeller sets a node's provider ID and labels with a patch")
}

// valuesOf is each environment variable of container set by value, by its name.
func valuesOf(container map[string]any) map[string]string {
	env := map[string]string{}
	for _, e := range container["env"].([]any) {
		entry := e.(map[string]any)
		if v, ok := entry["value"].(string); ok {
			env[entry["name"].(string)] = v
		}
	}
	return env
}

func TestAutoscaler_TheRetirerRunsInTheAutoscalersPodWithItsTokenTheWorkerImageAndTheGroupsTheAutoscalerKeeps(t *testing.T) {
	in := autoscalerInputs()
	in.WorkerImage = 4242
	_, manifests := autoscalerManifests(t, components.Default(), in)
	docs := manifestDocs(t, manifests)

	container := podContainer(t, docs, "retirer")

	env := valuesOf(container)
	assert.Equal(t, testutil.ToolsImage, container["image"])
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/retire-workers.sh"}, container["command"], "the Deployment runs the retirer the tools image carries")
	assert.Contains(t, container["env"], map[string]any{"name": "HCLOUD_TOKEN", "valueFrom": map[string]any{"secretKeyRef": map[string]any{
		"name": components.AutoscalerSecret, "key": components.AutoscalerTokenItem}}}, "the retirer deletes a worker's server with the autoscaler's token")
	assert.Equal(t, "4242", env["WORKER_IMAGE"], "the image each worker the autoscaler keeps boots")
	assert.Equal(t, "mitstack.dev/block=a-block,mitstack.dev/role=cloud-worker,mitstack.dev/subscription=sub_0123", env["SERVER_SELECTOR"],
		"the labels of every Cloud worker of the cluster")
	assert.Equal(t, valuesOf(podContainer(t, docs, "labeller"))["NODE_GROUPS"], env["NODE_GROUPS"], "the groups the labeller labels by")
	assert.NotEmpty(t, env["DRAIN_TIMEOUT"], "a drain that cannot finish ends")
	role := testutil.Named(t, docs, "ClusterRole", components.AutoscalerName)
	assert.Contains(t, testutil.Field(t, role, "rules"), map[string]any{"apiGroups": []any{""}, "resources": []any{"nodes"},
		"verbs": []any{"watch", "list", "get", "update", "patch", "delete"}}, "the retirer deletes the Node object of a server that is gone")
}

func TestAutoscaler_RunnerPoolFullFiresOnAnOrderHetznerRefusedAndOnAGroupAtItsMaximumNamingTheGroup(t *testing.T) {
	group := readRuleGroup(t, "logs/autoscaler.yaml")

	require.Len(t, group.Rules, 1)
	full := group.Rules[0]
	assert.Equal(t, "mitstack-autoscaler", group.Name)
	assert.Equal(t, "RunnerPoolFull", full.Alert)
	assert.Contains(t, full.Expr, `event_domain="k8s"`, "the rule reads the cluster's Kubernetes events")
	assert.Contains(t, full.Expr, `reason="FailedToScaleUpGroup"`, "the event the autoscaler records when Hetzner refuses its order")
	assert.Contains(t, full.Expr, `reason="NotTriggerScaleUp"`, "the event it records when no group may grow")
	assert.Contains(t, full.Expr, "max node group size reached", "for a group at its maximum alone")
	assert.Contains(t, full.Annotations["summary"], "{{ $labels.note }}", "the summary carries the autoscaler's note, with Hetzner's code and the group")
}

func TestAutoscaler_TheRetirerIsToldNoWorkerImageWhileNoneStands(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())

	env := valuesOf(podContainer(t, manifestDocs(t, manifests), "retirer"))

	assert.Contains(t, env, "WORKER_IMAGE")
	assert.Empty(t, env["WORKER_IMAGE"], "with no worker image standing, no worker is on an earlier one")
}

func TestAutoscaler_RefusesAPoolItCannotRender(t *testing.T) {
	cases := []struct {
		name   string
		change func(*components.AutoscalerInputs)
		want   string
	}{
		{"a minimum above the maximum", func(in *components.AutoscalerInputs) { in.Pool.Min, in.Pool.Max = 5, 4 }, "minimum"},
		{"no server type", func(in *components.AutoscalerInputs) { in.Pool.ServerTypes = nil }, "server type"},
		{"no location", func(in *components.AutoscalerInputs) { in.Pool.Locations = nil }, "location"},
		{"no snapshot selector", func(in *components.AutoscalerInputs) { in.SnapshotLabels = "" }, "snapshot"},
		{"a group name Hetzner cannot take with the autoscaler's suffix", func(in *components.AutoscalerInputs) {
			in.NamePrefix = strings.Repeat("a", 40)
		}, "name"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := autoscalerInputs()
			tc.change(&in)

			_, _, err := components.Default().Autoscaler(&in, testutil.ToolsImage)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestSealAutoscalerToken_SealsTheTokenForItsOneSecretAndMarksWhatItWasSealedFor(t *testing.T) {
	keyPEM, certPEM, err := components.NewSealedSecretsKeyPair(time.Now())
	require.NoError(t, err)
	_, otherCert, err := components.NewSealedSecretsKeyPair(time.Now())
	require.NoError(t, err)

	sealed, err := components.SealAutoscalerToken(certPEM, autoscalerToken)
	require.NoError(t, err)
	again, err := components.SealAutoscalerToken(certPEM, autoscalerToken)
	require.NoError(t, err)
	rotated, err := components.SealAutoscalerToken(certPEM, autoscalerToken+"-rotated")
	require.NoError(t, err)
	resealed, err := components.SealAutoscalerToken(otherCert, autoscalerToken)
	require.NoError(t, err)

	doc := testutil.Documents(t, sealed)[0]
	opened := testutil.Unseal(t, keyPEM, doc)
	assert.Equal(t, components.AutoscalerNamespace, opened.Namespace)
	assert.Equal(t, components.AutoscalerSecret, opened.Name)
	assert.Equal(t, map[string]string{components.AutoscalerTokenItem: autoscalerToken}, opened.Data)
	assert.NotContains(t, string(sealed), autoscalerToken, "the manifest carries no token in the clear")
	mark := components.SealedFor(sealed)
	assert.NotEmpty(t, mark)
	assert.Equal(t, mark, components.SealedFor(again), "the same token sealed to the same certificate keeps its mark")
	assert.NotEqual(t, mark, components.SealedFor(rotated), "a rotated token changes the mark")
	assert.NotEqual(t, mark, components.SealedFor(resealed), "a new certificate changes the mark")
	assert.Equal(t, mark, components.SealedForOf(certPEM, autoscalerToken), "the mark is known without sealing")
}
