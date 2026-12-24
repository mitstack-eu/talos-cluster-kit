package components_test

// The cluster autoscaler a cluster runs once its configuration switches it on: placed on the control plane with the
// one unsealer of its token, booting each Cloud worker from the worker snapshot, and keeping a pool's minimum steady.

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
	"k8s.io/apimachinery/pkg/api/resource"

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
	return testutil.Item(t, testutil.Named(t, docs, "Deployment", components.AutoscalerName), name, "spec", "template", "spec", "containers")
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
	built := testutil.OfficialRelease(t, filepath.Join("..", "cluster-autoscaler", "Dockerfile"), "registry.k8s.io/autoscaling/cluster-autoscaler")
	kubernetes := tools.Pin("KUBERNETES_VERSION")
	minor := func(release string) string { return release[:strings.LastIndex(release, ".")] }
	assert.Equal(t, minor(kubernetes), minor(built), "the kit's build is an autoscaler release of the cluster's Kubernetes minor")
	assert.Regexp(t, `^`+regexp.QuoteMeta("ghcr.io/mitstack-eu/talos-cluster-kit-cluster-autoscaler:"+built)+`-[0-9a-f]{12}@sha256:[0-9a-f]{64}$`,
		testutil.Field(t, autoscalerContainer(t, docs), "image"), "the autoscaler runs the kit's own build of that release, pinned by digest")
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

func TestAutoscaler_OnlyTheAutoscalerItsTokenWaitAndItsUnsealerMayReadTheTokensSecret(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())

	readers := testutil.SecretReaders(t, manifestDocs(t, manifests), components.AutoscalerNamespace, components.AutoscalerSecret)

	assert.Equal(t, []string{
		components.AutoscalerNamespace + "/" + components.AutoscalerName,
		components.AutoscalerNamespace + "/" + components.AutoscalerTokenWait,
		"kube-system/sealed-secrets-controller",
	}, readers, "the autoscaler reads its token, its token wait reads the Secret's mark, and the controller that opens it "+
		"writes it; all run on the control plane")
}

func TestAutoscaler_TheTokenWaitIsASyncHookBeforeTheDeploymentsWaveAfterItsAccountsAndMayOnlyGetAndWatchTheTokensSecret(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	docs := manifestDocs(t, manifests)

	job := testutil.Named(t, docs, "Job", components.AutoscalerTokenWait)
	assert.Equal(t, components.AutoscalerNamespace, testutil.Field(t, job, "metadata", "namespace"))
	assert.Equal(t, "Sync", testutil.Field(t, job, "metadata", "annotations", "argocd.argoproj.io/hook"))
	assert.Equal(t, "BeforeHookCreation,HookSucceeded", testutil.Field(t, job, "metadata", "annotations", "argocd.argoproj.io/hook-delete-policy"),
		"each sync runs the wait afresh")
	assert.Equal(t, "talos-cluster-kit", testutil.Field(t, job, "metadata", "labels", "mitstack.dev/rendered-by"))
	deployment := testutil.Named(t, docs, "Deployment", components.AutoscalerName)
	assert.Less(t, testutil.SyncWave(t, job), testutil.SyncWave(t, deployment), "Argo CD applies the Deployment only once the wait has ended")
	for _, kind := range []string{"ServiceAccount", "Role", "RoleBinding"} {
		assert.Less(t, testutil.SyncWave(t, testutil.Named(t, docs, kind, components.AutoscalerTokenWait)), testutil.SyncWave(t, job),
			"the wait's %s stands before the wait, which a cluster that ran no earlier release lacks", kind)
	}
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"},
		"resourceNames": []any{components.AutoscalerSecret}, "verbs": []any{"get", "watch"}}},
		testutil.Field(t, testutil.Named(t, docs, "Role", components.AutoscalerTokenWait), "rules"))
	pod := testutil.Field(t, job, "spec", "template", "spec")
	assert.Equal(t, components.AutoscalerTokenWait, testutil.Field(t, pod, "serviceAccountName"))
	assert.Equal(t, map[string]any{"node-role.kubernetes.io/control-plane": ""}, testutil.Field(t, pod, "nodeSelector"),
		"the wait needs no worker, which a cluster may be waiting on the autoscaler for")
	assert.Equal(t, map[string]any{components.SealedForAnnotation: ""}, testutil.Field(t, job, "spec", "template", "metadata", "annotations"),
		"a rendered wait names no mark, so it passes at once")
	container := testutil.Item(t, pod, "wait", "containers")
	assert.Contains(t, testutil.Field(t, container, "env"), map[string]any{"name": "EXPECTED_MARK", "valueFrom": map[string]any{"fieldRef": map[string]any{
		"fieldPath": "metadata.annotations['" + components.SealedForAnnotation + "']"}}}, "the wait reads the mark its own pod template names")
}

// nodeGroups are the autoscaler's --nodes arguments, each min:max:type:location:name.
func nodeGroups(args []string) []string {
	var nodes []string
	for _, a := range args {
		if group, ok := strings.CutPrefix(a, "--nodes="); ok {
			nodes = append(nodes, group)
		}
	}
	return nodes
}

func expanderPriorities(t *testing.T, docs []map[string]any) map[int][]string {
	t.Helper()
	var priorities map[int][]string
	data := testutil.Field(t, testutil.Named(t, docs, "ConfigMap", "cluster-autoscaler-priority-expander"), "data", "priorities")
	require.NoError(t, yaml.Unmarshal([]byte(data.(string)), &priorities))
	return priorities
}

func TestAutoscaler_EveryTypeInEveryLocationIsASteadyGroupItFallsBackThroughInThePoolsOrderOfPreferenceAfterEveryBurstGroup(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	docs := manifestDocs(t, manifests)

	args := autoscalerArgs(t, docs)

	assert.Equal(t, []string{
		"0:20:cx43:fsn1:shop-sub-0123-steady-cx43-fsn1",
		"0:20:cx43:nbg1:shop-sub-0123-steady-cx43-nbg1",
		"0:20:cx43:hel1:shop-sub-0123-steady-cx43-hel1",
		"0:20:cpx32:fsn1:shop-sub-0123-steady-cpx32-fsn1",
		"0:20:cpx32:nbg1:shop-sub-0123-steady-cpx32-nbg1",
		"0:20:cpx32:hel1:shop-sub-0123-steady-cpx32-hel1",
		"0:18:cx43:fsn1:shop-sub-0123-burst-cx43-fsn1",
		"0:18:cx43:nbg1:shop-sub-0123-burst-cx43-nbg1",
		"0:18:cx43:hel1:shop-sub-0123-burst-cx43-hel1",
		"0:18:cpx32:fsn1:shop-sub-0123-burst-cpx32-fsn1",
		"0:18:cpx32:nbg1:shop-sub-0123-burst-cpx32-nbg1",
		"0:18:cpx32:hel1:shop-sub-0123-burst-cpx32-hel1",
	}, nodeGroups(args), "a steady group of each type in each location, none held at a size, so a type Hetzner cannot sell leaves its group empty "+
		"and the next one grows, and each type and location above the minimum as a burst group")
	for _, want := range []string{
		"--cloud-provider=hetzner",
		"--expander=priority",
		"--balance-similar-node-groups=true",
		"--balancing-label=" + components.SteadyLabel,
		"--max-nodes-total=21",
		"--scale-down-unneeded-time=15m",
		"--startup-taint=" + components.AutoscalerStartupTaint,
		"--startup-taint=node.cilium.io/agent-not-ready",
		"--scan-interval=3s",
		"--max-node-provision-time=" + components.WorkerReadyWithin.String(),
		"--max-node-startup-time=" + components.WorkerReadyWithin.String(),
	} {
		assert.Contains(t, args, want)
	}
	assert.Equal(t, map[int][]string{
		120: {"^shop-sub-0123-burst-cx43-fsn1$"}, 110: {"^shop-sub-0123-burst-cx43-nbg1$"}, 100: {"^shop-sub-0123-burst-cx43-hel1$"},
		90: {"^shop-sub-0123-burst-cpx32-fsn1$"}, 80: {"^shop-sub-0123-burst-cpx32-nbg1$"}, 70: {"^shop-sub-0123-burst-cpx32-hel1$"},
		60: {"^shop-sub-0123-steady-cx43-fsn1$"}, 50: {"^shop-sub-0123-steady-cx43-nbg1$"}, 40: {"^shop-sub-0123-steady-cx43-hel1$"},
		30: {"^shop-sub-0123-steady-cpx32-fsn1$"}, 20: {"^shop-sub-0123-steady-cpx32-nbg1$"}, 10: {"^shop-sub-0123-steady-cpx32-hel1$"},
	}, expanderPriorities(t, docs), "a job takes a burst member first; a pod that refuses one takes the pool's first type and location, "+
		"then the next when Hetzner cannot sell it, the autoscaler skipping a group it backs off")
}

func TestAutoscaler_ACeilingOnThePoolsProcessorsLimitsTheWholeClustersWithTheOtherNodesAddedAndNoCeilingSetsNoLimit(t *testing.T) {
	coresTotal := func(in components.AutoscalerInputs) (limits []string, args []string) {
		_, manifests := autoscalerManifests(t, components.Default(), in)
		args = autoscalerArgs(t, manifestDocs(t, manifests))
		for _, arg := range args {
			if strings.HasPrefix(arg, "--cores-total") {
				limits = append(limits, arg)
			}
		}
		return limits, args
	}
	capped := autoscalerInputs()
	capped.Pool.MaxProcessors, capped.Pool.OtherProcessors = 80, 28

	limits, args := coresTotal(capped)
	unlimited, uncappedArgs := coresTotal(autoscalerInputs())

	assert.Equal(t, []string{"--cores-total=0:108"}, limits, "the pool's 80 processors and the 28 of the nodes beside it, which the autoscaler counts too")
	assert.Empty(t, unlimited, "a pool with no ceiling")
	assert.Equal(t, uncappedArgs, slices.DeleteFunc(slices.Clone(args), func(arg string) bool { return slices.Contains(limits, arg) }),
		"every other flag, the limit on the count of nodes among them, is the same with a ceiling and without")
}

func TestAutoscaler_ASetServingACiliumThatNamesAnotherTaintMakesThatTaintTheStartupTaint(t *testing.T) {
	set := components.Default()
	for i, m := range set.Served {
		if m.Name == "cilium" {
			set.Served[i].Bytes = []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cilium-config\n  namespace: kube-system\n" +
				"data:\n  agent-not-ready-taint-key: example.com/agent-not-ready\n")
		}
	}
	_, manifests := autoscalerManifests(t, set, autoscalerInputs())

	args := autoscalerArgs(t, manifestDocs(t, manifests))

	assert.Contains(t, args, "--startup-taint=example.com/agent-not-ready", "the taint the served Cilium sets on a node whose agent is not running")
}

func TestAutoscaler_RefusesASetWhoseServedCiliumNamesNoAgentNotReadyTaint(t *testing.T) {
	cases := []struct {
		name   string
		cilium []byte
		want   string
	}{
		{"a set serving no Cilium", nil, "serves no Cilium manifest"},
		{"a Cilium with no cilium-config ConfigMap", []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: other\n"), "no ConfigMap cilium-config"},
		{"a cilium-config naming no taint", []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cilium-config\ndata:\n  debug: \"false\"\n"),
			"names no agent-not-ready-taint-key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			set := components.Default()
			set.Served = slices.DeleteFunc(set.Served, func(m components.Manifest) bool { return m.Name == "cilium" })
			if tc.cilium != nil {
				set.Served = append(set.Served, components.Manifest{Name: "cilium", Bytes: tc.cilium})
			}
			in := autoscalerInputs()

			_, _, err := set.Autoscaler(&in, testutil.ToolsImage)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestAutoscaler_APoolOfASetSizeHasSteadyGroupsAlone(t *testing.T) {
	in := autoscalerInputs()
	in.Pool.Min, in.Pool.Max = 4, 4
	_, manifests := autoscalerManifests(t, components.Default(), in)
	docs := manifestDocs(t, manifests)

	args := autoscalerArgs(t, docs)

	assert.Equal(t, []string{
		"0:4:cx43:fsn1:shop-sub-0123-steady-cx43-fsn1",
		"0:4:cx43:nbg1:shop-sub-0123-steady-cx43-nbg1",
		"0:4:cx43:hel1:shop-sub-0123-steady-cx43-hel1",
		"0:4:cpx32:fsn1:shop-sub-0123-steady-cpx32-fsn1",
		"0:4:cpx32:nbg1:shop-sub-0123-steady-cpx32-nbg1",
		"0:4:cpx32:hel1:shop-sub-0123-steady-cpx32-hel1",
	}, nodeGroups(args), "no member above the minimum, so no burst group")
	assert.Len(t, expanderPriorities(t, docs), 6, "each steady group in the pool's order of preference")
}

// anchors is the Deployment that holds the pool's minimum of steady members, and its pod template.
func anchors(t *testing.T, docs []map[string]any) (map[string]any, map[string]any) {
	t.Helper()
	deployment := testutil.Named(t, docs, "Deployment", components.SteadyAnchorName)
	return deployment, testutil.Field(t, deployment, "spec", "template").(map[string]any)
}

func TestAutoscaler_AnchorsKeepThePoolsMinimumOfSteadyMembersEachOnItsOwnSteadyWorker(t *testing.T) {
	in := autoscalerInputs()
	_, manifests := autoscalerManifests(t, components.Default(), in)
	docs := manifestDocs(t, manifests)

	deployment, template := anchors(t, docs)

	assert.Equal(t, components.SteadyAnchorNamespace, testutil.Field(t, deployment, "metadata", "namespace"))
	assert.EqualValues(t, in.Pool.Min, testutil.Field(t, deployment, "spec", "replicas"), "one anchor for each member of the minimum")
	labels := testutil.Field(t, template, "metadata", "labels").(map[string]any)
	assert.Contains(t, labels, components.SteadyAnchorLabel)
	assert.NotEmpty(t, labels["mitstack.dev/app"], "the admission policy refuses a pod without an app label")
	for key, value := range testutil.Field(t, deployment, "spec", "selector", "matchLabels").(map[string]any) {
		assert.Equal(t, value, labels[key], "the Deployment owns its anchors by the label %s", key)
	}
	assert.Equal(t, map[string]any{"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"}, testutil.Field(t, template, "metadata", "annotations"),
		"the autoscaler never empties a worker an anchor holds")
	pod := testutil.Field(t, template, "spec").(map[string]any)
	assert.NotContains(t, pod, "priorityClassName", "an anchor waiting for a worker makes the autoscaler order one, which a pod below its cut-off does not")
	assert.Equal(t, []any{map[string]any{"matchExpressions": []any{
		map[string]any{"key": components.SteadyLabel, "operator": "Exists"},
		map[string]any{"key": components.BurstLabel, "operator": "DoesNotExist"},
	}}}, testutil.Field(t, pod, "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms"),
		"an anchor waits for a worker of a steady group, never a burst one")
	assert.Equal(t, []any{map[string]any{
		"labelSelector": map[string]any{"matchExpressions": []any{map[string]any{"key": components.SteadyAnchorLabel, "operator": "Exists"}}},
		"topologyKey":   "kubernetes.io/hostname",
	}}, testutil.Field(t, pod, "affinity", "podAntiAffinity", "requiredDuringSchedulingIgnoredDuringExecution"),
		"no two anchors share a worker, a released one included, so the minimum counts workers")
	containers := testutil.Field(t, pod, "containers").([]any)
	require.Len(t, containers, 1)
	anchor := containers[0].(map[string]any)
	assert.Equal(t, testutil.ToolsImage, anchor["image"], "the tools image, which the admission policies take")
	assert.NotEmpty(t, testutil.Field(t, anchor, "resources", "limits", "cpu"))
	assert.NotEmpty(t, testutil.Field(t, anchor, "resources", "limits", "memory"))
	assert.Equal(t, map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "runAsNonRoot": true,
		"runAsUser": 65532, "capabilities": map[string]any{"drop": []any{"ALL"}}}, anchor["securityContext"])
	assert.Equal(t, map[string]any{"seccompProfile": map[string]any{"type": "RuntimeDefault"}}, pod["securityContext"])
	namespace := testutil.Named(t, docs, "Namespace", components.SteadyAnchorNamespace)
	assert.Equal(t, "restricted", testutil.Field(t, namespace, "metadata", "labels", "pod-security.kubernetes.io/enforce"))
}

func TestAutoscaler_ASteadyGroupsWorkersCarryTheSteadyLabelOfTheirTypeAndABurstGroupsCarryNone(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())

	config := autoscalerClusterConfig(t, manifestDocs(t, manifests))

	assert.Equal(t, "cx43", config.NodeConfigs["shop-sub-0123-steady-cx43-nbg1"].Labels[components.SteadyLabel])
	assert.Equal(t, "cpx32", config.NodeConfigs["shop-sub-0123-steady-cpx32-fsn1"].Labels[components.SteadyLabel],
		"the steady groups of one type balance over their locations, and a group of another type stays apart")
	assert.NotContains(t, config.NodeConfigs["shop-sub-0123-burst-cx43-fsn1"].Labels, components.SteadyLabel, "no anchor takes a burst member")
}

func TestAutoscaler_RendersAGroupPrefixAsLongAsTheRoomItLeaves(t *testing.T) {
	in := autoscalerInputs()
	in.NamePrefix = strings.Repeat("a", components.AutoscalerGroupPrefixRoom(in.Pool))

	_, _, err := components.Default().Autoscaler(&in, testutil.ToolsImage)

	require.NoError(t, err, "the longest group name, steady or burst, leaves Hetzner the room for a server name")
}

func TestAutoscaler_EachWorkerBootsTheNewestWorkerSnapshotWithNoUserDataAndCarriesTheClustersLabels(t *testing.T) {
	in := autoscalerInputs()
	_, manifests := autoscalerManifests(t, components.Default(), in)
	docs := manifestDocs(t, manifests)

	config := autoscalerClusterConfig(t, docs)

	assert.Equal(t, in.SnapshotLabels, config.ImagesForArch.Amd64, "the newest available snapshot the worker-image label selects")
	require.Len(t, config.NodeConfigs, 12)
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

	env := scriptContainer(t, docs, "labeller", "label-joined.sh")

	assert.Equal(t, components.AutoscalerStartupTaint, env["STARTUP_TAINT"])
	assert.Equal(t, "eu-central", env["TOPOLOGY_REGION"])
	assert.Equal(t, strings.Join([]string{
		"shop-sub-0123-steady-cx43-fsn1=fsn1=steady=cx43", "shop-sub-0123-steady-cx43-nbg1=nbg1=steady=cx43", "shop-sub-0123-steady-cx43-hel1=hel1=steady=cx43",
		"shop-sub-0123-steady-cpx32-fsn1=fsn1=steady=cpx32", "shop-sub-0123-steady-cpx32-nbg1=nbg1=steady=cpx32", "shop-sub-0123-steady-cpx32-hel1=hel1=steady=cpx32",
		"shop-sub-0123-burst-cx43-fsn1=fsn1=burst=cx43", "shop-sub-0123-burst-cx43-nbg1=nbg1=burst=cx43", "shop-sub-0123-burst-cx43-hel1=hel1=burst=cx43",
		"shop-sub-0123-burst-cpx32-fsn1=fsn1=burst=cpx32", "shop-sub-0123-burst-cpx32-nbg1=nbg1=burst=cpx32", "shop-sub-0123-burst-cpx32-hel1=hel1=burst=cpx32",
	}, " "), env["NODE_GROUPS"], "each group with its zone, kind and type")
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

// scriptContainer is the environment of the container name of the autoscaler's pod, which runs the tools image's script
// with the autoscaler's token.
func scriptContainer(t *testing.T, docs []map[string]any, name, script string) map[string]string {
	t.Helper()
	container := podContainer(t, docs, name)
	assert.Equal(t, testutil.ToolsImage, container["image"])
	assert.Equal(t, []any{"bash", tools.ScriptDir + "/" + script}, container["command"], "the Deployment runs the %s the tools image carries", name)
	assert.Contains(t, container["env"], map[string]any{"name": "HCLOUD_TOKEN", "valueFrom": map[string]any{"secretKeyRef": map[string]any{
		"name": components.AutoscalerSecret, "key": components.AutoscalerTokenItem}}}, "the %s calls Hetzner with the autoscaler's token", name)
	return valuesOf(container)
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

	env := scriptContainer(t, docs, "retirer", "retire-workers.sh")

	assert.Equal(t, "4242", env["WORKER_IMAGE"], "the image each worker the autoscaler keeps boots")
	assert.Equal(t, "4242", autoscalerClusterConfig(t, docs).ImagesForArch.Amd64,
		"the autoscaler boots the image the retirer keeps by its ID, not the newest snapshot its label selects, which a rebuild changes first")
	assert.Equal(t, "mitstack.dev/block=a-block,mitstack.dev/role=cloud-worker,mitstack.dev/subscription=sub_0123", env["SERVER_SELECTOR"],
		"the labels of every Cloud worker of the cluster")
	assert.Equal(t, valuesOf(podContainer(t, docs, "labeller"))["NODE_GROUPS"], env["NODE_GROUPS"], "the groups the labeller labels by")
	assert.NotEmpty(t, env["DRAIN_TIMEOUT"], "a drain that cannot finish ends")
	assert.Equal(t, "2", env["STEADY_MIN"], "the steady workers it keeps Ready and schedulable")
	assert.Equal(t, strconv.Itoa(int(components.WorkerReadyWithin/time.Second)), env["READY_WITHIN_SECONDS"],
		"it removes a worker not Ready for as long as the autoscaler lets one start or register")
	assert.Equal(t, components.SteadyAnchorNamespace, env["ANCHOR_NAMESPACE"])
	assert.Equal(t, components.SteadyAnchorLabel, env["ANCHOR_LABEL"], "the label it releases a worker's anchor by")
	role := testutil.Named(t, docs, "ClusterRole", components.AutoscalerName)
	assert.Contains(t, testutil.Field(t, role, "rules"), map[string]any{"apiGroups": []any{""}, "resources": []any{"nodes"},
		"verbs": []any{"watch", "list", "get", "update", "patch", "delete"}}, "the retirer deletes the Node object of a server that is gone")
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"pods"}, "verbs": []any{"patch", "delete"}}},
		anchorGrants(t, docs), "the retirer relabels an anchor and deletes a released one in the anchors' namespace and nowhere else")
}

func TestAutoscaler_TheRankerRunsInTheAutoscalersPodAndAloneRewritesThePriorityOrderWhichArgoCDLeavesToIt(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	docs := manifestDocs(t, manifests)

	env := scriptContainer(t, docs, "ranker", "rank-groups.sh")

	assert.Equal(t, valuesOf(podContainer(t, docs, "labeller"))["NODE_GROUPS"], env["NODE_GROUPS"], "the groups the autoscaler keeps, in the pool's order")
	assert.Equal(t, "cluster-autoscaler-priority-expander", env["PRIORITY_CONFIGMAP"], "the ConfigMap the priority expander reads on every scale-up")
	assert.Equal(t, components.AutoscalerNamespace, env["PRIORITY_NAMESPACE"])
	assert.Equal(t, "60", env["READ_EVERY_SECONDS"], "one read a minute, a sixtieth of the 3,600 an hour Hetzner allows a project")
	rules := testutil.Field(t, testutil.Named(t, docs, "Role", components.AutoscalerName), "rules").([]any)
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"configmaps"}, "resourceNames": []any{"cluster-autoscaler-priority-expander"},
		"verbs": []any{"patch"}}}, slices.DeleteFunc(rules, func(r any) bool { return !slices.Contains(r.(map[string]any)["verbs"].([]any), any("patch")) }),
		"the ranker patches the priority ConfigMap and no other object in the namespace")
	assert.Equal(t, []components.LiveField{{Kind: "ConfigMap", Namespace: components.AutoscalerNamespace, Name: "cluster-autoscaler-priority-expander",
		JSONPointer: "/data/priorities"}}, manifests[len(manifests)-1].LiveFields, "Argo CD creates the ConfigMap with the pool's order and never puts it back over the ranker's")
}

// anchorGrants are the rules a RoleBinding in the anchors' namespace gives the autoscaler's service account.
func anchorGrants(t *testing.T, docs []map[string]any) []any {
	t.Helper()
	var rules []any
	for _, binding := range testutil.Kind(docs, "RoleBinding") {
		if testutil.Field(t, binding, "metadata", "namespace") != components.SteadyAnchorNamespace {
			continue
		}
		assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": components.AutoscalerName, "namespace": components.AutoscalerNamespace}},
			binding["subjects"])
		name := testutil.Field(t, binding, "roleRef", "name")
		for _, role := range testutil.Kind(docs, "Role") {
			if testutil.Field(t, role, "metadata", "namespace") == components.SteadyAnchorNamespace && testutil.Field(t, role, "metadata", "name") == name {
				rules = append(rules, role["rules"].([]any)...)
			}
		}
	}
	return rules
}

func TestAutoscaler_RunnerPoolFullFiresOnAnOrderHetznerRefusedAndOnAGroupOrAPoolAtItsMaximumNamingIt(t *testing.T) {
	group := readRuleGroup(t, "logs/autoscaler.yaml")

	require.Len(t, group.Rules, 1)
	full := group.Rules[0]
	assert.Equal(t, "mitstack-autoscaler", group.Name)
	assert.Equal(t, "RunnerPoolFull", full.Alert)
	assert.Contains(t, full.Expr, `event_domain="k8s"`, "the rule reads the cluster's Kubernetes events")
	assert.Contains(t, full.Expr, `reason="FailedToScaleUpGroup"`, "the event the autoscaler records when Hetzner refuses its order")
	assert.Contains(t, full.Expr, `reason="NotTriggerScaleUp"`, "the event it records when no group may grow")
	assert.Contains(t, full.Expr, "max node group size reached", "for a group at its maximum alone")
	notes := regexp.MustCompile("note=~\"([^\"]+)\"").FindStringSubmatch(full.Expr)
	require.Len(t, notes, 2, "the pattern the rule matches the NotTriggerScaleUp notes by, in %s", full.Expr)
	matched := regexp.MustCompile("^(?:" + notes[1] + ")$")
	assert.Regexp(t, matched, `pod didn't trigger scale-up: 6 exceeded quota: "cluster-wide", resources: cpu`, "the note of a pool at its processor ceiling")
	assert.NotRegexp(t, matched, "pod didn't trigger scale-up: 6 Insufficient cpu", "the note of a pod no group's server holds")
	assert.Contains(t, full.Annotations["summary"], "{{ $labels.note }}", "the summary carries the autoscaler's note, with Hetzner's code and the group")
}

func TestAutoscaler_TheRetirerIsToldNoWorkerImageWhileNoneStands(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())

	env := valuesOf(podContainer(t, manifestDocs(t, manifests), "retirer"))

	assert.Contains(t, env, "WORKER_IMAGE")
	assert.Empty(t, env["WORKER_IMAGE"], "with no worker image standing, no worker is on an earlier one")
}

func TestAutoscaler_EachContainerOfItsPodKeepsAReadOnlyRootAndWritesTemporaryFilesToASizedVolumeAtTmp(t *testing.T) {
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	pod := testutil.Field(t, testutil.Named(t, manifestDocs(t, manifests), "Deployment", components.AutoscalerName), "spec", "template", "spec")

	var names []any
	for _, container := range testutil.Field(t, pod, "containers").([]any) {
		name := testutil.Field(t, container, "name")
		names = append(names, name)
		assert.Equal(t, true, testutil.Field(t, container, "securityContext", "readOnlyRootFilesystem"), "%s keeps its root read-only", name)
		mounts, _ := testutil.Field(t, container, "volumeMounts").([]any)
		tmp := slices.IndexFunc(mounts, func(m any) bool {
			return testutil.Field(t, m, "mountPath") == "/tmp" && testutil.Field(t, m, "readOnly") != true
		})
		if !assert.GreaterOrEqual(t, tmp, 0, "%s mounts no writable /tmp, where bash writes a here-string longer than a pipe holds; it mounts %v", name, mounts) {
			continue
		}
		volume := testutil.Item(t, pod, testutil.Field(t, mounts[tmp], "name").(string), "volumes")
		assert.Equal(t, "Memory", testutil.Field(t, volume, "emptyDir", "medium"), "only a volume in memory is capped at its size limit, since the kubelet evicts no critical pod")
		full, err := resource.ParseQuantity(fmt.Sprint(testutil.Field(t, volume, "emptyDir", "sizeLimit")))
		if assert.NoError(t, err, "the volume at the /tmp of %s has a size limit", name) {
			full.Add(resource.MustParse(testutil.Field(t, container, "resources", "requests", "memory").(string)))
			limit := resource.MustParse(testutil.Field(t, container, "resources", "limits", "memory").(string))
			assert.LessOrEqual(t, full.Cmp(limit), 0, "the memory limit of %s, %s, holds its request and a full /tmp, whose files count against it", name, &limit)
		}
	}
	assert.Subset(t, names, []any{"labeller", "retirer", "ranker"}, "the three containers running the kit's scripts are among those checked")
}

func TestAutoscaler_RefusesAPoolItCannotRender(t *testing.T) {
	cases := []struct {
		name   string
		change func(*components.AutoscalerInputs)
		want   string
	}{
		{"a minimum above the maximum", func(in *components.AutoscalerInputs) { in.Pool.Min, in.Pool.Max = 5, 4 }, "minimum"},
		{"a ceiling below no processors", func(in *components.AutoscalerInputs) { in.Pool.MaxProcessors = -8 }, "processors"},
		{"a ceiling with the processors of the other nodes unread, which would come off the pool's own", func(in *components.AutoscalerInputs) {
			in.Pool.MaxProcessors = 80
		}, "beside the pool"},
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
	assert.Equal(t, map[string]any{components.SealedForAnnotation: mark}, testutil.Field(t, doc, "spec", "template", "metadata", "annotations"),
		"Sealed Secrets gives the Secret it opens the template's annotations, so the Secret names the token it holds")
	assert.True(t, components.MarksItsSecret(sealed))
	delete(testutil.Field(t, doc, "spec").(map[string]any), "template")
	assert.False(t, components.MarksItsSecret(testutil.Stream(t, doc)), "a token sealed without the Secret's mark is told apart")
}

func autoscalerManifest(t *testing.T) []byte {
	t.Helper()
	_, manifests := autoscalerManifests(t, components.Default(), autoscalerInputs())
	return testutil.Manifest(t, components.AutoscalerName, manifests).Bytes
}

func podTemplateAnnotations(t *testing.T, manifest []byte, kind, name string) any {
	t.Helper()
	return testutil.Field(t, testutil.Named(t, testutil.Documents(t, manifest), kind, name), "spec", "template", "metadata", "annotations")
}

func TestAutoscalerStartedFor_PutsTheTokensMarkOnTheDeploymentsAndTheWaitsPodTemplatesAloneAndANewMarkReplacesIt(t *testing.T) {
	rendered := autoscalerManifest(t)

	marked, err := components.AutoscalerStartedFor(rendered, "first-mark")
	require.NoError(t, err)
	remarked, err := components.AutoscalerStartedFor(marked, "second-mark")
	require.NoError(t, err)

	for kind, name := range map[string]string{"Deployment": components.AutoscalerName, "Job": components.AutoscalerTokenWait} {
		assert.Equal(t, map[string]any{components.SealedForAnnotation: "first-mark"}, podTemplateAnnotations(t, marked, kind, name), kind)
		assert.Equal(t, map[string]any{components.SealedForAnnotation: "second-mark"}, podTemplateAnnotations(t, remarked, kind, name),
			"a %s marked before carries the new mark alone", kind)
	}
	unmarked := testutil.Documents(t, remarked)
	delete(testutil.Field(t, testutil.Named(t, unmarked, "Deployment", components.AutoscalerName), "spec", "template", "metadata").(map[string]any), "annotations")
	testutil.Field(t, testutil.Named(t, unmarked, "Job", components.AutoscalerTokenWait), "spec", "template", "metadata", "annotations").(map[string]any)[components.SealedForAnnotation] = ""
	assert.Equal(t, testutil.Documents(t, rendered), unmarked, "every other field of every document stays as rendered")
}

func TestAutoscalerStartedFor_RefusesAManifestWhoseDeploymentOrWaitItCannotMark(t *testing.T) {
	rendered := testutil.Documents(t, autoscalerManifest(t))
	without := func(kind, name string) []byte {
		var kept []map[string]any
		for _, doc := range rendered {
			if doc["kind"] != kind || testutil.Field(t, doc, "metadata", "name") != name {
				kept = append(kept, doc)
			}
		}
		return testutil.Stream(t, kept...)
	}
	for name, manifest := range map[string][]byte{
		"no Deployment":   without("Deployment", components.AutoscalerName),
		"no token wait":   without("Job", components.AutoscalerTokenWait),
		"no pod template": []byte("apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: " + components.AutoscalerName + "\nspec:\n  replicas: 1\n"),
		"no YAML":         []byte("kind: [Deployment\n"),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := components.AutoscalerStartedFor(manifest, "a-mark")
			assert.Error(t, err, "an autoscaler pod the mark cannot reach would keep reading the old token")
		})
	}
}
