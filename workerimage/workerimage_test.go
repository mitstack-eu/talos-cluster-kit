package workerimage_test

// The worker image Job renders a worker's configuration from the control plane's own keys and orders its builder.

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const (
	fingerprint = "0123456789abcdef0123456789abcdef"
	render      = "render-worker-configuration"
	create      = "create-worker-builder"
)

var profile = nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true, Autoscaled: true}

func build() workerimage.Build {
	labels := map[string]string{controlplane.KeyBlock: "a-block", controlplane.KeySubscription: "sub_0123456789ab",
		controlplane.KeyRole: string(controlplane.RoleWorkerBuilder), controlplane.KeyWorkerConfig: fingerprint}
	return workerimage.Build{ToolsImage: testutil.ToolsImage, Fingerprint: fingerprint, Profile: profile, Order: controlplane.WorkerBuilderOrder{
		Spec: controlplane.ServerSpec{Name: "shop-sub-0123-worker-builder", ServerType: "cx23", Location: "fsn1", Image: "docker-ce",
			Labels: labels, FirewallIDs: []int64{4712}, Stopped: true},
		Selector: "mitstack.dev/block=a-block,mitstack.dev/subscription=sub_0123456789ab,mitstack.dev/role=worker-builder",
	}}
}

// rendered is the Job's objects and its pod's spec, with render as the init container and create as the container.
func rendered(t *testing.T) (docs []map[string]any, pod, renderer, creator map[string]any) {
	t.Helper()
	job, err := workerimage.Job(build())
	require.NoError(t, err)
	docs = testutil.Documents(t, job)
	pod = testutil.Field(t, testutil.Named(t, docs, "Job", workerimage.JobName(fingerprint)), "spec", "template", "spec").(map[string]any)
	return docs, pod, testutil.Item(t, pod, render, "initContainers"), testutil.Item(t, pod, create, "containers")
}

func mounts(t *testing.T, container map[string]any) []string {
	var names []string
	for _, m := range testutil.Field(t, container, "volumeMounts").([]any) {
		names = append(names, testutil.Field(t, m, "name").(string))
	}
	return names
}

func TestJob_RunsInTheTalosAPINamespaceOnAControlPlaneNodeUnderTheToolsImage(t *testing.T) {
	docs, pod, renderer, creator := rendered(t)

	assert.Equal(t, nodeconfig.TalosAPINamespace, testutil.Field(t, testutil.Named(t, docs, "Job", workerimage.JobName(fingerprint)), "metadata", "namespace"))
	assert.Equal(t, map[string]any{"node-role.kubernetes.io/control-plane": ""}, pod["nodeSelector"])
	assert.Equal(t, testutil.ToolsImage, renderer["image"], "the render's image")
	assert.Equal(t, testutil.ToolsImage, creator["image"], "the create's image")
}

func TestJob_NamesTheWorkersConfigurationByTheFingerprintItsImageIsLabelledWith(t *testing.T) {
	_, _, renderer, creator := rendered(t)

	assert.Equal(t, "worker-config:"+fingerprint, testutil.ContainerEnv(t, renderer)["CONFIG_NAME"], "the name the render annotates the configuration with")
	assert.Contains(t, testutil.ContainerEnv(t, creator)["ORDER"], `"`+controlplane.KeyWorkerConfig+`":"`+fingerprint+`"`, "the label of the builder, which its image takes")
}

func TestJob_RunsOnACordonedSoleControlPlaneNodeAndCountsNoEvictionAgainstItsRetries(t *testing.T) {
	docs, pod, _, _ := rendered(t)

	assert.Contains(t, pod["tolerations"], map[string]any{"key": "node.kubernetes.io/unschedulable", "operator": "Exists", "effect": "NoSchedule"},
		"the tolerations of a pod whose cluster may run one control-plane node, cordoned by a rollout")
	rules := testutil.Field(t, testutil.Named(t, docs, "Job", workerimage.JobName(fingerprint)), "spec", "podFailurePolicy", "rules")
	assert.Contains(t, rules, map[string]any{"action": "Ignore", "onPodConditions": []any{map[string]any{"type": "DisruptionTarget"}}},
		"the rule that keeps a pod a drain evicts from counting as a failed attempt")
}

func TestJob_FailsAtOnceOnARefusalFromEitherStepAndRetriesAnyOtherFailureAcrossMostOfItsDeadline(t *testing.T) {
	docs, _, _, _ := rendered(t)
	spec := testutil.Field(t, testutil.Named(t, docs, "Job", workerimage.JobName(fingerprint)), "spec").(map[string]any)

	for _, step := range []string{render, create} {
		assert.Contains(t, testutil.Field(t, spec, "podFailurePolicy", "rules"), map[string]any{"action": "FailJob",
			"onExitCodes": map[string]any{"containerName": step, "operator": "In", "values": []any{workerimage.ExitRefused}}},
			"the rule that fails the Job at once when its %s step refuses", step)
	}
	// The Job controller waits ten seconds before its first retry and twice as long before each next one.
	var waited time.Duration
	for retry := range spec["backoffLimit"].(int) {
		waited += 10 * time.Second << retry
	}
	deadline := time.Duration(spec["activeDeadlineSeconds"].(int)) * time.Second
	assert.Greater(t, waited, deadline/2, "how long the retries of a passing failure wait in all, within the deadline of %s", deadline)
	assert.Less(t, waited, deadline, "how long the retries of a passing failure wait in all, which the deadline bounds")
}

func TestJob_GivesTheRenderTheTalosIdentityAloneAndTheCreateTheKubernetesTokenAloneAndKeepsTheirWorkInMemory(t *testing.T) {
	docs, pod, renderer, creator := rendered(t)

	assert.ElementsMatch(t, []string{"talos-secrets", "work"}, mounts(t, renderer), "the render's mounts")
	assert.ElementsMatch(t, []string{"kube-api-access", "work"}, mounts(t, creator), "the create's mounts")
	assert.Equal(t, false, pod["automountServiceAccountToken"], "the pod mounts no token into every container")
	accounts := map[any]map[string]any{}
	for _, sa := range testutil.Kind(docs, "ServiceAccount") {
		assert.Equal(t, workerimage.JobName(fingerprint), testutil.Field(t, sa, "metadata", "name"), "the %s account's name", sa["apiVersion"])
		accounts[sa["apiVersion"]] = sa
	}
	require.Len(t, accounts, 2, "a Talos and a Kubernetes account")
	assert.Equal(t, []any{"os:admin"}, testutil.Field(t, accounts["talos.dev/v1alpha1"], "spec", "roles"), "the only Talos role a node's configuration is read with")
	assert.Equal(t, false, accounts["v1"]["automountServiceAccountToken"], "the Kubernetes account mounts no token by itself")
	assert.Contains(t, testutil.Field(t, testutil.Item(t, pod, "kube-api-access", "volumes"), "projected", "sources"),
		map[string]any{"serviceAccountToken": map[string]any{"path": "token", "expirationSeconds": 600}})
	assert.Equal(t, workerimage.JobName(fingerprint), testutil.Field(t, testutil.Item(t, pod, "talos-secrets", "volumes"), "secret", "secretName"))
	assert.Equal(t, map[string]any{"medium": "Memory"}, testutil.Item(t, pod, "work", "volumes")["emptyDir"], "the worker's configuration holds the cluster's join keys")
}

func TestJob_ReadsTheAutoscalersTokenThroughARoleThatGetsThatOneSecretAlone(t *testing.T) {
	docs, _, _, _ := rendered(t)

	role := testutil.Named(t, docs, "Role", workerimage.JobName(fingerprint))
	binding := testutil.Named(t, docs, "RoleBinding", workerimage.JobName(fingerprint))

	assert.Equal(t, components.AutoscalerNamespace, testutil.Field(t, role, "metadata", "namespace"))
	assert.Equal(t, []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"},
		"resourceNames": []any{components.AutoscalerSecret}, "verbs": []any{"get"}}}, role["rules"])
	assert.Equal(t, components.AutoscalerNamespace, testutil.Field(t, binding, "metadata", "namespace"))
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": workerimage.JobName(fingerprint),
		"namespace": nodeconfig.TalosAPINamespace}}, binding["subjects"])
	assert.Empty(t, testutil.Kind(docs, "ClusterRole"), "the Job holds no grant across the cluster")
	assert.Empty(t, testutil.Kind(docs, "ClusterRoleBinding"), "the Job holds no grant across the cluster")
}

func TestJobName_NamesTheFingerprintAndPathPutsItWhereTheClustersOwnApplicationAppliesIt(t *testing.T) {
	name, path := workerimage.JobName(fingerprint), workerimage.Path(fingerprint)

	assert.Equal(t, "mitstack-worker-image-0123456789ab", name)
	assert.Equal(t, etcd.RemovalDir+name+".yaml", path)
	assert.True(t, workerimage.IsPath(path), "IsPath(%q)", path)
	for _, other := range []string{noderollout.Path("sha256:"+strings.Repeat("0", 64), "fsn1"), etcd.RemovalPath("shop-node-fsn1"),
		"cluster/mitstack-worker-image-0123.yaml", "apps/mitstack-worker-image-0123456789ab.yaml"} {
		assert.False(t, workerimage.IsPath(other), "IsPath(%q)", other)
	}
}

func TestJob_RefusesABuildWithoutAToolsImageByDigestOrAFingerprint(t *testing.T) {
	for name, change := range map[string]func(*workerimage.Build){
		"no tools image":           func(b *workerimage.Build) { b.ToolsImage = "" },
		"a tools image by its tag": func(b *workerimage.Build) { b.ToolsImage = "ghcr.io/mitstack-eu/talos-tools:v0.1.0" },
		"no fingerprint":           func(b *workerimage.Build) { b.Fingerprint = "" },
	} {
		b := build()
		change(&b)

		got, err := workerimage.Job(b)

		assert.Error(t, err, name)
		assert.Nil(t, got, name)
	}
}
