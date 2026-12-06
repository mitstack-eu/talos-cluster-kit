package workerimage_test

// The worker image Job renders a worker's configuration from the control plane's own keys and orders its builder.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const fingerprint = "0123456789abcdef0123456789abcdef"

var profile = nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true, Autoscaled: true}

func order() controlplane.WorkerBuilderOrder {
	labels := map[string]string{controlplane.KeyBlock: "a-block", controlplane.KeySubscription: "sub_0123456789ab",
		controlplane.KeyRole: string(controlplane.RoleWorkerBuilder), controlplane.KeyWorkerConfig: fingerprint}
	return controlplane.WorkerBuilderOrder{
		Spec: controlplane.ServerSpec{Name: "shop-sub-0123-worker-builder", ServerType: "cx23", Location: "fsn1", Image: "docker-ce",
			Labels: labels, FirewallIDs: []int64{4712}, Stopped: true},
		Selector: "mitstack.dev/block=a-block,mitstack.dev/subscription=sub_0123456789ab,mitstack.dev/role=worker-builder",
	}
}

func build() workerimage.Build {
	return workerimage.Build{ToolsImage: testutil.ToolsImage, Fingerprint: fingerprint, Profile: profile, Order: order()}
}

func renderJob(t *testing.T) []map[string]any {
	t.Helper()
	job, err := workerimage.Job(build())
	require.NoError(t, err)
	return testutil.Documents(t, job)
}

func podSpec(t *testing.T, docs []map[string]any) map[string]any {
	t.Helper()
	job := testutil.Named(t, docs, "Job", workerimage.JobName(fingerprint))
	return testutil.Field(t, job, "spec", "template", "spec").(map[string]any)
}

// container is the pod's container or init container called name.
func container(t *testing.T, docs []map[string]any, name string) map[string]any {
	t.Helper()
	pod := podSpec(t, docs)
	for _, list := range []string{"initContainers", "containers"} {
		entries, _ := pod[list].([]any)
		for _, c := range entries {
			if c.(map[string]any)["name"] == name {
				return c.(map[string]any)
			}
		}
	}
	require.FailNow(t, "no container "+name+" in the worker image Job's pod")
	return nil
}

// mounts are the volumes a container mounts, by the volume's name.
func mounts(c map[string]any) []string {
	var names []string
	entries, _ := c["volumeMounts"].([]any)
	for _, m := range entries {
		names = append(names, m.(map[string]any)["name"].(string))
	}
	return names
}

// volume is the pod's volume called name.
func volume(t *testing.T, docs []map[string]any, name string) map[string]any {
	t.Helper()
	for _, v := range testutil.Field(t, podSpec(t, docs), "volumes").([]any) {
		if v.(map[string]any)["name"] == name {
			return v.(map[string]any)
		}
	}
	require.FailNow(t, "no volume "+name+" in the worker image Job's pod")
	return nil
}

func env(c map[string]any) map[string]string {
	values := map[string]string{}
	entries, _ := c["env"].([]any)
	for _, e := range entries {
		entry := e.(map[string]any)
		if v, ok := entry["value"].(string); ok {
			values[entry["name"].(string)] = v
		}
	}
	return values
}

const (
	render = "render-worker-configuration"
	create = "create-worker-builder"
)

func TestJob_RunsInTheTalosAPINamespaceOnAControlPlaneNodeUnderTheToolsImage(t *testing.T) {
	docs := renderJob(t)

	job := testutil.Named(t, docs, "Job", workerimage.JobName(fingerprint))

	assert.Equal(t, nodeconfig.TalosAPINamespace, testutil.Field(t, job, "metadata", "namespace"))
	assert.Equal(t, map[string]any{"node-role.kubernetes.io/control-plane": ""}, podSpec(t, docs)["nodeSelector"])
	for _, name := range []string{render, create} {
		assert.Equal(t, testutil.ToolsImage, container(t, docs, name)["image"], "the image of %s", name)
	}
}

func TestJob_GivesTheRenderTheTalosIdentityAloneAndTheCreateTheKubernetesTokenAlone(t *testing.T) {
	docs := renderJob(t)

	renderMounts, createMounts := mounts(container(t, docs, render)), mounts(container(t, docs, create))

	assert.ElementsMatch(t, []string{"talos-secrets", "work"}, renderMounts, "the render's mounts")
	assert.ElementsMatch(t, []string{"kube-api-access", "work"}, createMounts, "the create's mounts")
	assert.Equal(t, false, podSpec(t, docs)["automountServiceAccountToken"], "the pod mounts no token into every container")
	accounts := map[any]map[string]any{}
	for _, sa := range testutil.Kind(docs, "ServiceAccount") {
		assert.Equal(t, workerimage.JobName(fingerprint), testutil.Field(t, sa, "metadata", "name"), "the %s account's name", sa["apiVersion"])
		accounts[sa["apiVersion"]] = sa
	}
	require.Len(t, accounts, 2, "a Talos and a Kubernetes account")
	assert.Equal(t, []any{"os:admin"}, testutil.Field(t, accounts["talos.dev/v1alpha1"], "spec", "roles"),
		"the only Talos role a node's configuration is read with")
	assert.Equal(t, false, accounts["v1"]["automountServiceAccountToken"], "the Kubernetes account mounts no token by itself")
	projected := testutil.Field(t, volume(t, docs, "kube-api-access"), "projected", "sources").([]any)
	assert.Contains(t, projected, map[string]any{"serviceAccountToken": map[string]any{"path": "token", "expirationSeconds": 600}})
	assert.Equal(t, workerimage.JobName(fingerprint), testutil.Field(t, volume(t, docs, "talos-secrets"), "secret", "secretName"))
}

func TestJob_ReadsTheAutoscalersTokenThroughARoleThatGetsThatOneSecretAlone(t *testing.T) {
	docs := renderJob(t)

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

func TestJob_KeepsTheWorkersConfigurationInMemory(t *testing.T) {
	docs := renderJob(t)

	work := volume(t, docs, "work")

	assert.Equal(t, map[string]any{"medium": "Memory"}, work["emptyDir"], "the worker's configuration holds the cluster's join keys")
}

// fakeTools writes a talosctl that prints a control plane's configuration, a kubectl that prints the token in base64
// and a worker-image that records what it was handed, and gives the PATH that finds them first.
func fakeTools(t *testing.T, dir, config, token string) string {
	t.Helper()
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o755))
	scripts := map[string]string{
		"talosctl": "#!/bin/bash\nprintf '%s' '" + config + "'\n",
		"kubectl":  "#!/bin/bash\nprintf '%s' '" + base64.StdEncoding.EncodeToString([]byte(token)) + "'\n",
		"worker-image": `#!/bin/bash
case "$1" in
render) cat >"$SEEN/config"; printf '%s' "$*" >"$SEEN/render-args"; printf 'user-data-holding-the-join-keys' ;;
create) printf '%s' "$HCLOUD_TOKEN" >"$SEEN/token"; cp "$5" "$SEEN/user-data"; printf '%s' "$3" >"$SEEN/order" ;;
esac
`,
	}
	for name, script := range scripts {
		require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755))
	}
	return bin + ":" + os.Getenv("PATH")
}

// runContainer runs the container's command as its pod would, with the environment it names and extra.
func runContainer(t *testing.T, c map[string]any, extra ...string) string {
	t.Helper()
	command := testutil.Field(t, c, "command").([]any)
	var args []string
	for _, a := range command[1:] {
		args = append(args, a.(string))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, command[0].(string), args...)
	for name, value := range env(c) {
		cmd.Env = append(cmd.Env, name+"="+value)
	}
	cmd.Env = append(cmd.Env, extra...)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "the %s container: %s", c["name"], out)
	return string(out)
}

func TestJob_HandsTheConfigurationAndTheTokenOnAndPrintsNeitherNorTheUserData(t *testing.T) {
	dir := t.TempDir()
	work, seen := filepath.Join(dir, "work"), filepath.Join(dir, "seen")
	require.NoError(t, os.MkdirAll(work, 0o700))
	require.NoError(t, os.MkdirAll(seen, 0o700))
	const config, token = "control-plane-configuration-holding-every-ca-key", "hcloud-token-of-the-autoscaler"
	path := fakeTools(t, dir, config, token)
	docs := renderJob(t)
	extra := []string{"PATH=" + path, "SEEN=" + seen, "HOST_IP=10.0.0.3", "WORK=" + work}

	output := runContainer(t, container(t, docs, render), extra...) + runContainer(t, container(t, docs, create), extra...)

	for what, value := range map[string]string{"configuration": config, "token": token, "user data": "user-data-holding-the-join-keys"} {
		assert.NotContains(t, output, value, "the Job's log holds the %s", what)
	}
	read := func(name string) string {
		data, err := os.ReadFile(filepath.Join(seen, name))
		require.NoError(t, err, "what worker-image was handed as %s", name)
		return string(data)
	}
	assert.Equal(t, config, read("config"), "the control plane's configuration the render reads")
	assert.Equal(t, token, read("token"), "the token the create orders with")
	assert.Equal(t, "user-data-holding-the-join-keys", read("user-data"), "the user data the create orders with")
	wantProfile, err := json.Marshal(profile)
	require.NoError(t, err)
	release, err := noderollout.Release(testutil.ToolsImage)
	require.NoError(t, err)
	assert.Equal(t, "render --release "+release+" --profile "+string(wantProfile), read("render-args"), "the arguments the render is handed")
	var handed controlplane.WorkerBuilderOrder
	require.NoError(t, json.Unmarshal([]byte(read("order")), &handed))
	assert.Equal(t, order(), handed, "the order the create is handed")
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
		t.Run(name, func(t *testing.T) {
			b := build()
			change(&b)

			got, err := workerimage.Job(b)

			require.Error(t, err)
			assert.Nil(t, got)
		})
	}
}

func controlPlaneConfiguration(t *testing.T) []byte {
	t.Helper()
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	return config
}

func TestRender_IsTheUserDataTheProfilesBuildGivesTheControlPlanesConfiguration(t *testing.T) {
	config := controlPlaneConfiguration(t)
	encoded, err := json.Marshal(profile)
	require.NoError(t, err)
	release, err := noderollout.Release(testutil.ToolsImage)
	require.NoError(t, err)
	want, err := controlplane.NewWorkerBuild(profile).UserData(config, release)
	require.NoError(t, err)

	got, err := workerimage.Render(config, release, string(encoded))

	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestRender_RefusesAProfileItCannotReadAndAnIncompleteControlPlane(t *testing.T) {
	_, err := workerimage.Render(controlPlaneConfiguration(t), "sha256:"+strings.Repeat("0", 64), "{not json")
	require.Error(t, err, "a profile that is no JSON")

	_, err = workerimage.Render([]byte("version: v1alpha1\nmachine:\n    type: controlplane\n"), "sha256:"+strings.Repeat("0", 64), "{}")

	require.ErrorIs(t, err, nodeconfig.ErrIncompleteControlPlane, "a control plane that holds no keys")
}

func TestCreate_OrdersTheWorkerBuilderOnceWithTheUserData(t *testing.T) {
	cloud := cloudtest.New(func() time.Time { return time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC) })
	encoded, err := json.Marshal(order())
	require.NoError(t, err)

	first, err := workerimage.Create(context.Background(), cloud, string(encoded), "#cloud-config\n")
	require.NoError(t, err)
	second, err := workerimage.Create(context.Background(), cloud, string(encoded), "#cloud-config\n")
	require.NoError(t, err)

	assert.True(t, first, "the first create orders the builder")
	assert.False(t, second, "a second create of a builder that stands orders none")
	require.Len(t, cloud.ServerSpecs, 1, "the servers ordered")
	want := order().Spec
	want.UserData = "#cloud-config\n"
	assert.Equal(t, want, cloud.ServerSpecs[0])
}

func TestCreate_RefusesAnOrderItCannotRead(t *testing.T) {
	cloud := cloudtest.New(time.Now)

	_, err := workerimage.Create(context.Background(), cloud, "{not json", "#cloud-config\n")

	require.Error(t, err)
	assert.Empty(t, cloud.ServerSpecs, "the servers ordered")
}
