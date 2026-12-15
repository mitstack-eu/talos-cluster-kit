package workerimage_test

// A dedicated server's image server is made by a Job like the pool's, from the control plane's keys and its card.

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const (
	readKey = "fedcba9876543210fedcba9876543210"
	testMAC = "9c:6b:00:55:d8:f5"
)

var box = workerimage.Box{Hostname: "shop-worker", MAC: testMAC, VLAN: 4000, Address: netip.MustParsePrefix("10.0.1.2/24"), Location: "nbg1", Port: 8443}

func dedicatedBuild() workerimage.DedicatedBuild {
	b := build()
	return workerimage.DedicatedBuild{ToolsImage: b.ToolsImage, Key: readKey, Profile: profile, Extensions: controlplane.NewWorkerBuild(profile).Extensions,
		Box: box, Order: b.Order}
}

// dedicatedImage is the image server's render of box for workers of profile, with the extensions a build for it carries.
func dedicatedImage(t *testing.T) workerimage.DedicatedImage {
	t.Helper()
	return workerimage.DedicatedImage{Release: "sha256:" + strings.Repeat("a", 64), Profile: encoded(t, profile), Box: encoded(t, box),
		Extensions: controlplane.NewWorkerBuild(profile).Extensions}
}

// renderEnv is the value of each environment variable the render container is given.
func renderEnv(t *testing.T, renderer map[string]any) map[string]string {
	t.Helper()
	env := map[string]string{}
	for _, e := range testutil.Field(t, renderer, "env").([]any) {
		if v, ok := e.(map[string]any)["value"].(string); ok {
			env[e.(map[string]any)["name"].(string)] = v
		}
	}
	return env
}

func encoded(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	require.NoError(t, err)
	return string(data)
}

func TestDedicatedJob_RendersTheDedicatedServersImageServerFromTheBoxAndLabelsItWithThePin(t *testing.T) {
	job, err := workerimage.DedicatedJob(dedicatedBuild())
	require.NoError(t, err)
	docs := testutil.Documents(t, job)
	pod := testutil.Field(t, testutil.Named(t, docs, "Job", workerimage.DedicatedJobName(readKey)), "spec", "template", "spec").(map[string]any)
	renderer, creator := testutil.Item(t, pod, render, "initContainers"), testutil.Item(t, pod, create, "containers")

	script := testutil.Field(t, renderer, "command").([]any)[2].(string)
	assert.Contains(t, script, `worker-image render-dedicated --release "$RELEASE" --profile "$PROFILE" --box "$BOX"`)
	assert.Contains(t, script, `--pin-file "$WORK/pin"`)
	assert.Contains(t, testutil.Field(t, creator, "command").([]any)[2].(string), `--pin-file "$WORK/pin"`)
	assert.JSONEq(t, encoded(t, box), renderEnv(t, renderer)["BOX"])
	assert.Contains(t, mounts(t, creator), "work", "the create reads the pin the render wrote")
}

func TestDedicatedJob_HandsTheRenderTheSystemExtensionsTheWorkersImageCarries(t *testing.T) {
	job, err := workerimage.DedicatedJob(dedicatedBuild())
	require.NoError(t, err)
	pod := testutil.Field(t, testutil.Named(t, testutil.Documents(t, job), "Job", workerimage.DedicatedJobName(readKey)), "spec", "template", "spec").(map[string]any)
	renderer := testutil.Item(t, pod, render, "initContainers")

	script := testutil.Field(t, renderer, "command").([]any)[2].(string)

	assert.Contains(t, script, `--extensions "$EXTENSIONS"`)
	assert.Equal(t, tools.Pin("TALOS_CRUN_EXTENSION"), renderEnv(t, renderer)["EXTENSIONS"], "the extensions the render is handed")
}

func TestDedicatedJob_RefusesAWorkerOfRunnersThatIsolateJobsWithoutTheCrunExtensionNamingTheWorker(t *testing.T) {
	b := dedicatedBuild()
	b.Extensions = nil

	got, err := workerimage.DedicatedJob(b)

	assert.ErrorIs(t, err, controlplane.ErrWorkerWithoutCrun)
	assert.ErrorContains(t, err, box.Hostname)
	assert.Nil(t, got)
}

func TestDedicatedJob_RefusesABuildWithoutAKey(t *testing.T) {
	b := dedicatedBuild()
	b.Key = ""

	got, err := workerimage.DedicatedJob(b)

	assert.Error(t, err)
	assert.Nil(t, got)
}

func TestDedicatedPath_IsApartFromThePoolsWorkerImagePath(t *testing.T) {
	name, path := workerimage.DedicatedJobName(readKey), workerimage.DedicatedPath(readKey)

	assert.Equal(t, "mitstack-robot-image-fedcba987654", name)
	assert.Equal(t, etcd.RemovalDir+name+".yaml", path)
	assert.True(t, workerimage.IsDedicatedPath(path))
	assert.False(t, workerimage.IsPath(path), "the pool's paths hold no dedicated server's Job")
	assert.False(t, workerimage.IsDedicatedPath(workerimage.Path(fingerprint)), "the dedicated paths hold no pool's Job")
}

func TestRenderDedicated_ServesTheWorkersConfigurationForTheCardItReadAndPinsTheKeyItServesUnder(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)

	userData, pin, err := workerimage.RenderDedicated(config, dedicatedImage(t), time.Now())

	require.NoError(t, err)
	files := testutil.UserDataFiles(t, userData)
	text := files[workerimage.ServeConfigPath]
	assert.Contains(t, text, `mac(link.permanent_addr) == "`+testMAC+`"`)
	assert.Contains(t, text, "shop-worker")
	worker := testutil.Documents(t, []byte(text))
	assert.Equal(t, "nbg1", testutil.Field(t, testutil.Kind(worker, "KubeNodeConfig")[0], "labels", "topology.kubernetes.io/zone"))
	sum, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(pin, "sha256//"))
	require.NoError(t, err)
	assert.Len(t, sum, 32, "the pin is a sha256// hash")
	assert.NotEmpty(t, files[serve.KeyPath], "the image server holds the key the pin names")
}

func TestRenderDedicated_BuildsTheWorkersImageWithEachSystemExtensionItIsHanded(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)

	userData, _, err := workerimage.RenderDedicated(config, dedicatedImage(t), time.Now())

	require.NoError(t, err)
	commands := testutil.UserDataCommands(t, userData)
	require.Len(t, commands, 1, "the image server runs one command")
	command := commands[0]
	at := slices.Index(command, "--system-extension-image")
	require.NotEqual(t, -1, at, "the build command %v hands imager no extension", command)
	assert.Equal(t, tools.Pin("TALOS_CRUN_EXTENSION"), command[at+1], "the extension of the build command %v", command)
}

func TestRenderDedicated_RefusesAWorkerOfRunnersThatIsolateJobsWithoutTheCrunExtensionNamingTheWorker(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	image := dedicatedImage(t)
	image.Extensions = nil

	userData, pin, err := workerimage.RenderDedicated(config, image, time.Now())

	assert.ErrorIs(t, err, controlplane.ErrWorkerWithoutCrun)
	assert.ErrorContains(t, err, box.Hostname)
	assert.Empty(t, userData+pin)
}

func TestRenderDedicated_RefusesABoxItCannotRead(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	noCard := box
	noCard.MAC = "not a card"
	for name, b := range map[string]string{"no JSON": "{not json", "no card": encoded(t, noCard)} {
		image := dedicatedImage(t)
		image.Box = b

		userData, pin, err := workerimage.RenderDedicated(config, image, time.Now())

		assert.Error(t, err, name)
		assert.Empty(t, userData+pin, name)
	}
}

func TestPinLabels_HoldThePinInLabelValuesAndPinOfReadsItBack(t *testing.T) {
	pin := "sha256//" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x5a}, 32))

	labels, err := workerimage.PinLabels(pin)

	require.NoError(t, err)
	for k, v := range labels {
		assert.LessOrEqual(t, len(v), 63, k)
		assert.NotContains(t, v, "/", k)
	}
	got, ok := workerimage.PinOf(labels)
	assert.True(t, ok)
	assert.Equal(t, pin, got)
	_, ok = workerimage.PinOf(map[string]string{controlplane.KeyRole: "worker-builder"})
	assert.False(t, ok, "labels with no pin")
	for _, wrong := range []string{"", "sha256//short", "sha1//" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))} {
		_, err := workerimage.PinLabels(wrong)
		assert.Error(t, err, wrong)
	}
}

func TestCreateImageServer_OrdersOnceWithThePinLabelsBesideTheOrdersOwn(t *testing.T) {
	cloud := cloudtest.New(func() time.Time { return time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC) })
	pin := "sha256//" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x5a}, 32))
	order := dedicatedBuild().Order
	order.Types, order.Locations = []string{"cx23"}, []string{"fsn1"}

	for range 2 {
		_, err := workerimage.CreateImageServer(t.Context(), cloud, encoded(t, order), "#cloud-config\n", pin)
		require.NoError(t, err)
	}

	require.Len(t, cloud.ServerSpecs, 1, "the image server is ordered once")
	got, ok := workerimage.PinOf(cloud.ServerSpecs[0].Labels)
	assert.True(t, ok)
	assert.Equal(t, pin, got)
	assert.Equal(t, order.Spec.Labels[controlplane.KeyBlock], cloud.ServerSpecs[0].Labels[controlplane.KeyBlock])
	assert.NotContains(t, order.Spec.Labels, workerimage.KeyPinHead, "the order passed in stays unchanged")
}
