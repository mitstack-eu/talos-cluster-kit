// worker-image renders a worker's builder from the control plane's configuration and orders it in the cluster's project.
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const (
	release = "sha256:5f0c1b2a3d4e5f60718293a4b5c6d7e8f90123456789abcdef0123456789abcd"
	profile = `{"runsCIJobs":true,"isolatesJobs":true,"autoscaled":true,"appsOnWorkers":false}`
)

var workerProfile = nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true, Autoscaled: true}

var order = controlplane.WorkerBuilderOrder{
	Spec: controlplane.ServerSpec{Name: "shop-sub-0123-worker-builder", ServerType: "cx23", Location: "fsn1", Image: "docker-ce",
		Labels: map[string]string{controlplane.KeyRole: string(controlplane.RoleWorkerBuilder)}, Stopped: true},
	Selector: "mitstack.dev/role=worker-builder", Types: []string{"cx23"}, Locations: []string{"fsn1"},
}

func noCloud() (controlplane.API, error) { return nil, errors.New("this run orders nothing") }

func encoded(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	require.NoError(t, err)
	return string(data)
}

func TestRun_RenderPrintsTheWorkerBuildersUserDataFromTheControlPlanesConfigurationOnStdin(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	want, err := controlplane.NewWorkerBuild(workerProfile).UserData(config, release)
	require.NoError(t, err)
	var stdout, stderr bytes.Buffer

	code := run([]string{"render", "--release", release, "--profile", profile}, bytes.NewReader(config), &stdout, &stderr, noCloud)

	require.Equal(t, 0, code, stderr.String())
	assert.Equal(t, want, stdout.String())
	assert.Empty(t, stderr.String())
}

func TestRun_RenderExitsRefusedPrintingNothingForAControlPlaneLackingAKey(t *testing.T) {
	keyless := "version: v1alpha1\nmachine:\n    type: controlplane\n"
	var stdout, stderr bytes.Buffer

	code := run([]string{"render", "--release", release, "--profile", profile}, strings.NewReader(keyless), &stdout, &stderr, noCloud)

	assert.Equal(t, exitRefused, code, stderr.String())
	assert.Empty(t, stdout.String())
	assert.Contains(t, stderr.String(), nodeconfig.ErrIncompleteControlPlane.Error())
}

func TestRun_RefusesAWrongCallWithTheUsageExitCode(t *testing.T) {
	for name, args := range map[string][]string{
		"no subcommand":              nil,
		"an unknown subcommand":      {"build"},
		"a render with no release":   {"render", "--profile", profile},
		"a render with no profile":   {"render", "--release", release},
		"a create with no order":     {"create", "--user-data", "/work/user-data"},
		"a create with no user data": {"create", "--order", "{}"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer

			code := run(args, strings.NewReader(""), &stdout, &stderr, noCloud)

			assert.Equal(t, exitUsage, code, stderr.String())
			assert.Empty(t, stdout.String())
		})
	}
}

func TestRun_FailsAProfileOrAnOrderItCannotReadOrderingNothing(t *testing.T) {
	cloud := cloudtest.New(time.Now)
	userData := filepath.Join(t.TempDir(), "user-data")
	require.NoError(t, os.WriteFile(userData, []byte("#cloud-config\n"), 0o600))
	for name, args := range map[string][]string{
		"a profile that is no JSON": {"render", "--release", release, "--profile", "{not json"},
		"an order that is no JSON":  {"create", "--order", "{not json", "--user-data", userData},
	} {
		var stdout, stderr bytes.Buffer

		code := run(args, strings.NewReader("version: v1alpha1\n"), &stdout, &stderr, func() (controlplane.API, error) { return cloud, nil })

		assert.Equal(t, exitFailed, code, "%s: %s", name, stderr.String())
		assert.Empty(t, stdout.String(), name)
	}
	assert.Empty(t, cloud.ServerSpecs, "the servers ordered")
}

func TestRun_CreateOrdersTheWorkerBuilderOnceWithTheUserDataAndPrintsNoneOfIt(t *testing.T) {
	cloud := cloudtest.New(func() time.Time { return time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC) })
	userData := filepath.Join(t.TempDir(), "user-data")
	require.NoError(t, os.WriteFile(userData, []byte("#cloud-config\nholding: the join keys\n"), 0o600))
	var stdout, stderr bytes.Buffer

	for range 2 {
		code := run([]string{"create", "--order", encoded(t, order), "--user-data", userData}, strings.NewReader(""), &stdout, &stderr,
			func() (controlplane.API, error) { return cloud, nil })
		require.Equal(t, 0, code, stderr.String())
	}

	require.Len(t, cloud.ServerSpecs, 1, "the servers ordered, once though create ran twice")
	want := order.Spec
	want.UserData = "#cloud-config\nholding: the join keys\n"
	assert.Equal(t, want, cloud.ServerSpecs[0])
	assert.NotContains(t, stdout.String()+stderr.String(), "join keys", "the output holds the user data")
}

func TestRun_CreateFailsNamingWhyWhenItCannotReachHetzner(t *testing.T) {
	userData := filepath.Join(t.TempDir(), "user-data")
	require.NoError(t, os.WriteFile(userData, []byte("#cloud-config\n"), 0o600))
	var stdout, stderr bytes.Buffer

	code := run([]string{"create", "--order", "{}", "--user-data", userData}, strings.NewReader(""), &stdout, &stderr,
		func() (controlplane.API, error) { return nil, errors.New("HCLOUD_TOKEN names no token") })

	assert.Equal(t, exitFailed, code)
	assert.Contains(t, stderr.String(), "HCLOUD_TOKEN")
}

const box = `{"hostname":"shop-worker","mac":"9c:6b:00:55:d8:f5","vlan":4000,"address":"10.0.1.2/24","location":"nbg1","port":8443}`

func TestRun_RenderDedicatedPrintsTheImageServersUserDataAndWritesThePinOfTheKeyItServes(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	pinFile := filepath.Join(t.TempDir(), "pin")
	var stdout, stderr bytes.Buffer

	code := run([]string{"render-dedicated", "--release", release, "--profile", profile, "--box", box, "--extensions", crunExtensions(), "--pin-file", pinFile},
		bytes.NewReader(config), &stdout, &stderr, noCloud)

	require.Equal(t, 0, code, stderr.String())
	assert.Empty(t, stderr.String())
	pin, err := os.ReadFile(pinFile)
	require.NoError(t, err)
	assert.Regexp(t, `^sha256//[A-Za-z0-9+/]{43}=$`, string(pin))
	assert.Contains(t, stdout.String(), "#cloud-config")
	assert.Contains(t, stdout.String(), workerimage.ServeConfigPath)
}

// crunExtensions is the --extensions value of a worker whose runners isolate each job.
func crunExtensions() string {
	return strings.Join(controlplane.NewWorkerBuild(workerProfile).Extensions, " ")
}

func TestRun_RenderDedicatedBuildsTheImageWithEachExtensionItIsHanded(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	var stdout, stderr bytes.Buffer

	code := run([]string{"render-dedicated", "--release", release, "--profile", profile, "--box", box, "--extensions", crunExtensions(),
		"--pin-file", filepath.Join(t.TempDir(), "pin")}, bytes.NewReader(config), &stdout, &stderr, noCloud)

	require.Equal(t, 0, code, stderr.String())
	commands := testutil.UserDataCommands(t, stdout.String())
	require.Len(t, commands, 1, "the image server runs one command")
	assert.Subset(t, commands[0], []string{"--system-extension-image", crunExtensions()}, "the image server's build command %v", commands[0])
}

func TestRun_RenderDedicatedOfAWorkerWhoseRunnersIsolateJobsWithoutCrunExitsRefusedNamingTheWorker(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	var stdout, stderr bytes.Buffer

	code := run([]string{"render-dedicated", "--release", release, "--profile", profile, "--box", box, "--pin-file", filepath.Join(t.TempDir(), "pin")},
		bytes.NewReader(config), &stdout, &stderr, noCloud)

	assert.Equal(t, exitRefused, code, stderr.String())
	assert.Contains(t, stderr.String(), "shop-worker")
	assert.Empty(t, stdout.String())
}

func TestRun_CreateWithAPinFileLabelsTheImageServerWithThePin(t *testing.T) {
	cloud := cloudtest.New(func() time.Time { return time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC) })
	dir := t.TempDir()
	userData, pinFile := filepath.Join(dir, "user-data"), filepath.Join(dir, "pin")
	require.NoError(t, os.WriteFile(userData, []byte("#cloud-config\n"), 0o600))
	pin := "sha256//" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0xab}, 32))
	require.NoError(t, os.WriteFile(pinFile, []byte(pin), 0o600))
	var stdout, stderr bytes.Buffer

	code := run([]string{"create", "--order", encoded(t, order), "--user-data", userData, "--pin-file", pinFile}, strings.NewReader(""), &stdout, &stderr,
		func() (controlplane.API, error) { return cloud, nil })

	require.Equal(t, 0, code, stderr.String())
	require.Len(t, cloud.ServerSpecs, 1)
	got, ok := workerimage.PinOf(cloud.ServerSpecs[0].Labels)
	assert.True(t, ok, "the image server's labels hold a pin: %v", cloud.ServerSpecs[0].Labels)
	assert.Equal(t, pin, got)
	assert.Equal(t, string(controlplane.RoleWorkerBuilder), cloud.ServerSpecs[0].Labels[controlplane.KeyRole], "the order's own labels stay")
}

func TestRun_RenderDedicatedRefusesAWrongCallWithTheUsageExitCode(t *testing.T) {
	for name, args := range map[string][]string{
		"no box":      {"render-dedicated", "--release", release, "--profile", profile, "--pin-file", "/work/pin"},
		"no pin file": {"render-dedicated", "--release", release, "--profile", profile, "--box", box},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer

			code := run(args, strings.NewReader(""), &stdout, &stderr, noCloud)

			assert.Equal(t, exitUsage, code, stderr.String())
			assert.Empty(t, stdout.String())
		})
	}
}

func TestJob_HandsWorkerImageTheConfigurationAndTheTokenAndPrintsNeitherNorTheUserData(t *testing.T) {
	const config, token, userData = "control-plane-configuration-holding-every-ca-key", "hcloud-token-of-the-autoscaler", "user-data-holding-the-join-keys"
	tools := testutil.NewTools(t, map[string]string{
		"talosctl": "printf '%s' '" + config + "'",
		"kubectl":  "printf '%s' '" + base64.StdEncoding.EncodeToString([]byte(token)) + "'",
		"worker-image": `case "$1" in
render) cat >"$WORK/config"; printf '%s' '` + userData + `' ;;
create) printf '%s' "$HCLOUD_TOKEN" >"$WORK/token"; cp "$5" "$WORK/handed-user-data" ;;
esac`,
	})
	work := t.TempDir()
	job, err := workerimage.Job(workerimage.Build{ToolsImage: testutil.ToolsImage, Fingerprint: "0123456789abcdef0123456789abcdef", Profile: workerProfile, Order: order})
	require.NoError(t, err)
	pod := testutil.Field(t, testutil.Kind(testutil.Documents(t, job), "Job")[0], "spec", "template", "spec")

	var output string
	for _, c := range []map[string]any{testutil.Item(t, pod, "render-worker-configuration", "initContainers"), testutil.Item(t, pod, "create-worker-builder", "containers")} {
		out, err := tools.RunContainer(t, c, "HOST_IP=10.0.0.3", "WORK="+work)
		require.NoError(t, err, "the %s container: %s", c["name"], out)
		output += out
	}

	for what, value := range map[string]string{"configuration": config, "token": token, "user data": userData} {
		assert.NotContains(t, output, value, "the Job's log holds the %s", what)
	}
	for name, want := range map[string]string{"config": config, "token": token, "handed-user-data": userData} {
		data, err := os.ReadFile(filepath.Join(work, name))
		require.NoError(t, err, "what worker-image was handed as %s", name)
		assert.Equal(t, want, string(data), "what worker-image was handed as %s", name)
	}
	toolsRelease, err := noderollout.Release(testutil.ToolsImage)
	require.NoError(t, err)
	assert.Contains(t, tools.Calls(t), "worker-image render --release "+toolsRelease+" --profile "+profile, "the arguments the render is handed")
	assert.Contains(t, tools.Calls(t), "worker-image create --order "+encoded(t, order)+" --user-data "+work+"/user-data", "the order the create is handed")
}
