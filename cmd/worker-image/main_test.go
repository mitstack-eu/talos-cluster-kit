// worker-image renders a worker's builder from the control plane's configuration and orders it in the cluster's project.
package main

import (
	"bytes"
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
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const (
	release = "sha256:5f0c1b2a3d4e5f60718293a4b5c6d7e8f90123456789abcdef0123456789abcd"
	profile = `{"runsCIJobs":true,"isolatesJobs":true,"autoscaled":true,"appsOnWorkers":false}`
)

func noCloud() (controlplane.API, error) { return nil, errors.New("this run orders nothing") }

func TestRun_RenderPrintsTheWorkerBuildersUserDataFromTheControlPlanesConfigurationOnStdin(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	want, err := workerimage.Render(config, release, profile)
	require.NoError(t, err)
	var stdout, stderr bytes.Buffer

	code := run([]string{"render", "--release", release, "--profile", profile}, bytes.NewReader(config), &stdout, &stderr, noCloud)

	require.Equal(t, 0, code, stderr.String())
	assert.Equal(t, want, stdout.String())
	assert.Empty(t, stderr.String())
}

func TestRun_RenderExitsRefusedPrintingNothingForAControlPlaneLackingAKey(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	var kept []string
	for _, doc := range strings.Split(string(config), "\n---\n") {
		if !strings.Contains(doc, "kind: DiscoveryIdentityConfig") {
			kept = append(kept, doc)
		}
	}
	var stdout, stderr bytes.Buffer

	code := run([]string{"render", "--release", release, "--profile", profile}, strings.NewReader(strings.Join(kept, "\n---\n")), &stdout, &stderr, noCloud)

	assert.Equal(t, exitRefused, code)
	assert.Empty(t, stdout.String())
	assert.Contains(t, stderr.String(), "discovery identity")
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

func TestRun_CreateOrdersTheWorkerBuilderWithTheUserDataAndPrintsNoneOfIt(t *testing.T) {
	cloud := cloudtest.New(func() time.Time { return time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC) })
	userData := filepath.Join(t.TempDir(), "user-data")
	require.NoError(t, os.WriteFile(userData, []byte("#cloud-config\nholding: the join keys\n"), 0o600))
	order := controlplane.WorkerBuilderOrder{
		Spec: controlplane.ServerSpec{Name: "shop-sub-0123-worker-builder", ServerType: "cx23", Location: "fsn1", Image: "docker-ce",
			Labels: map[string]string{controlplane.KeyRole: string(controlplane.RoleWorkerBuilder)}, Stopped: true},
		Selector: "mitstack.dev/role=worker-builder",
	}
	encoded, err := json.Marshal(order)
	require.NoError(t, err)
	var stdout, stderr bytes.Buffer

	code := run([]string{"create", "--order", string(encoded), "--user-data", userData}, strings.NewReader(""), &stdout, &stderr,
		func() (controlplane.API, error) { return cloud, nil })

	require.Equal(t, 0, code, stderr.String())
	require.Len(t, cloud.ServerSpecs, 1, "the servers ordered")
	assert.Equal(t, "#cloud-config\nholding: the join keys\n", cloud.ServerSpecs[0].UserData)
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
