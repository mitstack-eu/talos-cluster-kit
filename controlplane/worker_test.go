package controlplane_test

// Every install also builds a worker image and keeps it as a snapshot, so a Cloud worker joins with no rebuild.

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/image"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

func (h *harness) workerImages() []controlplane.Snapshot {
	h.t.Helper()
	snaps, err := h.cloud.ListSnapshots(context.Background(), h.plane.RoleSelector(controlplane.RoleWorkerImage))
	require.NoError(h.t, err)
	return snaps
}

func TestPlane_LeavesOneWorkerImageLabelledForTheSubscriptionAndNoWorkerBuilder(t *testing.T) {
	h := newHarness(t)

	h.built()

	images := h.workerImages()
	require.Len(t, images, 1, "worker images")
	assert.Equal(t, h.plane.Labels(controlplane.RoleWorkerImage), images[0].Labels, "the worker image's labels")
	assert.Equal(t, controlplane.SnapshotAvailable, images[0].Status, "the worker image's status")
	assert.Empty(t, h.byRole(controlplane.RoleWorkerBuilder), "a worker builder outlived its snapshot")
	assert.Equal(t, "fsn1", h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).Location, "the worker builder's location")
}

func TestPlane_UnderTheAutoscalerBuildsTheWorkerImageOnThePoolTypeWithTheSmallestDisk(t *testing.T) {
	h := newHarness(t, func(h *harness) {
		h.plane.Autoscaler = &components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cpx32", "cx23", "cx33"},
			Locations: []string{"fsn1"}, IdleMinutes: 15}
	})

	require.NoError(t, h.converge())

	assert.Equal(t, "cx23", h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).ServerType,
		"Hetzner boots a snapshot only on a type whose disk holds it, so the image is taken from the pool's smallest disk")
	assert.Equal(t, controlplane.DefaultServerType, h.cloud.SpecFor(t, controlplane.RoleBuilder).ServerType,
		"the control plane's image keeps the control plane's type")
}

func TestPlane_TheWorkerImageHoldsNoneOfTheClustersCAKeysAndItsUserDataFitsHetznersLimit(t *testing.T) {
	h := newHarness(t)
	require.NoError(t, h.converge())
	keys := map[string]string{}
	for _, doc := range builderConfiguration(t, h) {
		kind, _ := doc["kind"].(string)
		privateKeys(doc, kind, keys)
	}
	for bundle, field := range map[string]string{
		"certs.os.key": "machine.ca.key", "certs.k8s.key": "KubeAPIServerCAConfig.issuingCA.key",
		"certs.etcd.key": "cluster.etcd.ca.key", "certs.k8sserviceaccount.key": "KubeServiceAccountConfig.issuer.privateKey",
	} {
		require.NotEmpty(t, keys[field], "the control plane holds %s at %s; it holds %v", bundle, field, slices.Sorted(maps.Keys(keys)))
	}

	data := h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).UserData

	t.Logf("the worker builder's user data is %d bytes", len(data))
	assert.LessOrEqual(t, len(data), cloudtest.UserDataLimit, "the worker builder's user data is %d bytes; Hetzner accepts %d", len(data), cloudtest.UserDataLimit)
	config := decodeCloudConfig(t, data).file(t, controlplane.BuilderConfigPath).Content
	assert.Equal(t, "worker", testutil.Field(t, testutil.Documents(t, []byte(config))[0], "machine", "type"), "the worker image's machine type")
	for name, key := range keys {
		assert.False(t, strings.Contains(config, key), "the worker image holds the control plane's %s", name)
	}
}

func isolationKinds(docs []map[string]any) []any {
	var kinds []any
	for _, doc := range docs {
		if doc["kind"] == "SysctlConfig" || doc["kind"] == "CRICustomizationConfig" {
			kinds = append(kinds, doc["kind"])
		}
	}
	return kinds
}

func TestPlane_AnInstallGivesTheWorkerImageEveryPoolMemberBootsTheJobIsolationDocumentsOnlyWhenItsRunnersIsolateJobs(t *testing.T) {
	isolating := func(h *harness) {
		h.plane.Runners = runnerInputs(func(in *components.RunnerInputs) { in.IsolateJobs = true })
	}
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		want []any
	}{
		{"runners that isolate each job", []func(*harness){isolating}, []any{"SysctlConfig", "CRICustomizationConfig"}},
		{"runners with the switch unset", []func(*harness){runners}, nil},
		{"no runners", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)

			require.NoError(t, h.converge())

			workerImage := decodeCloudConfig(t, h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).UserData).file(t, controlplane.BuilderConfigPath).Content
			assert.Equal(t, tc.want, isolationKinds(testutil.Documents(t, []byte(workerImage))), "the worker image's isolation documents")
			assert.Empty(t, isolationKinds(builderConfiguration(t, h)), "the control plane's isolation documents")
			require.NotEmpty(t, h.installed, "the clusters the plane installed")
			assert.Equal(t, tc.want != nil, h.installed[0].IsolatesJobs, "the cluster the install rendered")
		})
	}
}

// extensionImages are the system extension images a build command hands imager, each after the flag naming one.
func extensionImages(command []string) []string {
	var images []string
	for i, arg := range command {
		if arg == "--system-extension-image" && i+1 < len(command) {
			images = append(images, command[i+1])
		}
	}
	return images
}

func TestPlane_AnInstallBuildsTheCrunExtensionIntoTheWorkerImageOnlyWhenItsRunnersIsolateJobsAndNeverIntoTheControlPlanes(t *testing.T) {
	isolating := func(h *harness) {
		h.plane.Runners = runnerInputs(func(in *components.RunnerInputs) { in.IsolateJobs = true })
	}
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		want []string
	}{
		{"runners that isolate each job", []func(*harness){isolating}, []string{tools.Pin("TALOS_CRUN_EXTENSION")}},
		{"runners with the switch unset", []func(*harness){runners}, nil},
		{"no runners", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)

			require.NoError(t, h.converge())

			worker := decodeCloudConfig(t, h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).UserData)
			controlPlane := decodeCloudConfig(t, h.cloud.SpecFor(t, controlplane.RoleBuilder).UserData)
			require.Len(t, worker.RunCmd, 1, "the worker builder's commands")
			require.Len(t, controlPlane.RunCmd, 1, "the builder's commands")
			assert.Equal(t, tc.want, extensionImages(worker.RunCmd[0]), "the extensions the worker image carries")
			assert.Empty(t, extensionImages(controlPlane.RunCmd[0]), "the extensions the control plane's image carries")
			assert.Equal(t, []string{controlplane.BuilderScriptPath, image.PinnedImager}, worker.RunCmd[0][:2], "the worker builder's script and imager")
		})
	}
}

func TestPlane_EveryNodeAnInstallBuildsNamesTheReleaseOfTheToolsImage(t *testing.T) {
	controlplane.SwapToolsImage(t, recordedToolsImage)
	h := newHarness(t, sequential)

	require.NoError(t, h.converge())

	for _, role := range []controlplane.Role{controlplane.RoleBuilder, controlplane.RoleWorkerBuilder} {
		config := decodeCloudConfig(t, h.cloud.SpecFor(t, role).UserData).file(t, controlplane.BuilderConfigPath).Content
		nodeConfigs := testutil.Kind(testutil.Documents(t, []byte(config)), "KubeNodeConfig")
		require.Len(t, nodeConfigs, 1, "the %s's KubeNodeConfig documents", role)
		assert.Equal(t, map[string]any{nodeconfig.MachineConfigAnnotation: "sha256:" + strings.Repeat("0", 64)},
			testutil.Field(t, nodeConfigs[0], "annotations"), "the %s names the release its configuration was rendered from", role)
	}
}

func TestPlane_TheWorkerBuilderJoinsTheNetworkAtItsFixedAddressAndBuildsOnlyOnceTheGatewayRuns(t *testing.T) {
	h := newHarness(t)
	building := func() bool {
		builders := h.byRole(controlplane.RoleWorkerBuilder)
		return len(builders) == 1 && builders[0].Status == controlplane.ServerRunning
	}

	require.NoError(t, h.settle(building))

	require.True(t, building(), "the worker builder never started its build")
	assert.Equal(t, controlplane.WorkerBuilderAddress, h.byRole(controlplane.RoleWorkerBuilder)[0].PrivateIPs[h.network().ID], "the worker builder's address")
	var mirror *controlplane.Server
	for _, gw := range h.byRole(controlplane.RoleGateway) {
		if gw.Location == controlplane.GatewayLocation {
			mirror = &gw
		}
	}
	require.NotNil(t, mirror, "the gateway in %s", controlplane.GatewayLocation)
	assert.Equal(t, controlplane.ServerRunning, mirror.Status, "the gateway in %s while the worker builder builds", controlplane.GatewayLocation)
}

func TestPlane_TheWorkerBuilderGoesWithAClusterBuildThatFails(t *testing.T) {
	h := newHarness(t)
	h.buildingBuilder()
	require.Equal(t, "image-build-failed", refusalClass(t, h.settle(nil)))
	require.Len(t, h.byRole(controlplane.RoleWorkerBuilder), 1, "worker builders once the cluster's build failed")

	err := h.converge()

	assert.Equal(t, "cluster-secrets-lost", refusalClass(t, err))
	assert.Empty(t, h.byRole(controlplane.RoleWorkerBuilder), "a worker builder outlived the cluster's failed build")
}

func TestPlane_DeleteDeletesTheWorkerImage(t *testing.T) {
	h := newHarness(t)
	h.built()
	require.Len(t, h.workerImages(), 1, "worker images before the delete")

	require.NoError(t, h.plane.Delete(context.Background()))

	assert.Empty(t, h.workerImages(), "worker images after the delete")
}

// privateKeys records every non-empty key or privateKey field under node by its dotted path.
func privateKeys(node any, path string, out map[string]string) {
	switch v := node.(type) {
	case map[string]any:
		for name, child := range v {
			field := strings.TrimPrefix(path+"."+name, ".")
			if s, ok := child.(string); ok && (name == "key" || name == "privateKey") && s != "" {
				out[field] = s
			}
			privateKeys(child, field, out)
		}
	case []any:
		for _, child := range v {
			privateKeys(child, path, out)
		}
	}
}
