package controlplane_test

// Every install also builds a worker image and keeps it as a snapshot, so a Cloud worker joins with no rebuild.

import (
	"context"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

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
	fingerprint, err := h.plane.WorkerFingerprint()
	require.NoError(t, err)
	want := h.plane.Labels(controlplane.RoleWorkerImage)
	want[controlplane.KeyWorkerConfig] = fingerprint
	assert.Equal(t, want, images[0].Labels, "the worker image's labels name the configuration it was built with")
	assert.Equal(t, fingerprint, h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).Labels[controlplane.KeyWorkerConfig],
		"the worker builder's fingerprint label")
	assert.Equal(t, controlplane.SnapshotAvailable, images[0].Status, "the worker image's status")
	assert.Empty(t, h.byRole(controlplane.RoleWorkerBuilder), "a worker builder outlived its snapshot")
	assert.Equal(t, "fsn1", h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).Location, "the worker builder's location")
}

func TestPlane_UnderTheAutoscalerBuildsTheWorkerImageOnThePoolsSharedTypeWithTheSmallestDiskAndNoOtherServerOnADedicatedVCPUType(t *testing.T) {
	h := newHarness(t, func(h *harness) {
		h.plane.Autoscaler = &components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cpx42", "cx43", "ccx13"},
			Locations: []string{"fsn1"}, IdleMinutes: 15}
	})

	h.built()

	assert.Equal(t, "cx43", h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).ServerType,
		"Hetzner boots a snapshot only on a type whose disk holds it, so the image is taken from the smallest disk of the pool's shared types")
	for role, want := range map[controlplane.Role]string{controlplane.RoleNode: "cx33", controlplane.RoleBuilder: "cx33", controlplane.RoleGateway: "cx23"} {
		assert.Equal(t, want, h.cloud.SpecFor(t, role).ServerType, "the %s keeps the control plane's own types", role)
	}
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

func TestPlane_AnInstallsControlPlaneNamesTheReleaseOfTheToolsImageAndItsWorkersTheConfigurationTheirImageIsLabelledWith(t *testing.T) {
	controlplane.SwapToolsImage(t, recordedToolsImage)
	h := newHarness(t, sequential)

	require.NoError(t, h.converge())

	fingerprint := h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).Labels[controlplane.KeyWorkerConfig]
	require.Regexp(t, fingerprintForm, fingerprint, "the fingerprint the worker builder is labelled with")
	for role, want := range map[controlplane.Role]string{
		controlplane.RoleBuilder:       "sha256:" + strings.Repeat("0", 64),
		controlplane.RoleWorkerBuilder: "worker-config:" + fingerprint,
	} {
		config := decodeCloudConfig(t, h.cloud.SpecFor(t, role).UserData).file(t, controlplane.BuilderConfigPath).Content
		nodeConfigs := testutil.Kind(testutil.Documents(t, []byte(config)), "KubeNodeConfig")
		require.Len(t, nodeConfigs, 1, "the %s's KubeNodeConfig documents", role)
		assert.Equal(t, map[string]any{nodeconfig.MachineConfigAnnotation: want}, testutil.Field(t, nodeConfigs[0], "annotations"),
			"what the %s names its configuration by", role)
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

var fingerprintForm = regexp.MustCompile(`^[0-9a-f]{32}$`)

func TestWorkerBuild_TheFingerprintIsTheSameUnderKeysMintedAtAnyTime(t *testing.T) {
	early, err := nodeconfig.NewSecrets(testStart)
	require.NoError(t, err)
	late, err := nodeconfig.NewSecrets(testStart.Add(72 * time.Hour))
	require.NoError(t, err)
	build := controlplane.NewWorkerBuild(nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true, Autoscaled: true})

	first, err := build.Fingerprint(early)
	require.NoError(t, err)
	second, err := build.Fingerprint(late)
	require.NoError(t, err)

	assert.Equal(t, first, second, "an Update would rebuild the worker image if the throwaway keys changed its fingerprint")
	assert.Regexp(t, fingerprintForm, first, "the fingerprint is a Hetzner label value")
}

func TestWorkerBuild_TheFingerprintChangesWithEachProfileFieldAnExtensionAndTheImager(t *testing.T) {
	keys := testutil.Secrets(t)
	base := controlplane.NewWorkerBuild(nodeconfig.WorkerProfile{})
	baseFingerprint, err := base.Fingerprint(keys)
	require.NoError(t, err)
	changed := func(change func(*controlplane.WorkerBuild)) controlplane.WorkerBuild {
		b := base
		b.Extensions = slices.Clone(base.Extensions)
		change(&b)
		return b
	}
	for name, build := range map[string]controlplane.WorkerBuild{
		"runs CI jobs":          changed(func(b *controlplane.WorkerBuild) { b.Profile.RunsCIJobs = true }),
		"isolates each CI job":  changed(func(b *controlplane.WorkerBuild) { b.Profile.IsolatesJobs = true }),
		"is autoscaled":         changed(func(b *controlplane.WorkerBuild) { b.Profile.Autoscaled = true }),
		"keeps apps on workers": changed(func(b *controlplane.WorkerBuild) { b.Profile.AppsOnWorkers = true }),
		"forwards its logs":     changed(func(b *controlplane.WorkerBuild) { b.Profile.ForwardsLogs = true }),
		"a Cockpit-bound plane": controlplane.Plane{Telemetry: testutil.TelemetryExport()}.WorkerBuild(),
		"carries an extension": changed(func(b *controlplane.WorkerBuild) {
			b.Extensions = append(b.Extensions, "ghcr.io/siderolabs/gvisor:20260101.0@sha256:"+strings.Repeat("1", 64))
		}),
		"builds with another imager": changed(func(b *controlplane.WorkerBuild) {
			b.Imager = "ghcr.io/siderolabs/imager:v0.0.1@sha256:" + strings.Repeat("2", 64)
		}),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := build.Fingerprint(keys)

			require.NoError(t, err)
			assert.NotEqual(t, baseFingerprint, got, "the fingerprint of %+v against the empty profile's", build)
		})
	}
}

func TestNewWorkerBuild_CarriesTheCrunExtensionOnlyWhenJobsAreIsolatedAndThePinnedImager(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile nodeconfig.WorkerProfile
		want    []string
	}{
		{"jobs isolated", nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true}, []string{tools.Pin("TALOS_CRUN_EXTENSION")}},
		{"jobs sharing their node's users", nodeconfig.WorkerProfile{RunsCIJobs: true}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := controlplane.NewWorkerBuild(tc.profile)

			assert.Equal(t, tc.want, got.Extensions, "the extensions of the build")
			assert.Equal(t, image.PinnedImager, got.Imager, "the imager of the build")
			assert.Equal(t, tc.profile, got.Profile, "the profile of the build")
		})
	}
}

func TestWorkerBuild_RefusesTheUserDataOfAWorkerOfRunnersThatIsolateJobsWhenTheBuildLacksTheCrunExtension(t *testing.T) {
	config, err := nodeconfig.Render(testutil.NewCluster(t), nodeconfig.Node{})
	require.NoError(t, err)
	build := controlplane.NewWorkerBuild(nodeconfig.WorkerProfile{RunsCIJobs: true, IsolatesJobs: true})
	build.Extensions = nil

	data, err := build.UserData(config, "sha256:"+strings.Repeat("0", 64))

	assert.ErrorIs(t, err, controlplane.ErrWorkerWithoutCrun)
	assert.True(t, controlplane.RefusesWorkerBuild(err), "a build lacking crun is refused rather than retried: %v", err)
	assert.Empty(t, data)
}

func TestWorkerBuild_TheUserDataFromTheControlPlanesConfigurationIsTheWorkerBuildersAnInstallCreates(t *testing.T) {
	controlplane.SwapToolsImage(t, recordedToolsImage)
	h := newHarness(t, sequential, func(h *harness) {
		h.plane.Runners = runnerInputs(func(in *components.RunnerInputs) { in.IsolateJobs = true })
		h.plane.Autoscaler = &components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cx23"}, Locations: []string{"fsn1"}, IdleMinutes: 15}
	})
	require.NoError(t, h.converge())
	controlPlane := decodeCloudConfig(t, h.cloud.SpecFor(t, controlplane.RoleBuilder).UserData).file(t, controlplane.BuilderConfigPath).Content
	installed := decodeCloudConfig(t, h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).UserData)

	fingerprint, err := h.plane.WorkerFingerprint()
	require.NoError(t, err)

	data, err := h.plane.WorkerBuild().UserData([]byte(controlPlane), "worker-config:"+fingerprint)

	require.NoError(t, err)
	got := decodeCloudConfig(t, data)
	assert.Equal(t, installed.RunCmd, got.RunCmd, "the build command")
	assert.Equal(t, installed.file(t, controlplane.BuilderScriptPath).Content, got.file(t, controlplane.BuilderScriptPath).Content, "the build script")
	assert.Equal(t, testutil.Documents(t, []byte(installed.file(t, controlplane.BuilderConfigPath).Content)),
		testutil.Documents(t, []byte(got.file(t, controlplane.BuilderConfigPath).Content)), "the worker's configuration")
}

func TestState_TheWorkerSnapshotIsTheNewestAvailableAndOnlyImagesOfOneConfigurationAreDuplicates(t *testing.T) {
	snap := func(id int64, status, fingerprint string) controlplane.Snapshot {
		labels := map[string]string{controlplane.KeyRole: string(controlplane.RoleWorkerImage)}
		if fingerprint != "" {
			labels[controlplane.KeyWorkerConfig] = fingerprint
		}
		return controlplane.Snapshot{ID: id, Status: status, Labels: labels}
	}
	const creating = "creating"
	for _, tc := range []struct {
		name       string
		snapshots  []controlplane.Snapshot
		want       int64
		duplicates bool
	}{
		{"one image", []controlplane.Snapshot{snap(4, controlplane.SnapshotAvailable, "aa")}, 4, false},
		{"an image built before the label beside a rebuild still imaging", []controlplane.Snapshot{
			snap(4, controlplane.SnapshotAvailable, ""), snap(9, creating, "bb")}, 4, false},
		{"an earlier image beside an available rebuild", []controlplane.Snapshot{
			snap(9, controlplane.SnapshotAvailable, "bb"), snap(4, controlplane.SnapshotAvailable, "aa")}, 9, false},
		{"two images of one configuration", []controlplane.Snapshot{
			snap(4, controlplane.SnapshotAvailable, "aa"), snap(9, controlplane.SnapshotAvailable, "aa")}, 9, true},
		{"two images built before the label", []controlplane.Snapshot{
			snap(4, controlplane.SnapshotAvailable, ""), snap(9, controlplane.SnapshotAvailable, "")}, 9, true},
		{"one image still imaging", []controlplane.Snapshot{snap(4, creating, "aa")}, 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := controlplane.State{WorkerSnapshots: tc.snapshots}

			got, ok := st.WorkerSnapshot()

			require.True(t, ok, "a worker image chosen among %v", tc.snapshots)
			assert.Equal(t, tc.want, got.ID, "the worker image chosen")
			assert.Equal(t, tc.duplicates, slices.ContainsFunc(st.Duplicates(), func(d string) bool {
				return strings.Contains(d, "worker image snapshot")
			}), "whether %v are duplicates: %v", tc.snapshots, st.Duplicates())
		})
	}
}

// rebuild sends the worker builder of a configuration fingerprint as the cluster's own Job does, from the control
// plane's configuration the install built.
func (h *harness) rebuild(fingerprint string) {
	h.t.Helper()
	ctx := context.Background()
	controlPlane := decodeCloudConfig(h.t, h.cloud.SpecFor(h.t, controlplane.RoleBuilder).UserData).file(h.t, controlplane.BuilderConfigPath).Content
	data, err := h.plane.WorkerBuild().UserData([]byte(controlPlane), "sha256:"+strings.Repeat("0", 64))
	require.NoError(h.t, err)
	order, err := h.plane.WorkerBuilderOrder(ctx, h.read(), fingerprint)
	require.NoError(h.t, err)
	created, err := controlplane.CreateWorkerBuilder(ctx, h.cloud, order, data)
	require.NoError(h.t, err)
	require.True(h.t, created, "the worker builder of %s was created", fingerprint)
}

var rebuiltFingerprint = strings.Repeat("ab", 16)

func TestPlane_AWorkerBuilderTheClusterSendsIsSnapshottedBesideTheEarlierImageWhichGoesOnceTheNewOneIsChosen(t *testing.T) {
	h := newHarness(t)
	h.built()
	earlier := h.workerImages()[0]

	h.rebuild(rebuiltFingerprint)
	require.NoError(t, h.settle(nil))

	images := h.workerImages()
	require.Len(t, images, 1, "worker images once the rebuild settled")
	assert.NotEqual(t, earlier.ID, images[0].ID, "the earlier image outlived the rebuild")
	assert.Equal(t, rebuiltFingerprint, images[0].Labels[controlplane.KeyWorkerConfig], "the rebuilt image's fingerprint label")
	assert.Equal(t, controlplane.SnapshotAvailable, images[0].Status, "the rebuilt image's status")
	chosen, ok := h.read().WorkerSnapshot()
	require.True(t, ok, "a worker image is chosen")
	assert.Equal(t, images[0].ID, chosen.ID, "the worker image chosen")
	assert.Empty(t, h.byRole(controlplane.RoleWorkerBuilder), "a worker builder outlived its snapshot")
	builder := h.cloud.ServerSpecs[len(h.cloud.ServerSpecs)-1]
	assert.Equal(t, h.cloud.SpecFor(t, controlplane.RoleWorkerBuilder).ServerType, builder.ServerType, "the rebuild's server type")
	assert.Equal(t, rebuiltFingerprint, builder.Labels[controlplane.KeyWorkerConfig], "the rebuild's fingerprint label")
}

func TestPlane_AWorkerBuilderOrderIsCreatedOnceAndTheEarlierImageStaysChosenUntilItsSnapshotIsAvailable(t *testing.T) {
	h := newHarness(t)
	h.built()
	earlier := h.workerImages()[0]
	h.rebuild(rebuiltFingerprint)
	order, err := h.plane.WorkerBuilderOrder(context.Background(), h.read(), rebuiltFingerprint)
	require.NoError(t, err)

	again, err := controlplane.CreateWorkerBuilder(context.Background(), h.cloud, order, "#cloud-config\n")
	require.NoError(t, err)
	imaging := func() bool {
		return slices.ContainsFunc(h.workerImages(), func(s controlplane.Snapshot) bool { return s.ID != earlier.ID })
	}
	require.NoError(t, h.advance(settleBudget, imaging))

	assert.False(t, again, "a second create of the same order")
	assert.Len(t, h.byRole(controlplane.RoleWorkerBuilder), 1, "worker builders while the rebuild's snapshot images")
	chosen, ok := h.read().WorkerSnapshot()
	require.True(t, ok, "a worker image is chosen while the rebuild images")
	assert.Equal(t, earlier.ID, chosen.ID, "the worker image chosen while the rebuild images")
	assert.Len(t, h.workerImages(), 2, "the worker images while the rebuild images")
}

func TestCreateWorkerBuilder_TakesThePoolTypeWithTheSmallestDiskHetznerSellsWhenItCreatesInAnyPoolLocation(t *testing.T) {
	h := newHarness(t, func(h *harness) {
		h.plane.Autoscaler = &components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cpx32", "cx23", "cx33"},
			Locations: []string{"fsn1", "nbg1"}, IdleMinutes: 15}
	})
	h.built()
	order, err := h.plane.WorkerBuilderOrder(context.Background(), h.read(), rebuiltFingerprint)
	require.NoError(t, err)
	h.cloud.SoldOut = []string{"cx23"}
	h.cloud.SoldOutIn = map[string][]string{"fsn1": {"cx33"}}

	created, err := controlplane.CreateWorkerBuilder(context.Background(), h.cloud, order, "#cloud-config\n")

	require.NoError(t, err)
	require.True(t, created, "the worker builder was created")
	builder := h.cloud.ServerSpecs[len(h.cloud.ServerSpecs)-1]
	assert.Equal(t, []string{"cx33", "nbg1"}, []string{builder.ServerType, builder.Location},
		"the worker builder's type and location, though Hetzner sold cx23 when the order was made")
}

func TestCreateWorkerBuilder_OrdersNothingAndIsRetriedWhenHetznerSellsNoSharedPoolTypeInAnyPoolLocation(t *testing.T) {
	h := newHarness(t, func(h *harness) {
		h.plane.Autoscaler = &components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cpx32", "cx23", "ccx13"},
			Locations: []string{"fsn1", "nbg1"}, IdleMinutes: 15}
	})
	h.built()
	order, err := h.plane.WorkerBuilderOrder(context.Background(), h.read(), rebuiltFingerprint)
	require.NoError(t, err)
	h.cloud.SoldOut = []string{"cpx32", "cx23"}
	ordered := len(h.cloud.ServerSpecs)

	created, err := controlplane.CreateWorkerBuilder(context.Background(), h.cloud, order, "#cloud-config\n")

	var refused *controlplane.Refusal
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "server-unavailable", refused.Class, refused.Message)
	assert.False(t, created, "whether a worker builder was created")
	assert.Len(t, h.cloud.ServerSpecs, ordered, "the servers ordered")
	assert.False(t, controlplane.RefusesWorkerBuild(err), "a sold-out pool is a failure the Job retries: %v", err)
}

func TestPlane_KeepsTheEarlierWorkerImageWhileACloudWorkerBootsItAndDeletesItOnceNoneDoes(t *testing.T) {
	h := newHarness(t)
	h.built()
	earlier := h.workerImages()[0]
	worker := h.cloud.NextID()
	h.cloud.Servers[worker] = &controlplane.Server{ID: worker, Name: "pool-a", Location: "fsn1", Status: controlplane.ServerRunning,
		Labels: h.plane.Labels(controlplane.RoleCloudWorker), ImageID: earlier.ID, Created: h.now}
	h.rebuild(rebuiltFingerprint)
	require.NoError(t, h.settle(nil))
	require.Len(t, h.workerImages(), 2, "the worker images while a Cloud worker boots the earlier one")

	delete(h.cloud.Servers, worker)
	require.NoError(t, h.converge())

	images := h.workerImages()
	require.Len(t, images, 1, "the worker images once no Cloud worker boots the earlier one")
	assert.Equal(t, rebuiltFingerprint, images[0].Labels[controlplane.KeyWorkerConfig], "the worker image kept")
}

func TestPlane_KeepsTheEarlierWorkerImageNoServerBootsUntilTheClusterAppliedTheNewOne(t *testing.T) {
	h := newHarness(t)
	h.built()
	earlier := h.workerImages()[0]
	h.plane.WorkerImageApplied = false
	h.rebuild(rebuiltFingerprint)

	require.NoError(t, h.settle(nil))

	assert.True(t, slices.ContainsFunc(h.workerImages(), func(s controlplane.Snapshot) bool { return s.ID == earlier.ID }),
		"the earlier image while the cluster's autoscaler may still order it: %v", h.workerImages())
	h.plane.WorkerImageApplied = true
	require.NoError(t, h.converge())
	assert.Len(t, h.workerImages(), 1, "the worker images once the cluster applied the new one")
}

func TestPlane_ARebuildThatDoesNotFinishIsRefusedAndThePoolKeepsBootingTheEarlierImage(t *testing.T) {
	h := newHarness(t)
	h.built()
	earlier := h.workerImages()[0]
	h.buildTakes = 0
	h.rebuild(rebuiltFingerprint)

	err := h.settle(nil)

	assert.Equal(t, "worker-image-build-failed", refusalClass(t, err))
	assert.NotContains(t, err.Error(), "unsubscribe", "a cluster that keeps its earlier image needs no new subscription")
	assert.Contains(t, err.Error(), "earlier worker image", "the refusal says the pool keeps booting the earlier image")
	assert.Empty(t, h.byRole(controlplane.RoleWorkerBuilder), "the worker builder that did not finish")
	chosen, ok := h.read().WorkerSnapshot()
	require.True(t, ok, "a worker image is chosen once the rebuild failed")
	assert.Equal(t, earlier.ID, chosen.ID, "the worker image chosen once the rebuild failed")
	require.NoError(t, h.converge(), "the subscribe after the refusal")
}
