package tools_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

func TestPin_ReadsEachBinarysPinAndNothingForAnUnknownName(t *testing.T) {
	cases := []struct {
		name string
		want string
	}{
		{name: "TALOS_VERSION", want: `^v\d+\.\d+\.\d+$`},
		{name: "KUBERNETES_VERSION", want: `^v\d+\.\d+\.\d+$`},
		{name: "TALOSCTL_SHA256", want: `^[0-9a-f]{64}$`},
		{name: "KUBECTL_SHA256", want: `^[0-9a-f]{64}$`},
		{name: "JQ_VERSION", want: `^jq-\d+\.\d+\.\d+$`},
		{name: "JQ_SHA256", want: `^[0-9a-f]{64}$`},
		{name: "KUBE_BENCH_VERSION", want: `^v0\.16\.0$`},
		{name: "KUBE_BENCH_SHA256", want: `^[0-9a-f]{64}$`},
		{name: "KUBESCAPE_VERSION", want: `^v4\.0\.15$`},
		{name: "KUBESCAPE_SHA256", want: `^[0-9a-f]{64}$`},
		{name: "KUBESCAPE_CONTROLS_VERSION", want: `^v2\.0\.38$`},
		{name: "NSA_FRAMEWORK_SHA256", want: `^[0-9a-f]{64}$`},
		{name: "NSA_CONFIG_INPUTS_SHA256", want: `^[0-9a-f]{64}$`},
		{name: "HELM_VERSION", want: `^$`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tools.Pin(tc.name)

			assert.Regexp(t, tc.want, got, "Pin(%q)", tc.name)
		})
	}
}

func TestImage_NamesTheKitsToolsPackageByTagAndDigest(t *testing.T) {
	ref := tools.Image

	assert.Regexp(t, `^ghcr\.io/mitstack-eu/talos-cluster-kit-tools:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}$`, ref)
}

// plainSchematic is the Image Factory schematic of a Talos with no system extension.
const plainSchematic = "376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba"

func TestInstallerPins_NameEachPlatformsPlainSchematicInstallerAtTalosVersionByDigest(t *testing.T) {
	for _, tc := range []struct{ key, platform string }{
		{key: "TALOS_HCLOUD_INSTALLER", platform: "hcloud"},
		{key: "TALOS_METAL_INSTALLER", platform: "metal"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			line := tools.Pin(tc.key)

			name, digest, _ := strings.Cut(line, "@")
			repository, tag, _ := strings.Cut(name, ":")
			assert.Regexp(t, `^sha256:[0-9a-f]{64}$`, digest, "%s=%s carries no sha256 digest", tc.key, line)
			assert.Equal(t, tools.Pin("TALOS_VERSION"), tag, "%s=%s is not tagged TALOS_VERSION", tc.key, line)
			assert.Equal(t, "factory.talos.dev/"+tc.platform+"-installer/"+plainSchematic, repository,
				"%s=%s does not name the plain schematic %s", tc.key, line, plainSchematic)
		})
	}
}

func TestInstaller_ReturnsTheInstallerPinnedForThePlatformTalosReports(t *testing.T) {
	for platform, key := range map[string]string{"hcloud": "TALOS_HCLOUD_INSTALLER", "metal": "TALOS_METAL_INSTALLER"} {
		t.Run(platform, func(t *testing.T) {
			got, err := tools.Installer(platform)

			require.NoError(t, err)
			assert.Equal(t, tools.Pin(key), got, "Installer(%q)", platform)
		})
	}
}

func TestInstaller_RefusesAPlatformTheKitPinsNoInstallerForNamingThePlatformsItPins(t *testing.T) {
	_, err := tools.Installer("aws")

	require.Error(t, err)
	for _, want := range []string{`"aws"`, "hcloud", "metal"} {
		assert.ErrorContains(t, err, want)
	}
}

func TestInstallers_ListsTheInstallerOfEveryPlatformTheKitPinsOne(t *testing.T) {
	got, err := tools.Installers()

	require.NoError(t, err)
	assert.Equal(t, map[string]string{"hcloud": tools.Pin("TALOS_HCLOUD_INSTALLER"), "metal": tools.Pin("TALOS_METAL_INSTALLER")}, got)
}

// crunSchematic is the Image Factory schematic of a Talos carrying the siderolabs/crun system extension alone.
const crunSchematic = "d07e062102f6451f6e43caa6b4544e6b9286ca6f6eda27c0cfe270d9688103ff"

func TestCrunInstallerPins_NameEachPlatformsInstallerOfTheCrunSchematicAtTalosVersionByDigest(t *testing.T) {
	for pin, installer := range map[string]string{
		"TALOS_HCLOUD_CRUN_INSTALLER": "factory.talos.dev/hcloud-installer/",
		"TALOS_METAL_CRUN_INSTALLER":  "factory.talos.dev/metal-installer/",
	} {
		t.Run(pin, func(t *testing.T) {
			line := tools.Pin(pin)

			name, digest, _ := strings.Cut(line, "@")
			repository, tag, _ := strings.Cut(name, ":")
			assert.Regexp(t, `^sha256:[0-9a-f]{64}$`, digest, "%s=%s carries no sha256 digest", pin, line)
			assert.Equal(t, tools.Pin("TALOS_VERSION"), tag, "%s=%s is not tagged TALOS_VERSION", pin, line)
			assert.Equal(t, installer+crunSchematic, repository, "%s=%s does not name the crun schematic %s", pin, line, crunSchematic)
		})
	}
}

func TestCrunExtensionPin_NamesSiderolabsCrunByTagAndDigest(t *testing.T) {
	ref := tools.Pin("TALOS_CRUN_EXTENSION")

	assert.Regexp(t, `^ghcr\.io/siderolabs/crun:[0-9][0-9.]*@sha256:[0-9a-f]{64}$`, ref)
}

func TestCrunInstallers_ListsTheCrunInstallerOfEachPlatformTheKitPinsOneForAndNoPlainOne(t *testing.T) {
	got, err := tools.CrunInstallers()

	require.NoError(t, err)
	assert.Equal(t, map[string]string{"hcloud": tools.Pin("TALOS_HCLOUD_CRUN_INSTALLER"), "metal": tools.Pin("TALOS_METAL_CRUN_INSTALLER")}, got)
}
