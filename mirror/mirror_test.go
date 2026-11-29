package mirror_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	kittools "github.com/mitstack-eu/talos-cluster-kit/tools"
)

func TestList_AddsTheExtraImagesOnceInOrder(t *testing.T) {
	kubelet := components.Image{Name: "ghcr.io/siderolabs/kubelet", Tag: "v1.37.1", Digest: "sha256:3777bdaaa352e1f425dff9d8868a970923c66d0629bad16f935c41018a83d9d8"}
	tools := components.Image{Name: "ghcr.io/mitstack-eu/talos-tools", Tag: "v0.1.0", Digest: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}

	set := components.Set{TalosImages: []components.Image{kubelet}}
	setImages, err := set.Images()
	require.NoError(t, err)

	images, err := mirror.List(set, tools, kubelet)

	require.NoError(t, err)
	var want []string
	for _, image := range append(setImages, tools) {
		want = append(want, image.Ref())
	}
	slices.Sort(want)
	assert.Equal(t, strings.Join(want, "\n")+"\n", string(mirror.Render(images)))
}

func TestList_RefusesAnImageFromARegistryNoNodeSendsToTheMirrorOrADockerHubNameWithoutItsNamespace(t *testing.T) {
	for name, want := range map[string]string{"registry.gitlab.com/acme/tool": "registry.gitlab.com", "docker.io/traefik": "docker.io/library/traefik"} {
		_, err := mirror.List(components.Set{}, components.Image{Name: name, Tag: "1", Digest: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"})
		assert.ErrorContains(t, err, want, name)
	}
}

func TestList_HoldsEveryImageTheHostingSetPullsByDigest(t *testing.T) {
	in := testutil.HostingInputs(t)
	set, err := components.Hosting(in)
	require.NoError(t, err)

	images, err := mirror.List(set)

	require.NoError(t, err)
	for _, ref := range append(slices.Clone(testutil.HostingImages), in.Init.ToolsImage) {
		assert.Contains(t, string(mirror.Render(images)), ref+"\n")
	}
}

func TestList_OfAClusterPartWayThroughItsTalosUpgradeHoldsBothEtcdReleasesAndEveryPinnedInstallerByDigest(t *testing.T) {
	images, err := mirror.List(components.Default())

	require.NoError(t, err)
	lines := strings.Split(string(mirror.Render(images)), "\n")
	for _, ref := range []string{
		"registry.k8s.io/etcd:v3.7.2@sha256:7c6c239825d00e3f6328a69caafd54be92063acf0c2ce78b8394699f52b75dc3",
		"registry.k8s.io/etcd:v3.7.4@sha256:47d217be8ec4ca943954b5f4bf8029ee9bc0ffb05fbe2a44d579a1f640e03ed4",
		kittools.Pin("TALOS_HCLOUD_INSTALLER"),
		kittools.Pin("TALOS_METAL_INSTALLER"),
	} {
		assert.Contains(t, lines, ref, "the mirror list")
	}
	assert.Equal(t, 2, len(slices.DeleteFunc(slices.Clone(lines), func(l string) bool { return !strings.HasPrefix(l, "factory.talos.dev/") })),
		"the mirror list holds an Image Factory image the kit pins no installer as: %q", lines)
}
