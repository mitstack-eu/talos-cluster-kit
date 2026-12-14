package controlplane_test

// The kit lists each image from another project that any cluster it builds pulls, so CI scans every one of them.

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

const kitOwnImages = "ghcr.io/mitstack-eu/talos-cluster-kit-"

func TestInstalledImages_ListsEveryImageAGatewayMirrorsForEachSetAndOptionButTheKitsOwn(t *testing.T) {
	var want []string
	add := func(refs ...string) {
		for _, ref := range refs {
			if !strings.HasPrefix(ref, kitOwnImages) {
				want = append(want, ref)
			}
		}
	}
	for _, set := range []components.Set{components.Default(), components.HostingServed()} {
		images, err := set.WithRunnerServices().WithLeaseFinishedJobs().Images()
		require.NoError(t, err)
		for _, image := range images {
			add(image.Ref())
		}
	}
	installers, err := components.CrunInstallers()
	require.NoError(t, err)
	for _, image := range installers {
		add(image.Ref())
	}
	add(components.ImageCacheImage)
	add(components.HarborImages()...)
	add(components.AutoscalerImages()...)
	slices.Sort(want)
	want = slices.Compact(want)

	listed, err := controlplane.InstalledImages()

	require.NoError(t, err)
	assert.Equal(t, want, listed, "the images of the default and hosting sets with runners, isolated jobs, Harbor and the autoscaler, sorted and each once")
	for _, ref := range listed {
		assert.NotContains(t, ref, kitOwnImages, "the kit's own images pass the Go template's image gate instead")
		assert.Regexp(t, `^[^@\s]+:[^@\s]+@sha256:[0-9a-f]{64}$`, ref, "each image is named by its tag and pinned by its digest")
	}
}
