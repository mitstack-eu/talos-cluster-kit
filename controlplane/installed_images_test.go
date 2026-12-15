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

// kitOwn are the repositories of the images a cluster pulls that the kit builds itself, which its CI scans as it
// builds each one.
var kitOwn = []string{
	"ghcr.io/mitstack-eu/talos-cluster-kit-cluster-autoscaler",
	"ghcr.io/mitstack-eu/talos-cluster-kit-kyverno-background-controller",
	"ghcr.io/mitstack-eu/talos-cluster-kit-runner",
}

func repositoryOf(ref string) string {
	name, _, _ := strings.Cut(ref, "@")
	if colon := strings.LastIndex(name, ":"); colon > strings.LastIndex(name, "/") {
		return name[:colon]
	}
	return name
}

func TestInstalledImages_ListsEveryImageAGatewayMirrorsForEachSetAndOptionButTheKitsOwn(t *testing.T) {
	var want []string
	add := func(refs ...string) {
		for _, ref := range refs {
			if !slices.Contains(kitOwn, repositoryOf(ref)) {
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
		assert.NotContains(t, kitOwn, repositoryOf(ref), "the kit's CI scans its own images as it builds them")
		assert.Regexp(t, `^[^@\s]+:[^@\s]+@sha256:[0-9a-f]{64}$`, ref, "each image is named by its tag and pinned by its digest")
	}
}
