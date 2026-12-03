package robotcluster

// A release's Istio is judged against the oldest Istio the cluster runs, refused more than one minor release from it.

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// istioAt is Istio's three images at version.
func istioAt(version string) []components.Image {
	digest := "sha256:" + strings.Repeat("ab", 32)
	var images []components.Image
	for _, name := range []string{"docker.io/istio/install-cni", "docker.io/istio/pilot", "docker.io/istio/ztunnel"} {
		images = append(images, components.Image{Name: name, Tag: version + "-distroless", Digest: digest})
	}
	return images
}

// listing is the report's image list of images beside an image no Istio component runs.
func listing(images ...components.Image) []report.ImageRef {
	digest := "sha256:" + strings.Repeat("cd", 32)
	refs := []report.ImageRef{{Image: "quay.io/cilium/cilium:v1.19.2@" + digest, Digest: digest}}
	for _, image := range images {
		refs = append(refs, report.ImageRef{Image: image.Ref(), Digest: image.Digest})
	}
	return refs
}

func TestJudgeIstio_RefusesTheReleaseOnIstio1321ForAClusterOn1307NamingBothAndTheKitReleaseOn1315ToTakeFirst(t *testing.T) {
	wait, err := judgeIstio(listing(istioAt("1.30.7")...), istioAt("1.32.1"))

	assert.Empty(t, wait)
	var refused *controlplane.Refusal
	require.ErrorAs(t, err, &refused, "the judgement of a jump over Istio 1.31")
	assert.Equal(t, ClassIstioMinorJump, refused.Class)
	assert.Contains(t, refused.Message, "Istio 1.32.1", "the refusal names the Istio the release runs")
	assert.Contains(t, refused.Message, "Istio 1.30.7", "the refusal names the Istio the cluster runs")
	assert.Contains(t, refused.Message, "talos-cluster-kit v0.186.0, on Istio 1.31.5", "the refusal names the kit release to take first")
}

func TestJudgeIstio_AllowsAnUpgradeOfOneMinorRelease(t *testing.T) {
	for _, step := range []struct{ running, release string }{{"1.30.7", "1.31.5"}, {"1.31.5", "1.32.1"}, {"1.32.1", "1.32.1"}} {
		t.Run(step.running+"-to-"+step.release, func(t *testing.T) {
			wait, err := judgeIstio(listing(istioAt(step.running)...), istioAt(step.release))

			require.NoError(t, err)
			assert.Empty(t, wait)
		})
	}
}

func TestJudgeIstio_RefusesWhileZtunnelRunsAnIstioTwoMinorReleasesBehindTheRelease(t *testing.T) {
	running := slices.Concat(istioAt("1.31.5")[:2], istioAt("1.30.7")[2:])

	_, err := judgeIstio(listing(running...), istioAt("1.32.1"))

	var refused *controlplane.Refusal
	require.ErrorAs(t, err, &refused, "the judgement of istiod on 1.31.5 beside ztunnel on 1.30.7")
	assert.Equal(t, ClassIstioMinorJump, refused.Class)
	assert.Contains(t, refused.Message, "Istio 1.30.7", "the refusal names the oldest Istio the cluster runs")
	assert.Contains(t, refused.Message, "docker.io/istio/ztunnel", "the refusal names the image that runs it")
}

func TestJudgeIstio_WaitsNamingTheImageWhoseTagNamesNoIstioRelease(t *testing.T) {
	running := istioAt("1.31.5")
	running[2].Tag = "latest-distroless"

	wait, err := judgeIstio(listing(running...), istioAt("1.32.1"))

	require.NoError(t, err, "a tag naming no release is no refusal")
	assert.Contains(t, wait, "docker.io/istio/ztunnel:latest-distroless", "the wait names the image")
	assert.Contains(t, wait, "names no Istio release")
}

func TestJudgeIstio_WaitsNamingEachIstioImageWhileTheReportListsNone(t *testing.T) {
	wait, err := judgeIstio(listing(), istioAt("1.32.1"))

	require.NoError(t, err)
	assert.Contains(t, wait, "lists none of Istio's images")
	for _, image := range istioAt("1.32.1") {
		assert.Contains(t, wait, image.Name, "the wait names each image it looked for")
	}
}
