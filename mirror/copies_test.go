package mirror_test

// Each image of another registry has its copy in one GitHub package, under the digest the image is pinned by.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
)

func TestSource_IsTheCopyOfAnImageOfAnotherRegistryByItsOwnDigestAndAnImageOnGitHubItself(t *testing.T) {
	const copies = "ghcr.io/mitstack-eu/talos-cluster-kit-images"
	first, second := "sha256:0123456789ab"+strings.Repeat("c", 52), "sha256:ba9876543210"+strings.Repeat("c", 52)
	for ref, want := range map[string]string{
		"quay.io/cilium/cilium:v1.19.9@" + first:           copies + ":quay.io-cilium-cilium-v1.19.9-0123456789ab@" + first,
		"docker.io/library/golang:1.27.5-alpine@" + first:  copies + ":docker.io-library-golang-1.27.5-alpine-0123456789ab@" + first,
		"docker.io/library/golang:1.27.5-alpine@" + second: copies + ":docker.io-library-golang-1.27.5-alpine-ba9876543210@" + second,
		"ghcr.io/siderolabs/kubelet:v1.37.1@" + first:      "ghcr.io/siderolabs/kubelet:v1.37.1@" + first,
	} {
		image, err := components.ParseImage(ref)
		require.NoError(t, err)

		assert.Equal(t, want, mirror.Source(image), "where %s comes from", ref)
	}
}
