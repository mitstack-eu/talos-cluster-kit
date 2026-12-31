package mirror

import (
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// Copies is the one public GitHub package that holds a copy of each image the kit pins on another registry, under the
// image's own digest.
const Copies = "ghcr.io/mitstack-eu/talos-cluster-kit-images"

// tagDigits is how many hex digits of the digest a copy's tag ends in, so one upstream tag pinned by two digests makes
// two copies.
const tagDigits = 12

// Source is where the kit takes image from: its copy, or image itself when GitHub already serves it.
func Source(image components.Image) string {
	if image.Registry() == "ghcr.io" {
		return image.Ref()
	}
	digits := strings.TrimPrefix(image.Digest, "sha256:")[:tagDigits]
	return Copies + ":" + strings.ReplaceAll(image.Name, "/", "-") + "-" + image.Tag + "-" + digits + "@" + image.Digest
}
