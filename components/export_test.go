package components

// TrustedProxySender is the one host a Traefik render's entry points believe a PROXY header from.
var TrustedProxySender = trustedProxySender

// ManifestImageSlots is how many manifests the image scan currently remembers.
func ManifestImageSlots() int {
	n := 0
	manifestImages.Range(func(_, _ any) bool { n++; return true })
	return n
}
