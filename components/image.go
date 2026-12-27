package components

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// Image is a container image named by registry, repository, tag and digest.
type Image struct {
	// Name is the registry host and repository, as quay.io/cilium/cilium.
	Name string
	Tag  string
	// Digest is the manifest digest, as sha256: followed by 64 hex characters.
	Digest string
}

// Ref returns the image as name:tag@digest, the form a node pulls and the mirror stores.
func (i Image) Ref() string {
	return i.Name + ":" + i.Tag + "@" + i.Digest
}

// Registry returns the registry host the image's name starts with.
func (i Image) Registry() string {
	host, _, _ := strings.Cut(i.Name, "/")
	return host
}

// imageRefRe matches registry/repository:tag@sha256:digest, with a registry host that holds a dot.
var imageRefRe = regexp.MustCompile(`^([a-z0-9-]+(?:\.[a-z0-9-]+)+/[a-z0-9._/-]+):([A-Za-z0-9._-]+)@(sha256:[0-9a-f]{64})$`)

// ParseImage reads a fully qualified reference that names its tag and its digest.
func ParseImage(ref string) (Image, error) {
	m := imageRefRe.FindStringSubmatch(ref)
	if m == nil {
		return Image{}, fmt.Errorf("image %q is not registry/repository:tag@sha256:digest", ref)
	}
	return Image{Name: m[1], Tag: m[2], Digest: m[3]}, nil
}

// MirroredRegistries are the public registries a node's configuration sends to the private mirror, the Image Factory
// among them, since a node's Talos pulls its upgrade's installer from there.
var MirroredRegistries = []string{"docker.io", "factory.talos.dev", "ghcr.io", "public.ecr.aws", "quay.io", "registry.k8s.io"}

// talosInstallers are the Image Factory installers tools.env pins for each node platform, which the mirror holds so a
// node upgrades its Talos with no registry beyond the gateways; Default panics on a pin that is no image reference.
func talosInstallers() []Image {
	refs, err := tools.Installers()
	if err != nil {
		panic(err)
	}
	images := make([]Image, 0, len(refs))
	for _, platform := range slices.Sorted(maps.Keys(refs)) {
		image, err := ParseImage(refs[platform])
		if err != nil {
			panic(fmt.Errorf("the %s installer tools.env pins: %w", platform, err))
		}
		images = append(images, image)
	}
	return images
}

// coreDNSImage is the CoreDNS image the pinned Talos release deploys, which the kit's own CoreDNS Deployment names by
// digest.
var coreDNSImage = Image{Name: "registry.k8s.io/coredns/coredns", Tag: "v1.14.7", Digest: "sha256:7efd3c635b03efd68c4e8398fc45f0d993d0e9ab016f72c1cefb0fd6d01aa286"}

// earlierPostgresImage is the Postgres image a database can still name itself, which no manifest of the set names.
var earlierPostgresImage = Image{Name: "ghcr.io/cloudnative-pg/postgresql", Tag: "16.15-system-trixie", Digest: "sha256:8ca5699981c25db72e549e9fa69561bac233df15b9b1e3a6282847b0629bb5ea"}

// pinnedTalosImages are the images the pinned Talos release pulls for the Kubernetes release tools.env pins, by digest,
// with the etcd of the Talos release before it, which a node keeps running until its zone's upgrade reaches it.
var pinnedTalosImages = []Image{
	{Name: "ghcr.io/siderolabs/kubelet", Tag: "v1.37.4", Digest: "sha256:fd044185da778d850533eb5b5c5ce0fde12c5265efea8b3f9857cc3c301cb87a"},
	coreDNSImage,
	{Name: "registry.k8s.io/etcd", Tag: "v3.7.4", Digest: "sha256:47d217be8ec4ca943954b5f4bf8029ee9bc0ffb05fbe2a44d579a1f640e03ed4"},
	{Name: "registry.k8s.io/etcd", Tag: "v3.7.5", Digest: "sha256:330f243d2836a7d6af3d0468c64d308b7db17cc932e0836fabb0f2e28518c58b"},
	{Name: "registry.k8s.io/kube-apiserver", Tag: "v1.37.4", Digest: "sha256:f5047cb8d8f62ba5839d6bdff81857c87674f456f32137c98d7e76265b3ed62f"},
	{Name: "registry.k8s.io/kube-controller-manager", Tag: "v1.37.4", Digest: "sha256:4346f683d7ae1593d4a256cf6adb18acb80bacc99a147a10c1bab03d591c7c58"},
	{Name: "registry.k8s.io/kube-scheduler", Tag: "v1.37.4", Digest: "sha256:30b53ba2fbd7bfc563614875be6d6f7c17816c4203f4fcee4ce6224e26d5566e"},
	{Name: "registry.k8s.io/pause", Tag: "3.10.2", Digest: "sha256:f548e0e8e3dc1896ca956272154dde3314e8cc4fde0a57577ee9fa1c63f5baf4"},
}
