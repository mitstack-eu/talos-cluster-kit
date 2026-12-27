// Package components holds the pinned component set every Talos cluster starts with, and every image it pulls.
package components

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/siderolabs/talos/pkg/machinery/constants"

	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// BurstLabel is the node label each burst member of a Cloud pool carries, which every pod the set renders refuses but
// a DaemonSet's, one on the control plane, and the local path provisioner's helper, which runs on its volume's node.
const BurstLabel = "mitstack.dev/burst"

// BurstValue is the value of BurstLabel on a burst member.
const BurstValue = "true"

// EnrolmentJob names the Job that spends the cluster's one-time enrolment token, which only the build holds, and the
// Secret that holds the token for it.
const EnrolmentJob = "mitstack-enrolment"

// ControlPlaneLabel is the label Talos gives each control-plane node, with an empty value, and the key of the
// NoSchedule taint those nodes keep when apps run on workers alone.
const ControlPlaneLabel = constants.LabelNodeRoleControlPlane

type Versions struct {
	Talos      string
	Kubernetes string
}

// PinnedVersions are the releases this kit's image digests belong to, as tools.env pins them, Kubernetes without its
// leading "v" as Talos takes it.
var PinnedVersions = Versions{Talos: tools.Pin("TALOS_VERSION"), Kubernetes: strings.TrimPrefix(tools.Pin("KUBERNETES_VERSION"), "v")}

type Manifest struct {
	Name  string
	Path  string
	Bytes []byte
	// Hooks are the Argo CD hooks the cluster repository carries beside Bytes, kept apart since Talos would apply each
	// of them as a plain object.
	Hooks []byte
	// LiveFields are the fields of Bytes that a writer in the cluster keeps once Argo CD has created their object.
	LiveFields []LiveField
	// Votes is whether the component's instances elect the one that writes, so none may stop while another is away.
	Votes bool
	// Spread is each Deployment and StatefulSet of Bytes that runs one instance in each zone and that the gate between
	// zones may find waiting for one.
	Spread []ZoneSpread
}

// ZoneSpread is a Deployment, or else a StatefulSet, that runs one instance in each of Zones, which are sorted.
type ZoneSpread struct {
	Namespace, Deployment, StatefulSet string
	Zones                              []string
}

// LiveField is the field at JSONPointer of the object of Kind, in Group, named Name in Namespace.
type LiveField struct {
	Group, Kind, Namespace, Name, JSONPointer string
}

func (m Manifest) SHA256() string {
	sum := sha256.Sum256(m.Bytes)
	return hex.EncodeToString(sum[:])
}

type Set struct {
	Versions Versions
	// Served are the manifests each node fetches from the gateway, which serves them to every node and can deliver them
	// after the inline ones, so none carries a Secret value.
	Served      []Manifest
	Inline      []Manifest
	TalosImages []Image
	UserVolumes []string
	// secretReadersOnControlPlane is whether SecretReadersOnControlPlane placed the set's readers of every namespace's
	// Secrets, so their copies spread over the control plane's zones.
	secretReadersOnControlPlane bool
}

//go:embed admission/mitstack-pod-security-labels.yaml admission/policies argocd cilium cloudnative-pg finished-jobs istio kubelet-serving-cert-approver kyverno local-path-provisioner mesh metadata network-policies
var defaultFiles embed.FS

const LocalPathVolume = "local-path-provisioner"

const ciliumManifestName = "cilium"

// databasePeersAccessName is served apart from the inline mesh policies, since without it no peer policy is written
// and a database's own instances stay refused on 8000.
const databasePeersAccessName = "mitstack-database-peers-access"

const (
	podSecurityLabelsName = "mitstack-pod-security-labels"
	privilegedPodsName    = "mitstack-disallow-privileged-pods"
)

func Default() Set {
	return Set{
		Versions: PinnedVersions,
		Served: []Manifest{
			defaultManifest(ciliumManifestName, "cilium/cilium.yaml"),
			defaultManifest("cilium-policy-crd", "cilium/policy-crd.yaml"),
			defaultManifest("argocd", "argocd/argocd.yaml"),
			defaultManifest("kyverno", "kyverno/kyverno.yaml"),
			defaultManifest("cloudnative-pg", "cloudnative-pg/cloudnative-pg.yaml"),
			defaultManifest("local-path-provisioner", "local-path-provisioner/local-path-provisioner.yaml"),
			defaultManifest("istio-base", "istio/istio-base.yaml"),
			defaultManifest("istiod", "istio/istiod.yaml"),
			defaultManifest("istio-cni", "istio/istio-cni.yaml"),
			defaultManifest("ztunnel", "istio/ztunnel.yaml"),
			defaultManifest("mitstack-mesh-probe", "mesh/probe.yaml"),
			defaultManifest("mitstack-ambient-probes", "mesh/probes.yaml"),
			defaultManifest("mitstack-mesh-argocd", "mesh/argocd.yaml"),
			defaultManifest("mitstack-generate-database-peers", "admission/policies/mitstack-generate-database-peers.yaml"),
			defaultManifest(databasePeersAccessName, "mesh/database-peers-access.yaml"),
			defaultManifest(reportFinishedJobsName, "finished-jobs/report.yaml"),
			defaultManifest(kubeletServingCertApproverName, "kubelet-serving-cert-approver/approver.yaml"),
		},
		Inline: []Manifest{
			defaultManifest("mitstack-metadata-block", "metadata/metadata-block.yaml"),
			defaultManifest("mitstack-require-app-label", "admission/policies/mitstack-require-app-label.yaml"),
			defaultManifest("mitstack-generate-default-deny", "admission/policies/mitstack-generate-default-deny.yaml"),
			defaultManifest("cloudnative-pg-namespace", "cloudnative-pg/namespace.yaml"),
			defaultManifest("mitstack-database-slices", "network-policies/mitstack-database-slices.yaml"),
			defaultManifest("local-path-provisioner-namespace", "local-path-provisioner/namespace.yaml"),
			defaultManifest("mitstack-local-path-flows", "local-path-provisioner/flows.yaml"),
			defaultManifest("mitstack-strict-mtls", "mesh/strict-mtls.yaml"),
			defaultManifest("mitstack-mesh-cloudnative-pg", "mesh/cloudnative-pg.yaml"),
			defaultManifest("mitstack-require-mesh", "admission/policies/mitstack-require-mesh.yaml"),
			defaultManifest("mitstack-require-strict-mtls", "admission/policies/mitstack-require-strict-mtls.yaml"),
			defaultManifest("mitstack-disallow-host-path", "admission/policies/mitstack-disallow-host-path.yaml"),
			defaultManifest("mitstack-require-resource-limits", "admission/policies/mitstack-require-resource-limits.yaml"),
			defaultManifest("mitstack-restrict-image-registries", "admission/policies/mitstack-restrict-image-registries.yaml"),
			defaultManifest("mitstack-require-image-digest", "admission/policies/mitstack-require-image-digest.yaml"),
			defaultManifest(podSecurityLabelsName, "admission/mitstack-pod-security-labels.yaml"),
			defaultManifest(privilegedPodsName, "admission/policies/mitstack-disallow-privileged-pods.yaml"),
		},
		TalosImages: slices.Concat(pinnedTalosImages, talosInstallers()),
		UserVolumes: []string{LocalPathVolume},
	}
}

// defaultManifest panics on a file the embed directive leaves out, which any call of Default in a test reaches first.
func defaultManifest(name, file string) Manifest {
	data, err := defaultFiles.ReadFile(file)
	if err != nil {
		panic(err)
	}
	return Manifest{Name: name, Path: "components/" + file, Bytes: data}
}

// imageLineRe matches an image field, an operator's *_IMAGE_NAME default, a plugin's *_IMAGE default or an --*-image=
// flag, its reference in group 1.
var imageLineRe = regexp.MustCompile(`(?m)^[ \t]*(?:- )?(?:(?:image|[A-Z][A-Z_]*_IMAGE(?:_NAME)?):[ \t]*|--[a-z0-9-]+-image=)"?([^"\s]+)"?[ \t]*$`)

// manifestImages keeps the images of each manifest under its name with the hash of the bytes they were read from, so it
// holds one slot per manifest name however many contents a name has had, such as an install's enrolment token. Scanning a
// manifest takes the better part of a second under the race detector and a cluster set differs from the last in few of its
// manifests.
var manifestImages sync.Map

type scanned struct {
	hash   [sha256.Size]byte
	images []Image
}

// Images are the images the manifest names, in the order it names them.
func (m Manifest) Images() ([]Image, error) {
	hash := sha256.Sum256(m.Bytes)
	if cached, ok := manifestImages.Load(m.Name); ok && cached.(scanned).hash == hash {
		return cached.(scanned).images, nil
	}
	var images []Image
	for _, match := range imageLineRe.FindAllSubmatch(m.Bytes, -1) {
		image, err := ParseImage(string(match[1]))
		if err != nil {
			return nil, fmt.Errorf("manifest %s: %w", m.Name, err)
		}
		images = append(images, image)
	}
	manifestImages.Store(m.Name, scanned{hash: hash, images: images})
	return images, nil
}

func (s Set) Images() ([]Image, error) {
	images := append(slices.Clone(s.TalosImages), collectorImage, earlierPostgresImage)
	redis := Manifest{Name: argoCDRedis.name, Bytes: argoCDRedisServers}
	for _, m := range append(slices.Concat(s.Served, s.Inline), redis) {
		found, err := m.Images()
		if err != nil {
			return nil, err
		}
		images = append(images, found...)
	}
	slices.SortFunc(images, func(a, b Image) int { return strings.Compare(a.Ref(), b.Ref()) })
	return slices.Compact(images), nil
}
