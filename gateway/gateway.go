// Package gateway renders the cloud-config of a cluster's gateways, one in each location, the only servers with a public address.
package gateway

import (
	"crypto/sha256"
	_ "embed"
	"encoding/base32"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// UserDataLimit is the most user data Hetzner Cloud accepts for a server, in bytes.
const UserDataLimit = 32 * 1024

const (
	httpsPort   = 443
	highestPort = 1<<16 - 1
)

var (
	registryImage = mustImage("docker.io/library/registry:2@sha256:a3d8aaa63ed8681a604f1dea0aa03f100d5895b6a58ace528858a7b332415373")
	caddyImage    = mustImage("docker.io/library/caddy:2.10.2-alpine@sha256:4c6e91c6ed0e2fa03efd5b44747b625fec79bc9cd06ac5235a779726618e530d")
	// skopeoImage copies the mirror, since Ubuntu 24.04's skopeo 1.13.3 cannot copy an OCI index with its digests kept.
	skopeoImage = mustImage("quay.io/skopeo/stable:v1.20.0@sha256:47853bb9fb24202af9110531ebd6e43c5f97701254ca290596640290d17942f4")
)

func mustImage(ref string) components.Image {
	image, err := components.ParseImage(ref)
	if err != nil {
		panic(err)
	}
	return image
}

// StartImages are the images a gateway pulls before its own mirror holds any, under the names their projects publish
// them by.
func StartImages() []components.Image {
	return []components.Image{registryImage, caddyImage, skopeoImage}
}

// Each stage of a gateway's build runs under its own bound, which tools.env and the units that run the stages carry,
// and a gateway that fails or overruns a stage powers itself off.
const (
	// extractBound bounds each copy of a file out of the tools image, and the image's read from the gateway's mirror.
	extractBound = 5 * time.Minute
	// copyBound bounds each image copy into the mirror, skopeo's own retries included.
	copyBound = 15 * time.Minute
	// prepareBound bounds the whole preparation, every copy included.
	prepareBound = time.Hour
	// serveBound bounds the TLS server's start, from the mirror's completion to its first answer on the private network.
	serveBound = 2 * time.Minute
	// bootBound is what the plane allows from a gateway's creation to the start of its preparation: its power-on, boot
	// and package install, which the gateway does not bound itself.
	bootBound = 15 * time.Minute
)

// Deadline is how long after its creation a gateway either serves or has powered itself off, the sum of its bounds.
const Deadline = bootBound + prepareBound + serveBound

// A gateway has no login, so a failed build writes why to consolePath, the VGA console Hetzner's web console shows and
// /dev/console may not reach, and to issuePath, which the login prompt shows again on every later boot.
const (
	consolePath = "/dev/tty1"
	issuePath   = "/etc/issue.d/mitstack-gateway.issue"
)

var (
	//go:embed cloud-config.yaml
	cloudConfigTemplate string
	//go:embed scripts/prepare.sh
	prepareScript string
)

var cloudConfig = tmpl.Must("the gateway's cloud-config", cloudConfigTemplate)

type Inputs struct {
	// Address is the gateway's private address, which the network's default route points at.
	Address netip.Addr
	// Standby, when valid, is the address the gateway joins the network at instead, holding Address on the same
	// interface until it serves and Hetzner gives it Address as an alias.
	Standby netip.Addr
	Network netip.Prefix
	// Ingress are the ingress load balancers' public addresses, the only hosts the nodes reach on port 80; empty for none.
	Ingress []netip.Addr
	TLS     TLS
	// List is what the gateway mirrors and serves, as NewList makes it from the cluster's component set.
	List List
	// Tools is the tools image the list mirrors, which the gateway copies talosctl, kubectl and every served manifest
	// out of.
	Tools components.Image
	// EgressPorts are the TCP ports the gateway forwards to every outside address beside 443, which it always forwards.
	EgressPorts []int
	// Gzipped says the caller sends the cloud-config gzipped and judges that against Hetzner's limit itself.
	Gzipped bool
}

// Render returns the gateway's cloud-config, refusing one past Hetzner's user data limit unless it travels gzipped.
func Render(in Inputs) ([]byte, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}
	out, err := tmpl.Execute(cloudConfig, in.templateData())
	if err != nil {
		return nil, err
	}
	if !in.Gzipped && len(out) > UserDataLimit {
		return nil, fmt.Errorf("the gateway's cloud-config is %d bytes, over Hetzner's %d", len(out), UserDataLimit)
	}
	return out, nil
}

func (in Inputs) validate() error {
	var errs []error
	if !in.Network.IsValid() || !in.Network.Contains(in.Address) {
		errs = append(errs, fmt.Errorf("address %s is not inside network %s", in.Address, in.Network))
	}
	switch {
	case !in.Standby.IsValid():
	case !in.Network.Contains(in.Standby):
		errs = append(errs, fmt.Errorf("standby address %s is not inside network %s", in.Standby, in.Network))
	case in.Standby == in.Address:
		errs = append(errs, fmt.Errorf("standby address %s is the gateway's own address", in.Standby))
	}
	for _, ingress := range in.Ingress {
		switch {
		case !ingress.IsValid():
			errs = append(errs, fmt.Errorf("ingress address %s names no host", ingress))
		case in.Network.Contains(ingress):
			errs = append(errs, fmt.Errorf("ingress address %s is inside network %s", ingress, in.Network))
		}
	}
	if err := in.TLS.validate(); err != nil {
		errs = append(errs, err)
	}
	if in.List.digest == "" {
		errs = append(errs, errors.New("the gateway has no list; build one with NewList"))
	}
	if !slices.Contains(in.List.images, in.Tools) {
		errs = append(errs, fmt.Errorf("the list does not mirror the tools image %q, which the gateway copies its tools and manifests out of", in.Tools.Ref()))
	}
	for _, port := range in.EgressPorts {
		if port < 1 || port > highestPort {
			errs = append(errs, fmt.Errorf("egress port %d is outside 1 to %d", port, highestPort))
		}
	}
	if errs != nil {
		return fmt.Errorf("gateway %s: %w", in.Address, errors.Join(errs...))
	}
	return nil
}

func (in Inputs) templateData() map[string]string {
	var standby string
	served, binds := in.Address.String(), in.Address.String()
	if in.Standby.IsValid() {
		standby = in.Standby.String()
		served, binds = "{ "+in.Address.String()+", "+standby+" }", binds+" "+standby
	}
	return map[string]string{
		"Address":         in.Address.String(),
		"Standby":         standby,
		"Served":          served,
		"Binds":           binds,
		"Network":         in.Network.String(),
		"Resolvers":       components.JoinAddresses(nodeconfig.HetznerResolvers),
		"EgressPorts":     in.egressPorts(),
		"ExtraPorts":      joinPorts(beyondHTTPS(in.EgressPorts)),
		"Ingress":         components.JoinAddresses(in.Ingress),
		"CloudAPIHost":    components.CloudAPIHost,
		"CloudAPIPort":    strconv.Itoa(components.CloudAPIPort),
		"CA":              string(in.TLS.CA),
		"Cert":            string(in.TLS.Cert),
		"Key":             string(in.TLS.Key),
		"Images":          string(mirror.Render(in.List.mirrored())),
		"Manifests":       in.manifestList(),
		"ToolsEnv":        tools.Env + in.imagesEnv() + boundsEnv(),
		"PrepareSeconds":  seconds(prepareBound),
		"ServeSeconds":    seconds(serveBound),
		"Console":         consolePath,
		"Issue":           issuePath,
		"PrepareScript":   tmpl.WithoutCommentLines(prepareScript),
		"BootstrapScript": tmpl.WithoutCommentLines(string(etcd.BootstrapScript())),
		"RegistryImage":   mirror.Source(registryImage),
		"CaddyImage":      mirror.Source(caddyImage),
	}
}

// imagesEnv is the lines of tools.env that name prepare.sh's skopeo and tools images, and where the mirror's come from.
func (in Inputs) imagesEnv() string {
	env := "SKOPEO_IMAGE=" + mirror.Source(skopeoImage) + "\nTOOLS_IMAGE=" + in.Tools.Ref() + "\nIMAGE_COPIES=" + mirror.Copies + "\n"
	if uncopied := in.List.uncopiedDigests(); len(uncopied) > 0 {
		env += "UNCOPIED_DIGESTS='" + strings.Join(uncopied, " ") + "'\n"
	}
	return env
}

// boundsEnv is the lines of tools.env that bound each copy prepare.sh runs, and name where it writes a failure.
func boundsEnv() string {
	return "EXTRACT_SECONDS=" + seconds(extractBound) + "\nCOPY_SECONDS=" + seconds(copyBound) +
		"\nGATEWAY_CONSOLE=" + consolePath + "\nGATEWAY_ISSUE=" + issuePath + "\n"
}

func seconds(d time.Duration) string { return strconv.Itoa(int(d / time.Second)) }

// egressPorts is the ports the gateway forwards to every outside address: 443 and each egress port beyond it.
func (in Inputs) egressPorts() string {
	return joinPorts(append([]int{httpsPort}, beyondHTTPS(in.EgressPorts)...))
}

// beyondHTTPS is each of ports but 443 once, in ascending order, so the same ports render and mark alike in any order.
func beyondHTTPS(ports []int) []int {
	extra := slices.Compact(slices.Sorted(slices.Values(ports)))
	return slices.DeleteFunc(extra, func(port int) bool { return port == httpsPort })
}

func joinPorts(ports []int) string {
	s := make([]string, 0, len(ports))
	for _, port := range ports {
		s = append(s, strconv.Itoa(port))
	}
	return strings.Join(s, ", ")
}

// List is the images a gateway mirrors and the manifests it serves, read out of a component set once, and the images it
// keeps beside them because the cluster still runs them.
type List struct {
	images []components.Image
	served []components.Manifest
	digest string
	kept   []components.Image
	// supplied are those of images the plane's caller chose, which the kit's CI may hold no copy of.
	supplied []components.Image
}

// Supplied is the list that names images as its caller's own choice, which a gateway may read from their own registry.
// Without it a gateway refuses to start on an image of another registry that the kit does not pin.
func (l List) Supplied(images []components.Image) List {
	l.supplied = slices.Clone(images)
	return l
}

// uncopiedDigests are the digests of the images of another registry that the release does not pin.
func (l List) uncopiedDigests() []string {
	var digests []string
	for _, image := range slices.Concat(l.supplied, l.kept) {
		if image.Registry() != "ghcr.io" && !slices.Contains(digests, image.Digest) {
			digests = append(digests, image.Digest)
		}
	}
	return digests
}

// Keeping is the list that also mirrors each of images it lacks, with its digest still the release's list alone, so a
// kept image never marks a gateway stale.
func (l List) Keeping(images []components.Image) List {
	var kept []components.Image
	for _, image := range images {
		if !slices.Contains(l.images, image) && !slices.Contains(kept, image) {
			kept = append(kept, image)
		}
	}
	slices.SortFunc(kept, func(a, b components.Image) int { return strings.Compare(a.Ref(), b.Ref()) })
	l.kept = kept
	return l
}

// Kept is each image the list mirrors beyond the release's, in reference order.
func (l List) Kept() []components.Image { return slices.Clone(l.kept) }

func (l List) mirrored() []components.Image {
	all := append(slices.Clone(l.images), l.kept...)
	slices.SortFunc(all, func(a, b components.Image) int { return strings.Compare(a.Ref(), b.Ref()) })
	return all
}

// NewList reads the images out of every manifest of set, which takes the better part of a second, so one list serves
// every gateway an install renders. Name each image of extra that the kit does not pin to Supplied too.
func NewList(set components.Set, extra ...components.Image) (List, error) {
	images, err := mirror.List(set, extra...)
	if err != nil {
		return List{}, err
	}
	sum := sha256.New()
	sum.Write(mirror.Render(images))
	for _, m := range set.Served {
		fmt.Fprintf(sum, "%s %s\n", m.TalosName(), m.SHA256())
	}
	return List{images: images, served: slices.Clone(set.Served), digest: encodeDigest(sum.Sum(nil))}, nil
}

func encodeDigest(sum []byte) string {
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum))
}

// Digest names the list's images and manifests by their digests.
func (l List) Digest() string { return l.digest }

// Mark labels a gateway built from the list that forwards egressPorts, so a change to the list or to any port it passes on
// marks the gateway stale.
func (l List) Mark(egressPorts []int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s %s %d", l.digest, joinPorts(beyondHTTPS(egressPorts)), components.CloudAPIPort))
	return encodeDigest(sum[:])
}

// ListDigest is the digest of the list NewList makes from set and extra.
func ListDigest(set components.Set, extra ...components.Image) (string, error) {
	l, err := NewList(set, extra...)
	if err != nil {
		return "", err
	}
	return l.Digest(), nil
}

// manifestList is one "<file> <sha256> <path in the tools image>" line per served manifest, the form prepare.sh reads.
func (in Inputs) manifestList() string {
	var lines []string
	for _, m := range in.List.served {
		lines = append(lines, fmt.Sprintf("%s.yaml %s %s", m.TalosName(), m.SHA256(), tools.ManifestPath(m.Path)))
	}
	return strings.Join(lines, "\n")
}

type TLS struct {
	CA   []byte
	Cert []byte
	Key  []byte
}

func (t TLS) validate() error {
	if err := check.PEMCertificate(t.CA); err != nil {
		return fmt.Errorf("gateway CA: %w", err)
	}
	if err := check.PEMCertificate(t.Cert); err != nil {
		return fmt.Errorf("gateway certificate: %w", err)
	}
	if !slices.Contains([]string{"EC PRIVATE KEY", "PRIVATE KEY"}, pemType(t.Key)) {
		return errors.New("gateway key is not a PEM private key")
	}
	return nil
}
