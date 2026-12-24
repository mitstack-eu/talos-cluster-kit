// Package nodeconfig renders the Talos machine configuration a cluster's disk image embeds.
package nodeconfig

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"

	machineryconfig "github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/config"
	"github.com/siderolabs/talos/pkg/machinery/config/container"
	"github.com/siderolabs/talos/pkg/machinery/config/encoder"
	"github.com/siderolabs/talos/pkg/machinery/config/generate"
	"github.com/siderolabs/talos/pkg/machinery/config/machine"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
)

// Profile is the imager profile, HCloud for a server named by Hetzner's metadata service and Metal for a dedicated one.
type Profile string

const (
	HCloud Profile = "hcloud"
	Metal  Profile = "metal"
)

const apiServerPort = 6443

// APIHost is the name a worker knows the API by, which its own static hosts give every address of APIAddresses, since a
// worker's local API proxy tries each address its one endpoint resolves to.
const APIHost = "kubernetes-api.mitstack.internal"

const SubscriptionLabel = "mitstack.dev/subscription"

// Cluster is what every node of one cluster shares.
type Cluster struct {
	Name           string
	SubscriptionID string
	Profile        Profile
	Components     components.Set
	Secrets        *Secrets
	// Network is the cluster's private network, which etcd and the kubelet bind to.
	Network netip.Prefix
	// APIAddresses are where the API answers on the private network, the first a control-plane node's endpoint and all of
	// them a worker's.
	APIAddresses []netip.Addr
	Gateways     []netip.Addr
	GatewayCA    []byte
	// ForwardsLogs has Talos send each service's lines and the kernel's to the telemetry Collector's host copy on the
	// node's loopback, which runs on a cluster that exports telemetry.
	ForwardsLogs bool
	// VerifiesKubelets has each control-plane node's API server verify a kubelet's serving certificate against the
	// cluster's authority, and annotate the node with VerifiesKubeletsAnnotation.
	VerifiesKubelets bool
	// ServiceAccountIssuer is the issuer every service-account token names, where AWS reads the cluster's key set.
	ServiceAccountIssuer *url.URL
	// AppsOnWorkers keeps Talos's NoSchedule taint on the control-plane nodes, so only a pod that tolerates it, such as
	// Cilium's, ztunnel's, the CNI agent's and the log collector's, runs there.
	AppsOnWorkers bool
	// RunsCIJobs puts the kubelet on image collection and soft eviction, which a node running CI jobs' images and
	// caches needs before its disk fills, and a worker's on the static CPU manager policy, so a job's cores are its alone.
	RunsCIJobs bool
	// IsolatesJobs gives each worker the user namespaces and the containerd option a CI job's pod needs to run in its
	// own user namespace.
	IsolatesJobs bool
	// Autoscaled has each Cloud worker join with the autoscaler's startup taint, which the joined-node labeller lifts once
	// it has given the node its zone and kind, so no pod lands on a worker before its labels say where it runs.
	Autoscaled bool
	// Release names the kit release the configuration is rendered from, which Talos sets as the node's
	// MachineConfigAnnotation; with none the node carries no such annotation.
	Release string
	// running holds what Rerender keeps of a running node's configuration in place of rendering it.
	running *runningDocuments
}

// runningDocuments are the manifests a running node applied at install.
type runningDocuments struct {
	manifests []config.Document
}

type Node struct {
	// Hostname names a Metal node, which has no metadata service, and stays empty on a Cloud node.
	Hostname string
	// VSwitch puts a Metal node on a Hetzner vSwitch; without one, Talos runs its default DHCP on every link.
	VSwitch *VSwitch
	// Labels are a Metal node's own Kubernetes labels, set beside the subscription's; one naming its zone adds the startup taint.
	Labels map[string]string
}

// VSwitch is a dedicated node's one address, on a VLAN of the card found by its permanent MAC, routed through the subnet's first address.
type VSwitch struct {
	MAC     net.HardwareAddr
	VLAN    uint16
	Address netip.Prefix
}

const VSwitchMTU = 1400

func (v VSwitch) gateway() netip.Addr { return v.Address.Masked().Addr().Next() }

// Render returns a control-plane node's multi-document machine configuration, validated against Talos's schema.
func Render(c Cluster, n Node) ([]byte, error) {
	return c.render(machine.TypeControlPlane, n)
}

// RenderWorker returns a worker node's multi-document machine configuration, validated against Talos's schema.
func RenderWorker(c Cluster, n Node) ([]byte, error) {
	return c.render(machine.TypeWorker, n)
}

// InlineManifests renders manifests as the inline manifest documents Render adds, so a configuration rendered without
// them takes them by appending.
func InlineManifests(manifests []components.Manifest) ([]byte, error) {
	docs := make([]config.Document, 0, len(manifests))
	for _, m := range manifests {
		docs = append(docs, inlineDocument(m))
	}
	cfg, err := container.New(docs...)
	if err != nil {
		return nil, fmt.Errorf("assemble the inline manifests: %w", err)
	}
	return cfg.EncodeBytes(encoder.WithComments(encoder.CommentsDisabled))
}

func (c Cluster) render(role machine.Type, n Node) ([]byte, error) {
	if err := c.validate(role, n); err != nil {
		return nil, err
	}
	base, err := c.generate(role)
	if err != nil {
		return nil, err
	}
	cfg, err := container.New(append(c.adapt(base.Documents(), role, n), c.documents(role, n)...)...)
	if err != nil {
		return nil, fmt.Errorf("assemble the configuration of cluster %s: %w", c.Name, err)
	}
	if _, err := cfg.Validate(imageMode{}); err != nil {
		return nil, fmt.Errorf("validate the configuration of cluster %s: %w", c.Name, err)
	}
	return cfg.EncodeBytes(encoder.WithComments(encoder.CommentsDisabled))
}

func (c Cluster) generate(role machine.Type) (machineryconfig.Provider, error) {
	sans := make([]string, 0, len(c.APIAddresses))
	for _, addr := range c.APIAddresses {
		sans = append(sans, addr.String())
	}
	input, err := generate.NewInput(c.Name, c.endpoint(role), c.Components.Versions.Kubernetes,
		generate.WithVersionContract(versionContract),
		generate.WithSecretsBundle(c.Secrets.bundle),
		generate.WithClusterDiscovery(false),
		generate.WithAllowSchedulingOnControlPlanes(!c.AppsOnWorkers),
		generate.WithAdditionalSubjectAltNames(sans),
	)
	if err != nil {
		return nil, fmt.Errorf("prepare the configuration of cluster %s: %w", c.Name, err)
	}
	cfg, err := input.Config(role)
	if err != nil {
		return nil, fmt.Errorf("generate the configuration of cluster %s: %w", c.Name, err)
	}
	return cfg, nil
}

// endpoint is the first API address for a control-plane node, whose local API proxy also tries its own API server, and
// APIHost for a worker.
func (c Cluster) endpoint(role machine.Type) string {
	host := APIHost
	if role.IsControlPlane() {
		host = c.APIAddresses[0].String()
	}
	return "https://" + net.JoinHostPort(host, strconv.Itoa(apiServerPort))
}

func (c Cluster) validate(role machine.Type, n Node) error {
	var errs []error
	if c.Secrets == nil {
		errs = append(errs, errors.New("the cluster has no secrets"))
	}
	if err := check.LabelValue(c.SubscriptionID); err != nil {
		errs = append(errs, fmt.Errorf("subscription id %w", err))
	}
	if !c.Network.IsValid() {
		errs = append(errs, errors.New("the cluster has no private network"))
	}
	if len(c.APIAddresses) == 0 || len(c.Gateways) == 0 {
		errs = append(errs, errors.New("the cluster needs at least one API address and one gateway"))
	}
	if err := check.PEMCertificate(c.GatewayCA); err != nil {
		errs = append(errs, fmt.Errorf("gateway CA: %w", err))
	}
	// Only a control-plane node signs service-account tokens, so a worker's configuration names no issuer.
	if err := checkIssuer(c.ServiceAccountIssuer); role.IsControlPlane() && err != nil {
		errs = append(errs, err)
	}
	if err := c.validateNode(n); err != nil {
		errs = append(errs, err)
	}
	if errs != nil {
		return fmt.Errorf("cluster %q: %w", c.Name, errors.Join(errs...))
	}
	return nil
}

// checkIssuer refuses an issuer the API server serves no discovery for: one not https, or with a query or fragment.
func checkIssuer(issuer *url.URL) error {
	switch {
	case issuer == nil:
		return errors.New("the cluster has no service-account issuer")
	case issuer.Scheme != "https" || issuer.Host == "" || issuer.RawQuery != "" || issuer.Fragment != "":
		return fmt.Errorf("service-account issuer %s is not an https URL with a host and no query or fragment", issuer)
	}
	return nil
}

func (c Cluster) validateNode(n Node) error {
	switch c.Profile {
	case HCloud:
		if n.Hostname != "" {
			return fmt.Errorf("a Cloud node takes its name from Hetzner's metadata service, so hostname %q is refused", n.Hostname)
		}
		if n.VSwitch != nil {
			return errors.New("a Cloud node has no vSwitch, since it joins the network through its own private interface")
		}
		if len(n.Labels) > 0 {
			return errors.New("a Cloud node boots the one configuration every Cloud node shares, so its own labels would land on every Cloud node")
		}
	case Metal:
		if err := check.DNS1123Label(n.Hostname); err != nil {
			return fmt.Errorf("a dedicated node needs its own hostname: %w", err)
		}
		if err := validateLabels(n.Labels); err != nil {
			return err
		}
		if n.VSwitch != nil {
			return c.validateVSwitch(*n.VSwitch)
		}
	default:
		return fmt.Errorf("profile %q is neither %q nor %q", c.Profile, HCloud, Metal)
	}
	return nil
}

// kubeletLabels are the labels in Kubernetes's own namespaces that NodeRestriction lets a node's kubelet set.
var kubeletLabels = []string{
	"kubernetes.io/hostname", "kubernetes.io/os", "kubernetes.io/arch", "beta.kubernetes.io/os", "beta.kubernetes.io/arch",
	"beta.kubernetes.io/instance-type", "topology.kubernetes.io/zone", "topology.kubernetes.io/region",
	"failure-domain.beta.kubernetes.io/zone", "failure-domain.beta.kubernetes.io/region",
}

// kubeletMaySet reports whether NodeRestriction lets a node's kubelet set label key, since a worker's Talos applies
// the node's labels with its kubelet's credentials.
func kubeletMaySet(key string) bool {
	namespace, _, found := strings.Cut(key, "/")
	in := func(domain string) bool { return namespace == domain || strings.HasSuffix(namespace, "."+domain) }
	if !found || !in("kubernetes.io") && !in("k8s.io") {
		return true
	}
	return slices.Contains(kubeletLabels, key) || in("kubelet.kubernetes.io") || in("node.kubernetes.io")
}

func validateLabels(labels map[string]string) error {
	for _, key := range slices.Sorted(maps.Keys(labels)) {
		if key == SubscriptionLabel {
			return fmt.Errorf("label %s is the subscription's, which no node replaces", key)
		}
		if !kubeletMaySet(key) {
			return fmt.Errorf("label %s sits in Kubernetes's own namespace, where NodeRestriction lets a worker set only its kubelet's labels", key)
		}
		if err := check.LabelValue(labels[key]); err != nil {
			return fmt.Errorf("label %s: %w", key, err)
		}
	}
	return nil
}

func (c Cluster) validateVSwitch(v VSwitch) error {
	addr := v.Address.Addr()
	switch {
	case len(v.MAC) != 6:
		return fmt.Errorf("the vSwitch card's MAC %s is not six bytes", v.MAC)
	case v.VLAN == 0 || v.VLAN > 4094:
		return fmt.Errorf("VLAN %d is no VLAN id", v.VLAN)
	case !addr.Is4() || !c.Network.Contains(addr) || !c.Network.Contains(v.Address.Masked().Addr()):
		return fmt.Errorf("vSwitch address %s lies outside the cluster network %s", v.Address, c.Network)
	case addr == v.gateway() || addr == v.Address.Masked().Addr():
		return fmt.Errorf("vSwitch address %s is the subnet's own or the vSwitch gateway's", v.Address)
	}
	return nil
}

// imageMode validates a configuration that boots from a disk image, which needs no install section.
type imageMode struct{}

func (imageMode) String() string        { return "cloud" }
func (imageMode) RequiresInstall() bool { return false }
func (imageMode) InContainer() bool     { return false }

// replacedKinds are generated documents the kit drops, as documents() replaces them or the cluster runs without them.
var replacedKinds = []string{"KubeFlannelCNIConfig", "DiscoveryServiceConfig", "ResolverConfig", "HostnameConfig", "VolumeConfig"}

func keepGenerated(doc config.Document) bool {
	return !slices.Contains(replacedKinds, doc.Kind())
}
