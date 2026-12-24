package nodeconfig

import (
	"fmt"
	"maps"
	"net/netip"
	"net/url"
	"path/filepath"
	"strconv"

	"github.com/siderolabs/talos/pkg/machinery/cel"
	"github.com/siderolabs/talos/pkg/machinery/cel/celenv"
	"github.com/siderolabs/talos/pkg/machinery/config/config"
	"github.com/siderolabs/talos/pkg/machinery/config/machine"
	"github.com/siderolabs/talos/pkg/machinery/config/types/block"
	"github.com/siderolabs/talos/pkg/machinery/config/types/cri"
	"github.com/siderolabs/talos/pkg/machinery/config/types/k8s"
	"github.com/siderolabs/talos/pkg/machinery/config/types/meta"
	"github.com/siderolabs/talos/pkg/machinery/config/types/network"
	"github.com/siderolabs/talos/pkg/machinery/config/types/runtime"
	"github.com/siderolabs/talos/pkg/machinery/config/types/security"
	"github.com/siderolabs/talos/pkg/machinery/config/types/v1alpha1"
	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/siderolabs/talos/pkg/machinery/nethelpers"
	blockres "github.com/siderolabs/talos/pkg/machinery/resources/block"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// HetznerResolvers are Hetzner's recursive resolvers, which every node asks in place of Talos's public defaults.
var HetznerResolvers = []netip.Addr{netip.MustParseAddr("185.12.64.1"), netip.MustParseAddr("185.12.64.2")}

// HetznerTimeServers are Hetzner's NTP servers, which every node syncs from in place of time.cloudflare.com.
var HetznerTimeServers = []string{"ntp1.hetzner.de", "ntp2.hetzner.com", "ntp3.hetzner.net"}

// TalosAPIRoles are the roles a pod of TalosAPINamespace or SecurityScanNamespace may hold, os:admin as etcd member
// removal takes no narrower one.
var TalosAPIRoles = []string{"os:admin", "os:etcd:backup", "os:reader"}

// TalosAPINamespace is the namespace of the node Jobs that hold a Talos API identity.
const TalosAPINamespace = "mitstack-node"

// SecurityScanNamespace is the namespace of the security scan, whose process reader holds a Talos API identity.
const SecurityScanNamespace = "kube-system"

// adapt changes the generated documents the kit keeps, turning kube-proxy off since Cilium replaces it.
func (c Cluster) adapt(generated []config.Document, role machine.Type, n Node) []config.Document {
	var docs []config.Document
	for _, doc := range generated {
		if !keepGenerated(doc) {
			continue
		}
		switch d := doc.(type) {
		case *v1alpha1.Config:
			c.adaptV1Alpha1(d)
		case *k8s.KubeProxyConfigV1Alpha1:
			d.ProxyEnabled = new(false)
		case *k8s.KubeNodeConfigV1Alpha1:
			if d.LabelsConfig == nil {
				d.LabelsConfig = map[string]string{}
			}
			maps.Copy(d.LabelsConfig, n.Labels)
			d.LabelsConfig[SubscriptionLabel] = c.SubscriptionID
			d.NodeIPConfig.NodeIPValidSubnets = []string{c.Network.String()}
			if c.Release != "" {
				d.AnnotationsConfig = map[string]string{MachineConfigAnnotation: c.Release}
			}
			if c.VerifiesKubelets && role == machine.TypeControlPlane {
				if d.AnnotationsConfig == nil {
					d.AnnotationsConfig = map[string]string{}
				}
				d.AnnotationsConfig[VerifiesKubeletsAnnotation] = "true"
			}
		case *k8s.KubeAPIServerConfigV1Alpha1:
			if d.PodArgs == nil {
				d.PodArgs = meta.Args{}
			}
			// Left on, the API server extends each service-account token it injects into a pod to a year, past its stated life.
			d.PodArgs["service-account-extend-token-expiration"] = meta.NewArgValue("false", nil)
			if c.VerifiesKubelets {
				// The file Talos also names as the API server's client-ca-file holds the cluster's authority.
				d.PodArgs["kubelet-certificate-authority"] = meta.NewArgValue(filepath.Join(constants.KubernetesAPIServerSecretsDir, "ca.crt"), nil)
			}
		case *k8s.KubeServiceAccountConfigV1Alpha1:
			d.ServiceIssuer.IssuerURL = meta.URL{URL: c.ServiceAccountIssuer}
		case *k8s.KubeletConfigV1Alpha1:
			d.KubeletConfig = meta.Unstructured{Object: c.kubeletSettings(role, n)}
		case *k8s.KubeSchedulerConfigV1Alpha1:
			if c.RunsCIJobs {
				d.PodConfig = meta.Unstructured{Object: fillingScheduler()}
			}
		}
		docs = append(docs, doc)
	}
	return docs
}

// The kubelet's image collection and soft eviction thresholds, in percent of a disk, and how long a soft threshold holds
// before the kubelet evicts.
const (
	imageCollectionStartPercent = 80
	imageCollectionStopPercent  = 70
	evictionFreePercent         = "15%"
	evictionGracePeriod         = "1m"
)

// staticCPUManagerPolicy gives a Guaranteed pod's whole-core container those cores alone, and the settings leave
// systemReserved unset so that Talos fills in the CPU reservation the kubelet needs before it takes this policy.
const staticCPUManagerPolicy = "static"

// JobIsolationHold is the taint a dedicated worker of a cluster that isolates jobs joins with, which keeps CI jobs off it
// until its zone's node rollout has upgraded its Talos and started an isolated job pod on it, and then lifts.
const JobIsolationHold = "mitstack.dev/job-isolation-unproven"

// kubeletSettings have each kubelet ask the cluster to sign its serving certificate, so a client holding the cluster's
// authority verifies it, beside the settings of a cluster that runs CI jobs, the startup taint and the job isolation
// hold, which the kubelet registers once, as the node joins, so a lifted taint stays lifted.
func (c Cluster) kubeletSettings(role machine.Type, n Node) map[string]any {
	settings := map[string]any{"serverTLSBootstrap": true}
	if c.RunsCIJobs {
		maps.Copy(settings, ciJobSettings(role))
	}
	var taints []any
	if c.joinsWithStartupTaint(role, n) {
		taints = append(taints, map[string]any{"key": components.AutoscalerStartupTaint, "effect": "NoSchedule"})
	}
	if c.joinsHeldBack(role, n) {
		taints = append(taints, map[string]any{"key": JobIsolationHold, "effect": "NoSchedule"})
	}
	if taints != nil {
		settings["registerWithTaints"] = taints
	}
	return settings
}

// joinsHeldBack is whether a node joins held back from CI jobs: a dedicated worker of a cluster that isolates jobs,
// whose runtime boots from an image only its own server proves, unlike a Cloud worker's, which its build proves.
func (c Cluster) joinsHeldBack(role machine.Type, n Node) bool {
	return c.IsolatesJobs && role == machine.TypeWorker && n.Hostname != ""
}

// joinsWithStartupTaint is whether a node could take a pod that spreads by zone before the labeller has given every
// node its zone: a Cloud control-plane node, which runs the labeller, a Cloud worker the autoscaler orders, and a node
// that carries its own zone.
func (c Cluster) joinsWithStartupTaint(role machine.Type, n Node) bool {
	if _, zoned := n.Labels[components.ZoneLabel]; zoned {
		return true
	}
	// A Metal node carries its own hostname, and one with no zone is in no zone spread.
	cloud := n.Hostname == ""
	return cloud && (role == machine.TypeControlPlane || c.Autoscaled && role == machine.TypeWorker)
}

// ciJobSettings are the KubeletConfiguration keys a node of a cluster that runs CI jobs sets: a soft eviction so a pod
// stops gracefully before the kubelet's hard thresholds are reached, and on a worker, where the jobs run, the static
// CPU manager policy.
func ciJobSettings(role machine.Type) map[string]any {
	settings := map[string]any{
		"imageGCHighThresholdPercent": imageCollectionStartPercent,
		"imageGCLowThresholdPercent":  imageCollectionStopPercent,
		"evictionSoft":                map[string]any{"imagefs.available": evictionFreePercent, "nodefs.available": evictionFreePercent},
		"evictionSoftGracePeriod":     map[string]any{"imagefs.available": evictionGracePeriod, "nodefs.available": evictionGracePeriod},
	}
	if role == machine.TypeWorker {
		settings["cpuManagerPolicy"] = staticCPUManagerPolicy
	}
	return settings
}

// The weights rank a job's three wishes: the kind of server it prefers outweighs the jobs already on a server, which
// outweigh every score of the scheduler's own, so one job on a server beats an empty server whatever else they offer.
const (
	serverKindWeight = 1000
	jobsOnItWeight   = 100
)

// fillingScheduler is the scheduler's configuration on a cluster that runs CI jobs, which takes the server with the
// least left over among those with room that are equal in kind and jobs.
func fillingScheduler() map[string]any {
	return map[string]any{"profiles": []any{map[string]any{
		"schedulerName": "default-scheduler",
		"pluginConfig": []any{map[string]any{"name": "NodeResourcesFit", "args": map[string]any{"scoringStrategy": map[string]any{
			"type":      "MostAllocated",
			"resources": []any{map[string]any{"name": "cpu", "weight": 1}, map[string]any{"name": "memory", "weight": 1}},
		}}}},
		"plugins": map[string]any{"score": map[string]any{"enabled": []any{
			map[string]any{"name": "NodeAffinity", "weight": serverKindWeight},
			map[string]any{"name": "InterPodAffinity", "weight": jobsOnItWeight},
		}}},
	}}}
}

func (c Cluster) adaptV1Alpha1(d *v1alpha1.Config) {
	if d.ClusterConfig.EtcdConfig != nil {
		d.ClusterConfig.EtcdConfig.EtcdAdvertisedSubnets = []string{c.Network.String()}
	}
	if !c.ForwardsLogs {
		return
	}
	// Talos sends the kernel's lines through this destination too, as the service kernel, so a kernel log sink beside it
	// would send each of them twice.
	d.MachineConfig.MachineLogging = &v1alpha1.LoggingConfig{
		LoggingDestinations: []v1alpha1.LoggingDestination{{
			LoggingEndpoint: &v1alpha1.Endpoint{URL: loopbackLogURL(components.ServiceLogPort)},
			LoggingFormat:   "json_lines",
		}},
	}
}

func loopbackLogURL(port int) *url.URL {
	return &url.URL{Scheme: "tcp", Host: "127.0.0.1:" + strconv.Itoa(port)}
}

func (c Cluster) documents(role machine.Type, n Node) []config.Document {
	docs := []config.Document{resolverDocument(), timeSyncDocument(), hostnameDocument(n), c.trustedRootsDocument()}
	docs = append(docs, c.routeDocuments()...)
	docs = append(docs, vswitchDocuments(n)...)
	if role.IsControlPlane() {
		docs = append(docs, talosAPIAccessDocument())
	}
	docs = append(docs, c.mirrorDocuments()...)
	docs = append(docs, systemVolumeDocuments()...)
	docs = append(docs, c.userVolumeDocuments()...)
	// Only a control-plane node applies manifests, so a worker holds none of the keys the hosting set's carry.
	if !role.IsControlPlane() {
		return append(docs, c.jobIsolationDocuments()...)
	}
	return append(docs, c.manifestDocuments()...)
}

// jobIsolation names the containerd customization that lets crun, which the worker image's extension adds, give a
// container a cgroup it may write, which a Docker daemon needs to start a container from inside a pod with its own user
// namespace; runc leaves that cgroup to the overflow uid.
const jobIsolation = "mitstack-job-isolation"

// userNamespaces is how many user namespaces the kernel allows, which Talos's hardening sets to none; the value is the
// one Talos's user-namespace guide sets.
const userNamespaces = "11255"

const writableCgroups = "[plugins.\"io.containerd.cri.v1.runtime\".containerd.runtimes.crun]\n  cgroup_writable = true\n"

func (c Cluster) jobIsolationDocuments() []config.Document {
	if !c.IsolatesJobs {
		return nil
	}
	sysctls := runtime.NewSysctlConfigV1Alpha1()
	sysctls.Params = map[string]string{"user.max_user_namespaces": userNamespaces}
	crun := cri.NewCRICustomizationConfigV1Alpha1(jobIsolation)
	crun.CustomizationContent = writableCgroups
	return []config.Document{sysctls, crun}
}

// systemVolumeDocuments encrypt STATE and EPHEMERAL with LUKS2 when a node first formats them, each under a key derived
// from the node's UUID, and lock EPHEMERAL's key to the random salt its own STATE holds.
func systemVolumeDocuments() []config.Document {
	state := block.NewVolumeConfigV1Alpha1()
	state.MetaName = constants.StatePartitionLabel
	state.EncryptionSpec = nodeIDEncryption(block.EncryptionKey{KeyNodeID: &block.EncryptionKeyNodeID{}})
	ephemeral := block.NewVolumeConfigV1Alpha1()
	ephemeral.MetaName = constants.EphemeralPartitionLabel
	ephemeral.MountSpec.MountSecure = new(true)
	ephemeral.EncryptionSpec = nodeIDEncryption(block.EncryptionKey{KeyNodeID: &block.EncryptionKeyNodeID{}, KeyLockToSTATE: new(true)})
	return []config.Document{state, ephemeral}
}

func nodeIDEncryption(key block.EncryptionKey) block.EncryptionSpec {
	return block.EncryptionSpec{EncryptionProvider: blockres.EncryptionProviderLUKS2, EncryptionKeys: []block.EncryptionKey{key}}
}

// userVolumeDocuments put each user volume in a directory on EPHEMERAL, which spans a Cloud server's one disk whole.
func (c Cluster) userVolumeDocuments() []config.Document {
	var docs []config.Document
	for _, name := range c.Components.UserVolumes {
		doc := block.NewUserVolumeConfigV1Alpha1()
		doc.MetaName = name
		doc.VolumeType = new(blockres.VolumeTypeDirectory)
		docs = append(docs, doc)
	}
	return docs
}

func resolverDocument() config.Document {
	doc := network.NewResolverConfigV1Alpha1()
	for _, addr := range HetznerResolvers {
		doc.ResolverNameservers = append(doc.ResolverNameservers, network.NameserverConfig{Address: meta.Addr{Addr: addr}})
	}
	doc.ResolverHostDNS = network.HostDNSConfig{HostDNSEnabled: new(true), HostDNSForwardKubeDNSToHost: new(true)}
	return doc
}

// cloudLink is a Cloud node's one interface, on the cluster's private network, since the node has no public one.
const cloudLink = "eth0"

const gatewayRoots = "mitstack-gateway"

// routeDocuments give a Cloud node the default route DHCP leaves out, through Hetzner's router to the gateway.
func (c Cluster) routeDocuments() []config.Document {
	if c.Profile != HCloud {
		return nil
	}
	link := network.NewLinkConfigV1Alpha1(cloudLink)
	link.LinkRoutes = []network.RouteConfig{{RouteGateway: meta.Addr{Addr: c.router()}}}
	// A LinkConfig stops Talos's default DHCP on its link, so without this the node loses its address.
	return []config.Document{link, network.NewDHCPv4ConfigV1Alpha1(cloudLink)}
}

// router is the network's first address, which Hetzner's router answers on in every Cloud network.
func (c Cluster) router() netip.Addr {
	return c.Network.Masked().Addr().Next()
}

const (
	publicLink  = "pub0"
	vswitchLink = "vsw0"
)

// vswitchDocuments name the public card by its MAC, bring it up with no address, which keeps Talos's default DHCP off
// it, and give the node its address on a VLAN of that card.
func vswitchDocuments(n Node) []config.Document {
	if n.VSwitch == nil {
		return nil
	}
	v := *n.VSwitch
	alias := network.NewLinkAliasConfigV1Alpha1(publicLink)
	alias.Selector.Match = cel.MustExpression(cel.ParseBooleanExpression(fmt.Sprintf("mac(link.permanent_addr) == %q", v.MAC.String()), celenv.LinkLocator()))
	link := network.NewLinkConfigV1Alpha1(publicLink)
	link.LinkUp = new(true)
	vlan := network.NewVLANConfigV1Alpha1(vswitchLink)
	vlan.VLANIDConfig = v.VLAN
	vlan.ParentLinkConfig = publicLink
	vlan.LinkMTU = VSwitchMTU
	vlan.LinkAddresses = []network.AddressConfig{{AddressAddress: v.Address}}
	vlan.LinkRoutes = []network.RouteConfig{{RouteGateway: meta.Addr{Addr: v.gateway()}}}
	return []config.Document{alias, link, vlan}
}

func timeSyncDocument() config.Document {
	doc := network.NewTimeSyncConfigV1Alpha1()
	doc.TimeNTP = &network.NTPConfig{Servers: HetznerTimeServers}
	return doc
}

// hostnameDocument leaves a Cloud node's name to Hetzner's metadata service and gives a Metal node its own.
func hostnameDocument(n Node) config.Document {
	doc := network.NewHostnameConfigV1Alpha1()
	if n.Hostname == "" {
		doc.ConfigAuto = new(nethelpers.AutoHostnameKindOff)
		return doc
	}
	doc.ConfigHostname = n.Hostname
	return doc
}

func (c Cluster) trustedRootsDocument() config.Document {
	doc := security.NewTrustedRootsConfigV1Alpha1()
	doc.MetaName = gatewayRoots
	doc.Certificates = string(c.GatewayCA)
	return doc
}

func talosAPIAccessDocument() config.Document {
	doc := k8s.NewKubeTalosAPIAccessConfigV1Alpha1()
	doc.AccessAllowedRoles = TalosAPIRoles
	doc.AccessAllowedKubernetesNamespaces = []string{TalosAPINamespace, SecurityScanNamespace}
	return doc
}

// mirrorDocuments send each public registry to every gateway's mirror in turn, with no fallback to the registry itself.
func (c Cluster) mirrorDocuments() []config.Document {
	var docs []config.Document
	for _, registry := range components.MirroredRegistries {
		doc := cri.NewRegistryMirrorConfigV1Alpha1(registry)
		for _, gateway := range c.Gateways {
			doc.RegistryEndpoints = append(doc.RegistryEndpoints, cri.RegistryEndpoint{
				EndpointURL:          meta.URL{URL: &url.URL{Scheme: "https", Host: gateway.String(), Path: "/v2/" + registry}},
				EndpointOverridePath: new(true),
			})
		}
		doc.RegistrySkipFallback = new(true)
		docs = append(docs, doc)
	}
	for _, gateway := range c.Gateways {
		doc := cri.NewRegistryTLSConfigV1Alpha1(gateway.String())
		doc.TLSCA = string(c.GatewayCA)
		docs = append(docs, doc)
	}
	return docs
}

// manifestDocuments name each served manifest at the first gateway.
func (c Cluster) manifestDocuments() []config.Document {
	if c.running != nil {
		return c.running.manifests
	}
	var docs []config.Document
	for _, m := range c.Components.Served {
		doc := k8s.NewKubeExternalManifestConfigV1Alpha1()
		doc.MetaName = m.TalosName()
		doc.URLSpec = meta.URL{URL: ManifestURL(c.Gateways[0], m)}
		docs = append(docs, doc)
	}
	for _, m := range c.Components.Inline {
		docs = append(docs, inlineDocument(m))
	}
	return docs
}

func inlineDocument(m components.Manifest) config.Document {
	doc := k8s.NewKubeInlineManifestConfigV1Alpha1()
	doc.MetaName = m.TalosName()
	doc.ManifestSpec = carried(string(m.Bytes), withoutComments)
	return doc
}

// ManifestURL is where gateway serves a served manifest.
func ManifestURL(gateway netip.Addr, m components.Manifest) *url.URL {
	return &url.URL{Scheme: "https", Host: gateway.String(), Path: "/manifests/" + m.TalosName() + ".yaml"}
}
