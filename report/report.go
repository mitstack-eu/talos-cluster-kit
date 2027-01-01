// Package report renders the node report, which a CronJob in the cluster posts to the platform.
package report

import (
	"bytes"
	"cmp"
	"embed"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

var (
	//go:embed report.yaml
	reportTemplate string
	//go:embed mesh-probe.yaml
	meshProbeTemplate string
	//go:embed admission-probe.yaml
	admissionProbeTemplate string
	//go:embed security-scan.yaml
	securityScanTemplate string
	//go:embed push-listener.yaml
	pushListenerTemplate string
	//go:embed state-watcher.yaml
	stateWatcherTemplate string
	//go:embed admission/*.yaml
	admissionFixtures embed.FS
)

var (
	manifests               = tmpl.Must("the node report", reportTemplate)
	meshProbeManifests      = tmpl.Must("the mesh probe", meshProbeTemplate)
	admissionProbeManifests = tmpl.Must("the admission probe", admissionProbeTemplate)
	securityScanManifests   = tmpl.Must("the security scan", securityScanTemplate)
	pushListenerManifests   = tmpl.Must("the push listener", pushListenerTemplate)
	stateWatcherManifests   = tmpl.Must("the state watcher", stateWatcherTemplate)
)

// The report dry-runs each fixture of one ConfigMap in the probe namespace, reads what the scan last kept from another,
// and leaves the state watcher its own readings in a third.
const (
	admissionProbeNamespace = "mitstack-admission-probe"
	admissionFixturesName   = "admission-fixtures"
	securityScanNamespace   = nodeconfig.SecurityScanNamespace
	securityScansConfigMap  = "mitstack-security-scans"
	readingsConfigMap       = "mitstack-node-readings"
)

// fixture is one admission fixture, under the name of the rule it breaks.
type fixture struct {
	Rule, Manifest string
}

// fixtures reads each embedded fixture as one line of JSON, in the order of its rule's name. A fixture's images exist only
// to be refused, and the gateway mirrors every image line of a manifest, so the ConfigMap carries none.
func fixtures() ([]fixture, error) {
	entries, err := admissionFixtures.ReadDir("admission")
	if err != nil {
		return nil, err
	}
	out := make([]fixture, 0, len(entries))
	for _, entry := range entries {
		data, err := admissionFixtures.ReadFile("admission/" + entry.Name())
		if err != nil {
			return nil, err
		}
		var manifest map[string]any
		if err := yaml.Unmarshal(data, &manifest); err != nil {
			return nil, fmt.Errorf("admission fixture %s: %w", entry.Name(), err)
		}
		line, err := json.Marshal(manifest)
		if err != nil {
			return nil, fmt.Errorf("admission fixture %s: %w", entry.Name(), err)
		}
		out = append(out, fixture{Rule: strings.TrimSuffix(entry.Name(), ".yaml"), Manifest: string(line)})
	}
	return out, nil
}

// Interval is how often the node report and the outside probe whose result it carries run, as their CronJobs schedule them.
const Interval = 5 * time.Minute

// TokenSecret is the Secret the block writes into the report's namespace, holding the bearer token under the key token.
const TokenSecret = components.ReportTokenSecret

// The outside probe runs in kube-system, which the mesh leaves out, and writes its calls' outcomes into one ConfigMap:
// the mesh probe's target's and each gateway mirror's, since ztunnel would turn a mirror's closed port into a reset.
const (
	outsideProbeNamespace = "kube-system"
	outsideProbeConfigMap = "mitstack-mesh-probe"
)

// ProofScriptLimit is the longest proof script a report takes, in bytes, since the script travels in the builder's
// user data, which Hetzner caps.
const ProofScriptLimit = 2048

// Inputs are what one cluster's report needs.
type Inputs struct {
	// URL is the platform endpoint the report posts to, over HTTPS.
	URL string
	// ListsURL is the platform endpoint the report sends the Argo CD object lists the platform wants to, over HTTPS.
	ListsURL string
	// SubscriptionID names the cluster's subscription in every report, and labels each CronJob.
	SubscriptionID string
	// Resource is the name the block's manifest declares the cluster by, which labels each CronJob.
	Resource string
	// ToolsImage is the image built from tools/Dockerfile, by digest, which carries the report's and its probe's scripts.
	ToolsImage string
	// ProofScript signs each report; a block passes block-kit's reportproof.TokenRequestScript, so this kit needs no framework.
	ProofScript string
	// Gateways are the gateways' private addresses, whose mirrors the outside probe reads under GatewayCA.
	Gateways []netip.Addr
	// Standbys are the addresses a gateway's successor serves at before it takes a gateway's address, which the outside
	// probe reads under that gateway's address, as its certificate names it.
	Standbys []Standby
	// GatewayCA is the PEM certificate of the CA that signs every gateway's certificate, without its key.
	GatewayCA []byte
	// Runners, when set, has the report remove each runner of each size's scale set that GitHub lists offline with no pod.
	Runners *components.RunnerInputs
	// OpenBao is whether the cluster runs OpenBao, whose members and the service probe beside it the report reads only then.
	OpenBao bool
	// SealingCertificate is whether the report carries the Sealed Secrets controller's public certificate, which a
	// cluster that holds a token sealed to it needs.
	SealingCertificate bool
	// AutoscalerStatus is whether the report carries the cluster autoscaler's status, which names each node group whose
	// order Hetzner refused.
	AutoscalerStatus bool
	// EgressGuard, when set, has the report carry each block's copy subject and runs the writer of the egress guard's
	// policy, deny list and token.
	EgressGuard *EgressGuardInputs
}

// EgressGuardInputs are what the writer of the egress guard's policy takes from the plane.
type EgressGuardInputs struct {
	// Origin is the platform's origin, whose reach route the writer follows and which the guard always reaches.
	Origin string
	// Fixed are the ranges the guard denies whatever the nodes, to which the writer adds every node address.
	Fixed []netip.Prefix
}

// DenyFixed is the Fixed ranges as the writer reads them, one comma list.
func (g EgressGuardInputs) DenyFixed() string {
	ranges := make([]string, len(g.Fixed))
	for i, p := range g.Fixed {
		ranges[i] = p.String()
	}
	return strings.Join(ranges, ",")
}

// githubAPI is where the runner sweep lists and removes the org's runners.
const githubAPI = "https://" + githubAPIHost

// egressURL is Let's Encrypt's ACME directory, which cert-manager reaches for every app's certificate, so a TLS
// connection to it reads the egress the network's default route gives the nodes.
const egressURL = "https://acme-v02.api.letsencrypt.org/directory"

// gateways lists each gateway's address, where its mirror answers on https, since every byte of an inline manifest
// counts against a builder's user data limit.
func (in Inputs) gateways() string {
	named := make([]string, 0, len(in.Gateways)+len(in.Standbys))
	for _, addr := range in.Gateways {
		named = append(named, addr.String())
	}
	for _, s := range in.Standbys {
		named = append(named, s.At.String()+"@"+s.Of.String())
	}
	return strings.Join(named, " ")
}

// Standby is an address At a gateway's successor serves at, under the gateway address Of its certificate names.
type Standby struct {
	At, Of netip.Addr
}

// gatewayAddrs are the addresses the outside probe reaches on 443: each gateway's and each standby address.
func (in Inputs) gatewayAddrs() []netip.Addr {
	out := slices.Clone(in.Gateways)
	for _, s := range in.Standbys {
		out = append(out, s.At)
	}
	return out
}

var subscriptionIDRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,63}$`)

// openBaoMembers names each OpenBao member as name=URL, at the name its certificate holds on the headless Service, and
// none on a cluster that runs no OpenBao.
func (in Inputs) openBaoMembers() string {
	if !in.OpenBao {
		return ""
	}
	members := make([]string, components.OpenBaoMembers)
	for i := range members {
		pod, host := components.OpenBaoMember(i)
		members[i] = fmt.Sprintf("%s=https://%s:8200", pod, host)
	}
	return strings.Join(members, " ")
}

// Manifests renders the node report and its probes as one manifest stream.
func Manifests(in Inputs) ([]byte, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}
	sweepAPI, err := trustedGitHubBase(githubAPI)
	if err != nil {
		return nil, fmt.Errorf("the report's runner sweep: %w", err)
	}
	data := map[string]any{
		"Namespace":          nodeconfig.TalosAPINamespace,
		"Image":              in.ToolsImage,
		"ReportURL":          in.URL,
		"ListsURL":           in.ListsURL,
		"SubscriptionID":     in.SubscriptionID,
		"Resource":           in.Resource,
		"TokenSecret":        TokenSecret,
		"Script":             tools.ScriptDir + "/report.sh",
		"ProofScript":        in.ProofScript,
		"MeshProbeURL":       fmt.Sprintf("http://%s:%d/", components.MeshProbeHost, components.MeshProbePort),
		"MeshProbeAnswer":    components.MeshProbeAnswer,
		"MeshProbeIdentity":  components.MeshProbeIdentity,
		"MeshProbeConfigMap": outsideProbeNamespace + "/" + outsideProbeConfigMap,
		"OpenBaoMembers":     in.openBaoMembers(),
		"KnownValueRole":     openbaoinit.KnownValueRole,
		"KnownValuePath":     openbaoinit.KnownValuePath,
		"OpenBao":            in.OpenBao,
		"ServiceProbe":       components.ServiceProbeNamespace,
		"SealingCertificate": in.SealingCertificate,
		"AutoscalerStatus":   in.AutoscalerStatus,
		"EgressGuard":        in.EgressGuard,
		"Gateways":           in.gateways(),
		"EgressURL":          egressURL,
		"Runners":            in.Runners,
		"RunnersNamespace":   components.RunnersNamespace,
		"SweepTokenSecret":   components.RunnerSweepTokenSecret,
		"GitHubAPI":          sweepAPI,
		"ComponentPrefix":    rollout.ApplicationPrefix,
	}
	if in.Runners != nil {
		data["RunnerScaleSets"] = strings.Join(in.Runners.ScaleSetNames(), " ")
	}
	pod, err := tmpl.Execute(manifests.Lookup("pod"), data)
	if err != nil {
		return nil, err
	}
	data["Pod"] = string(pod)
	report, err := tmpl.Execute(manifests, data)
	if err != nil {
		return nil, err
	}
	probe, err := tmpl.Execute(meshProbeManifests, map[string]any{
		"Namespace":         outsideProbeNamespace,
		"ConfigMap":         outsideProbeConfigMap,
		"SubscriptionID":    in.SubscriptionID,
		"Resource":          in.Resource,
		"ReportNamespace":   nodeconfig.TalosAPINamespace,
		"Image":             in.ToolsImage,
		"Script":            tools.ScriptDir + "/mesh-probe.sh",
		"Host":              components.MeshProbeHost,
		"Port":              components.MeshProbePort,
		"UnadmittedPort":    components.MeshProbeUnadmittedPort,
		"TargetNamespace":   components.MeshProbeNamespace,
		"Gateways":          in.gateways(),
		"GatewayAddrs":      in.gatewayAddrs(),
		"GatewayCA":         string(in.GatewayCA),
		"ControlPlaneLabel": components.ControlPlaneLabel,
	})
	if err != nil {
		return nil, err
	}
	probeFixtures, err := fixtures()
	if err != nil {
		return nil, err
	}
	admission, err := tmpl.Execute(admissionProbeManifests, map[string]any{
		"Namespace":       admissionProbeNamespace,
		"ConfigMap":       admissionFixturesName,
		"ReportNamespace": nodeconfig.TalosAPINamespace,
		"Fixtures":        probeFixtures,
	})
	if err != nil {
		return nil, err
	}
	scan, err := tmpl.Execute(securityScanManifests, map[string]any{
		"Namespace":        securityScanNamespace,
		"ConfigMap":        securityScansConfigMap,
		"SubscriptionID":   in.SubscriptionID,
		"Resource":         in.Resource,
		"ReportNamespace":  nodeconfig.TalosAPINamespace,
		"Image":            in.ToolsImage,
		"Script":           tools.ScriptDir + "/security-scan.sh",
		"ScriptDir":        tools.ScriptDir,
		"KubeBenchVersion": tools.Pin("KUBE_BENCH_VERSION"),
		"ControlsVersion":  tools.Pin("KUBESCAPE_CONTROLS_VERSION"),
		// Talos keeps each kubeconfig in its directory here, one of the places kube-bench looks for it.
		"SchedulerSecrets":         constants.KubernetesSchedulerSecretsDir,
		"ControllerManagerSecrets": constants.KubernetesControllerManagerSecretsDir,
	})
	if err != nil {
		return nil, err
	}
	return withoutComments(bytes.Join([][]byte{report, probe, admission, scan}, []byte("---\n"))), nil
}

// PushListenerManifests renders the push listener against the origin of URL.
func PushListenerManifests(in Inputs) ([]byte, error) {
	data, err := in.besideThePlatform(PushListener)
	if err != nil {
		return nil, err
	}
	data["Refresh"] = refreshAnnotation
	return tmpl.Execute(pushListenerManifests, data)
}

// StateWatcher names the state watcher's Deployment, its service account and each object that limits the account.
const StateWatcher = "mitstack-state-watcher"

// customKind is a kind the state watcher reads in the one namespace that holds it.
type customKind struct{ Namespace, Group, Resource string }

// StateWatcherManifests renders the state watcher against the origin of URL, with a right to the runners only where the
// cluster holds a runner pool, since the API server knows no such kind elsewhere.
func StateWatcherManifests(in Inputs) ([]byte, error) {
	return renderStateWatcher(in, in.ToolsImage)
}

// DirectStateWatcherManifests renders the state watcher for a running cluster whose mirror lacks ToolsImage, which must
// be the image this kit publishes: its nodes pull that one image from GitHub itself.
func DirectStateWatcherManifests(in Inputs) ([]byte, error) {
	published, _, _ := strings.Cut(tools.Image, ":")
	path, onGitHub := strings.CutPrefix(in.ToolsImage, "ghcr.io/")
	if !onGitHub || !strings.HasPrefix(in.ToolsImage, published+":") {
		return nil, fmt.Errorf("tools image %q is not %s, the one image a node may pull past its mirror", in.ToolsImage, published)
	}
	// containerd matches a mirror by the whole host, so the port alone sends this name past the one for ghcr.io.
	return renderStateWatcher(in, "ghcr.io:443/"+path)
}

func renderStateWatcher(in Inputs, image string) ([]byte, error) {
	data, err := in.besideThePlatform(StateWatcher)
	if err != nil {
		return nil, err
	}
	data["Image"] = image
	custom := []customKind{{rollout.ArgoCDNamespace, "argoproj.io", "applications"}}
	if in.Runners != nil {
		data["Runners"] = components.RunnersNamespace
		custom = append(custom, customKind{components.RunnersNamespace, "actions.github.com", "ephemeralrunners"})
	}
	data["Custom"] = custom
	data["Readings"], data["ReportAccount"] = readingsConfigMap, ReportAccount
	data["Resource"] = in.Resource
	data["TokenSecret"] = TokenSecret
	data["Applications"] = strings.Join([]string{rollout.ClusterApplication, rollout.CredentialsApplication, rollout.ApplicationPrefix + "*"}, ",")
	return tmpl.Execute(stateWatcherManifests, data)
}

// besideThePlatform is what the manifests of name need to reach the origin of URL, whose host their network policy names
// as a range when it is an address, since Cilium matches only a looked-up name otherwise.
func (in Inputs) besideThePlatform(name string) (map[string]any, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}
	platform, err := url.Parse(in.URL)
	if err != nil {
		return nil, err
	}
	var originRange string
	if addr, err := netip.ParseAddr(platform.Hostname()); err == nil {
		originRange = netip.PrefixFrom(addr, addr.BitLen()).String()
	}
	return map[string]any{
		"Name":              name,
		"Namespace":         nodeconfig.TalosAPINamespace,
		"ArgoCD":            rollout.ArgoCDNamespace,
		"Origin":            platform.Scheme + "://" + platform.Host,
		"OriginHost":        platform.Hostname(),
		"OriginRange":       originRange,
		"OriginPort":        cmp.Or(platform.Port(), "443"),
		"SubscriptionID":    in.SubscriptionID,
		"Image":             in.ToolsImage,
		"ControlPlaneLabel": components.ControlPlaneLabel,
	}, nil
}

// withoutComments drops each line starting with #, which YAML reads as a comment at column 0, because a machine config
// has no reader for one and every byte of it counts against a builder's user data limit.
func withoutComments(manifests []byte) []byte {
	var kept []byte
	for line := range bytes.Lines(manifests) {
		if !bytes.HasPrefix(line, []byte("#")) {
			kept = append(kept, line...)
		}
	}
	return kept
}

func isHTTPS(address string) bool {
	u, err := url.Parse(address)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil
}

func (in Inputs) validate() error {
	if !isHTTPS(in.URL) {
		return fmt.Errorf("report URL %q is not an https URL", in.URL)
	}
	if !isHTTPS(in.ListsURL) {
		return fmt.Errorf("lists URL %q is not an https URL", in.ListsURL)
	}
	if !subscriptionIDRe.MatchString(in.SubscriptionID) {
		return fmt.Errorf("subscription id %q is not a label value", in.SubscriptionID)
	}
	if err := check.LabelValue(in.Resource); err != nil {
		return fmt.Errorf("resource: %w", err)
	}
	if err := check.DigestRef(in.ToolsImage); err != nil {
		return fmt.Errorf("tools image: %w", err)
	}
	if strings.TrimSpace(in.ProofScript) == "" {
		return errors.New("the report has no proof script to sign it with")
	}
	if len(in.ProofScript) > ProofScriptLimit {
		return fmt.Errorf("the proof script is %d bytes, over the %d a report takes", len(in.ProofScript), ProofScriptLimit)
	}
	if in.Runners != nil {
		if err := in.Runners.Validate(); err != nil {
			return fmt.Errorf("the report's runner sweep: %w", err)
		}
	}
	if g := in.EgressGuard; g != nil {
		if origin, err := url.Parse(g.Origin); err != nil || origin.Scheme != "https" || origin.Host == "" || origin.Path != "" {
			return fmt.Errorf("the egress guard's platform origin %q is no https origin", g.Origin)
		}
		if len(g.Fixed) == 0 {
			return errors.New("the egress guard denies no fixed range, and every guard denies the pod and service ranges")
		}
	}
	if len(in.Gateways) == 0 {
		return nil
	}
	if block, rest := pem.Decode(in.GatewayCA); block == nil || block.Type != "CERTIFICATE" || len(bytes.TrimSpace(rest)) > 0 {
		return errors.New("the gateway CA is not one PEM certificate, so the report could not read the gateways' mirrors")
	}
	return nil
}
