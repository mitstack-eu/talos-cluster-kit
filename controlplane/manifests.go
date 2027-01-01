package controlplane

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"text/template"

	"github.com/siderolabs/talos/pkg/machinery/constants"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

var (
	//go:embed manifests/cluster-tokens.yaml
	clusterTokensTemplate string
	//go:embed manifests/cluster-application.yaml
	clusterApplicationTemplate string
)

// toolsImage is a variable so a test can stand in a fixed image, since every kit release pins tools.Image anew.
var toolsImage = func() string { return tools.Image }

var (
	clusterTokens      = tmpl.Must("cluster-tokens", clusterTokensTemplate)
	clusterApplication = template.Must(template.New("cluster-application").Parse(clusterApplicationTemplate))
)

const (
	clusterReportsPath     = "/v1/cluster-reports"
	clusterReportListsPath = "/v1/cluster-report-lists"
	manifestDir            = "manifests/"
	// clusterTokensScript is where the tools image carries the cluster's credentials script, which the builder's user data has no room for.
	clusterTokensScript = tools.ScriptDir + "/cluster-tokens.sh"
)

// clusterComponents carries the node report, the topology labeller, the enrolment and the Argo CD application inline, so the
// gateway mirrors their image.
func (p Plane) clusterComponents(set components.Set, enrolmentToken string) (components.Set, error) {
	own, data, err := p.ownComponents(enrolmentToken, nil)
	if err != nil {
		return components.Set{}, err
	}
	application, err := execute(clusterApplication, data)
	if err != nil {
		return components.Set{}, err
	}
	signatures, err := p.signaturePolicy()
	if err != nil {
		return components.Set{}, err
	}
	set.Inline = append(slices.Clone(set.Inline), own...)
	set.Inline = append(set.Inline, signatures...)
	set.Inline = append(set.Inline, components.Manifest{Name: clusterApplicationManifest, Path: manifestDir + "cluster-application.yaml", Bytes: application})
	return set, nil
}

// egressGuard is what the writer of the egress guard's policy takes on a cluster that runs the hosting set: the
// platform's origin, and the pod, service and node network ranges and the API endpoint as the ranges no tunnel reaches.
func (p Plane) egressGuard() *report.EgressGuardInputs {
	if p.Hosting == nil {
		return nil
	}
	return &report.EgressGuardInputs{Origin: p.PlatformURL, Fixed: []netip.Prefix{
		netip.MustParsePrefix(constants.DefaultIPv4PodCIDR), netip.MustParsePrefix(constants.DefaultIPv4ServiceCIDR),
		netip.MustParsePrefix(NetworkIPRange), netip.PrefixFrom(netip.MustParseAddr(apiAddress), 32),
	}}
}

// signaturePolicy renders the plane's signer list, whose pull Secrets only the External Secrets of a hosting set copies,
// and to which a hosting set adds the egress guard's signer.
func (p Plane) signaturePolicy() ([]components.Manifest, error) {
	if p.Hosting != nil {
		return components.SignaturePolicy(components.HostingSigners(p.Signers), p.harborHost())
	}
	for _, s := range p.Signers {
		if s.PullSecret != (components.SecretRef{}) {
			return nil, fmt.Errorf("the signer %s names the pull Secret %s/%s, which External Secrets copies for Kyverno, "+
				"and only a cluster that hosts the platform runs External Secrets", s.Repository, s.PullSecret.Namespace, s.PullSecret.Name)
		}
	}
	return components.SignaturePolicy(p.Signers, p.harborHost())
}

// harborHost is the address of the Harbor the plane runs, and empty when it runs none.
func (p Plane) harborHost() string {
	if p.Harbor == nil {
		return ""
	}
	return p.Harbor.Host
}

// withHarborRegistry has set's registry policies admit an image of the Harbor the plane runs, once the runner services
// have swapped in their own policies.
func (p Plane) withHarborRegistry(set components.Set) (components.Set, error) {
	if p.Harbor == nil {
		return set, nil
	}
	return set.WithHarborRegistry(p.Harbor.Host)
}

// clusterApplicationManifest names the cluster's own Application, through which every later release reaches it.
const clusterApplicationManifest = "mitstack-cluster-application"

// reportInputs is what the node report and the push listener render from, on a plane that holds its gateway CA.
func (p Plane) reportInputs() report.Inputs {
	return report.Inputs{URL: p.PlatformURL + clusterReportsPath, ListsURL: p.PlatformURL + clusterReportListsPath, SubscriptionID: p.Subscription,
		Resource: p.Resource, ToolsImage: toolsImage(), ProofScript: p.ReportProofScript, Gateways: p.gatewayAddrs(), Standbys: p.gatewayStandbys(), GatewayCA: p.GatewayCA.Cert,
		Runners: p.Runners, OpenBao: p.Hosting != nil, SealingCertificate: p.SealsCloudToken(),
		AutoscalerStatus: p.Autoscaler != nil, EgressGuard: p.egressGuard()}
}

// ownComponents renders the node report, the topology labeller, the cluster's credentials and the runner token of a plane
// that asks for runners, with the data the cluster's own Application renders from. The report reads each gateway's
// mirror under p.GatewayCA, so the plane must hold one. The labeller names poolWorkers beside the control-plane nodes,
// and a build has none to name.
func (p Plane) ownComponents(enrolmentToken string, poolWorkers []Server) ([]components.Manifest, map[string]any, error) {
	if p.GatewayCA == nil {
		return nil, nil, errors.New("the node report reads each gateway's mirror under the gateway CA, and the plane holds none")
	}
	reportManifests, err := report.Manifests(p.reportInputs())
	if err != nil {
		return nil, nil, err
	}
	labeller, err := p.topologyManifests(poolWorkers)
	if err != nil {
		return nil, nil, err
	}
	address, credential := p.repositoryAccess()
	telemetryLease, err := p.telemetryLease()
	if err != nil {
		return nil, nil, err
	}
	data := map[string]any{
		"Namespace":            nodeconfig.TalosAPINamespace,
		"Image":                toolsImage(),
		"Script":               clusterTokensScript,
		"PlatformURL":          p.PlatformURL,
		"SubscriptionID":       p.Subscription,
		"Resource":             p.Resource,
		"RepoURL":              address,
		"EnrolmentJob":         components.EnrolmentJob,
		"EnrolmentToken":       enrolmentToken,
		"RepositoryCredential": credential,
		"LeaseResource":        p.Telemetry.Resource,
		"LeaseContainer":       telemetryLease,
		"TelemetryNamespace":   components.TelemetryNamespace,
		"BurstLabel":           components.BurstLabel,
		"ControlPlaneLabel":    components.ControlPlaneLabel,
	}
	tokens, err := execute(clusterTokens, data)
	if err != nil {
		return nil, nil, err
	}
	runnerToken, err := p.runnerTokenManifests()
	if err != nil {
		return nil, nil, err
	}
	return append([]components.Manifest{
		{Name: "mitstack-node-report", Path: "report/report.yaml", Bytes: reportManifests},
		{Name: "mitstack-node-topology", Path: "topology/topology.yaml", Bytes: labeller},
		{Name: "mitstack-cluster-tokens", Path: manifestDir + "cluster-tokens.yaml", Bytes: tokens},
	}, runnerToken...), data, nil
}

// repositoryAccess is the address Argo CD reads the cluster repository at, for the cluster's own Application and each
// component's, and the credential it opens it with: a hosting cluster's SSH address and deploy key, or any other's
// plane address and the platform's token, with the address empty when the plane names no repository.
func (p Plane) repositoryAccess() (address, credential string) {
	if p.Hosting == nil {
		return p.RepoURL, "platform-token"
	}
	if p.Hosting.Repository == "" {
		return "", "deploy-key"
	}
	return components.RepositorySSHURL(p.Hosting.Repository), "deploy-key"
}

// telemetryLease is the container that leases the Collector's push token, for the signals the Collector exports, or
// nothing when the plane exports no telemetry.
func (p Plane) telemetryLease() (string, error) {
	if p.Telemetry.Resource == "" {
		return "", nil
	}
	var signals map[string]string
	if p.Telemetry.TracesEndpoint != "" {
		signals = map[string]string{"LEASE_SIGNALS": "metrics,logs,traces"}
	}
	return components.Lease{Image: toolsImage(), PlatformURL: p.PlatformURL, Resource: p.Telemetry.Resource, Mode: "lease", Env: signals}.Container()
}

func execute(t *template.Template, data map[string]any) ([]byte, error) {
	var out bytes.Buffer
	if err := t.Execute(&out, data); err != nil {
		return nil, fmt.Errorf("rendering %s: %w", t.Name(), err)
	}
	return out.Bytes(), nil
}
