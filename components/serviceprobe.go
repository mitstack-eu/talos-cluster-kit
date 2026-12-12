package components

import (
	_ "embed"

	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
)

// ServiceProbeNamespace holds the test certificate, its copy and any sealed file an operator adds, whose status tells
// the node report whether cert-manager, External Secrets and Sealed Secrets work.
const ServiceProbeNamespace = "mitstack-service-probe"

var (
	//go:embed service-probe/service-probe.yaml
	serviceProbeTemplate string
	serviceProbe         = tmpl.Must("the service probe", serviceProbeTemplate)
)

// ServiceProbe renders the objects cert-manager and External Secrets keep renewing for the node report to read; a set
// running no OpenBao runs neither and renders none.
func (s Set) ServiceProbe() ([]Manifest, error) {
	if s.openBaoMembers() == nil {
		return nil, nil
	}
	out, err := tmpl.Execute(serviceProbe, map[string]any{"Namespace": ServiceProbeNamespace})
	if err != nil {
		return nil, err
	}
	return []Manifest{{Name: ServiceProbeNamespace, Path: "components/service-probe/service-probe.yaml", Bytes: out}}, nil
}
