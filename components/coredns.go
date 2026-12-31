package components

import (
	_ "embed"

	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
)

const (
	coreDNSName        = "coredns"
	coreDNSWorkersName = "coredns-workers"
)

var (
	//go:embed coredns/coredns.yaml
	coreDNSTemplate string
	//go:embed coredns/kube-dns.yaml
	dnsServiceManifest []byte
)

var coreDNSManifest = tmpl.Must("CoreDNS", coreDNSTemplate)

// coreDNSDeployment runs one replica in each of Replicas locations, on workers or else on control-plane nodes.
type coreDNSDeployment struct {
	Name     string
	Workers  bool
	Replicas int
}

// CoreDNS renders Talos's CoreDNS with one replica on a control-plane node of each distinct location of locations and
// one on a worker of each distinct location of workers, and as a component of its own, which a release may drop without
// deleting it, the Service that prefers a pod's own location, or nothing for a cluster in one location, which keeps
// CoreDNS as Talos created it.
func CoreDNS(locations, workers []string) ([]Manifest, error) {
	distinct, staffed := distinctZones(locations), distinctZones(workers)
	if len(distinct) < fewestSpreadZones {
		return nil, nil
	}
	deployments := []coreDNSDeployment{{Name: coreDNSName, Replicas: len(distinct)}}
	if len(staffed) > 0 {
		deployments = append(deployments, coreDNSDeployment{Name: coreDNSWorkersName, Workers: true, Replicas: len(staffed)})
	}
	data, err := tmpl.Execute(coreDNSManifest, map[string]any{"Deployments": deployments, "Image": coreDNSImage.Ref()})
	if err != nil {
		return nil, err
	}
	m := Manifest{Name: coreDNSName, Path: "components/coredns/coredns.yaml", Bytes: data}
	if len(staffed) == mostCopies {
		m.Spread = []ZoneSpread{{Namespace: "kube-system", Deployment: coreDNSWorkersName, Zones: staffed}}
	}
	return []Manifest{m, {Name: "kube-dns", Path: "components/coredns/kube-dns.yaml", Bytes: dnsServiceManifest}}, nil
}
