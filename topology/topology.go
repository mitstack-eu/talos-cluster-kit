// Package topology renders the labeller that labels each Cloud node with the zone and the region it runs in, and each
// burst member of the Cloud pool a burst node.
package topology

import (
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

//go:embed topology.yaml
var labellerTemplate string

var labeller = tmpl.Must("the topology labeller", labellerTemplate)

const (
	ZoneLabel   = components.ZoneLabel
	RegionLabel = "topology.kubernetes.io/region"
	// FieldManager is the manager each labelled Node's managedFields names for the two labels.
	FieldManager = components.TopologyFieldManager
	// Namespace is one istio-cni leaves out of the mesh, since a pod in the mesh waits for istiod and CoreDNS, which wait
	// for the labeller's first lift of the startup taint.
	Namespace = "kube-system"
	// joinWait is the clause of a run's last line while a node it names has not joined.
	joinWait = " has not joined, so no node is labelled"
)

// AwaitsJoin is whether a failed run's last line says it waits for a node it names to join, which a growing pool's
// new member does until it boots.
func AwaitsJoin(line string) bool {
	return strings.HasPrefix(line, "label-nodes: ") && strings.Contains(line, joinWait)
}

// Node is one node the labeller labels, by the name Kubernetes knows it by.
type Node struct {
	Name string
	Zone string
	// Burst is whether the node is a burst member of the Cloud pool, which the kit's components stay off.
	Burst bool
}

// Inputs are what one cluster's labeller needs.
type Inputs struct {
	Region string
	Nodes  []Node
	// ToolsImage is the image built from tools/Dockerfile, by digest, which carries bash, kubectl and the labeller's script.
	ToolsImage string
	// Subscription is the cluster's subscription, and Resource the name the block's manifest declares the cluster by; the
	// CronJob carries both as labels.
	Subscription, Resource string
}

// Labels are the two labels a node in zone of region carries.
func Labels(zone, region string) map[string]string {
	return map[string]string{ZoneLabel: zone, RegionLabel: region}
}

// Manifests renders the labeller's identity, its right to get the nodes it names, to list and patch every node and to
// list and evict pods, and its CronJob, in Namespace.
func Manifests(in Inputs) ([]byte, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(in.Nodes))
	pairs := make([]string, 0, len(in.Nodes))
	var burst []string
	for _, n := range in.Nodes {
		names = append(names, n.Name)
		pairs = append(pairs, n.Name+"="+n.Zone)
		if n.Burst {
			burst = append(burst, n.Name)
		}
	}
	return tmpl.Execute(labeller, map[string]any{
		"Name":         FieldManager,
		"Namespace":    Namespace,
		"Subscription": in.Subscription,
		"Resource":     in.Resource,
		"Image":        in.ToolsImage,
		"NodeNames":    names,
		"Nodes":        strings.Join(pairs, " "),
		"BurstNodes":   strings.Join(burst, " "),
		"Region":       in.Region,
		"FieldManager": FieldManager,
		"StartupTaint": components.AutoscalerStartupTaint,
		"Script":       tools.ScriptDir + "/label-nodes.sh",
	})
}

func (in Inputs) validate() error {
	if len(in.Nodes) == 0 {
		return errors.New("the labeller has no node to label")
	}
	if err := check.LabelValue(in.Region); err != nil {
		return fmt.Errorf("region: %w", err)
	}
	seen := map[string]bool{}
	for _, n := range in.Nodes {
		if err := check.DNS1123Label(n.Name); err != nil {
			return fmt.Errorf("node: %w", err)
		}
		if seen[n.Name] {
			return fmt.Errorf("node %s is named twice", n.Name)
		}
		seen[n.Name] = true
		if err := check.LabelValue(n.Zone); err != nil {
			return fmt.Errorf("node %s zone: %w", n.Name, err)
		}
	}
	if err := check.DigestRef(in.ToolsImage); err != nil {
		return fmt.Errorf("tools image: %w", err)
	}
	if err := check.LabelValue(in.Subscription); err != nil {
		return fmt.Errorf("subscription: %w", err)
	}
	if err := check.LabelValue(in.Resource); err != nil {
		return fmt.Errorf("resource: %w", err)
	}
	return nil
}
