package components

import (
	_ "embed"

	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// ReportTokenSecret is the Secret in mitstack-node holding the cluster's report token, the bearer of every lease.
const ReportTokenSecret = "mitstack-report-token"

// Lease is a container that trades the cluster's report token for a credential of Resource from the platform, through
// Mode of the tools image's credentials script.
type Lease struct {
	Image, PlatformURL, Resource, Mode string
	// Env holds each further variable Mode reads, by name.
	Env map[string]string
	// Mounts holds the path each further volume of the pod is mounted at, by the volume's name.
	Mounts map[string]string
}

var (
	//go:embed lease/lease.yaml
	leaseTemplate string
	lease         = tmpl.Must("the lease container", leaseTemplate)
)

// Container renders l as a container's fields, for a pod that holds the volume tmp beside the report token's volume
// token and each of l's Mounts.
func (l Lease) Container() (string, error) {
	out, err := tmpl.Execute(lease, map[string]any{"Image": l.Image, "Script": tools.ScriptDir + "/cluster-tokens.sh", "Mode": l.Mode,
		"PlatformURL": l.PlatformURL, "Resource": l.Resource, "Env": l.Env, "Mounts": l.Mounts})
	return string(out), err
}
