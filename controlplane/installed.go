package controlplane

import (
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/mirror"
)

// kitOwnImages prefixes the kit's own images, which the Go template's image gate scans before they are pushed.
const kitOwnImages = "ghcr.io/mitstack-eu/talos-cluster-kit-"

// InstalledImages lists each image from another project that a cluster the kit builds may pull, sorted and each once.
func InstalledImages() ([]string, error) {
	everything := Plane{
		Telemetry:  components.TelemetryExport{Resource: "installed-images"},
		Runners:    &components.RunnerInputs{IsolateJobs: true},
		Harbor:     &components.HarborInputs{},
		Autoscaler: &components.AutoscalerPool{},
	}
	var refs []string
	for _, hosting := range []*Hosting{nil, {}} {
		everything.Hosting = hosting
		extra, err := everything.gatewayExtraImages()
		if err != nil {
			return nil, err
		}
		images, err := mirror.List(everything.servedSet(), extra...)
		if err != nil {
			return nil, err
		}
		for _, image := range images {
			if ref := image.Ref(); !strings.HasPrefix(ref, kitOwnImages) {
				refs = append(refs, ref)
			}
		}
	}
	slices.Sort(refs)
	return slices.Compact(refs), nil
}
