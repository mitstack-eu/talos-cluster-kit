package robotcluster

// A plane ships telemetry to each address the Cockpit it binds outputs, traces included when the Cockpit keeps them.

import (
	"maps"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/stretchr/testify/assert"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

// cockpitOutputs are a bound Scaleway Cockpit's outputs with the traces address given, or none when it is empty.
func cockpitOutputs(traces string) map[string]string {
	outputs := map[string]string{
		"otlpMetricsEndpoint": "https://0f1e2d3c.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics",
		"otlpLogsEndpoint":    "https://0f1e2d3c.logs.cockpit.fr-par.scw.cloud/otlp/v1/logs",
		"otlpTokenHeader":     "X-TOKEN",
	}
	if traces != "" {
		outputs["otlpTracesEndpoint"] = traces
	}
	return outputs
}

func TestWithTelemetry_HandsThePlaneEachAddressTheBoundCockpitOutputs(t *testing.T) {
	for _, tc := range []struct{ name, traces string }{
		{"a Cockpit that keeps traces", "https://0f1e2d3c.traces.cockpit.fr-par.scw.cloud/otlp/v1/traces"},
		{"a Cockpit that outputs no traces address", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outputs := cockpitOutputs(tc.traces)
			d := contract.Desired{Bindings: map[string]map[string]string{cockpitRequirement: maps.Clone(outputs)}}

			p := withTelemetry(controlplane.Plane{}, d)

			assert.Equal(t, components.TelemetryExport{Resource: "scaleway.cockpit", MetricsEndpoint: outputs["otlpMetricsEndpoint"],
				LogsEndpoint: outputs["otlpLogsEndpoint"], TokenHeader: "X-TOKEN", TracesEndpoint: tc.traces}, p.Telemetry)
		})
	}
}

func TestWithTelemetry_LeavesAPlaneThatBindsNoCockpitWithoutTelemetry(t *testing.T) {
	p := withTelemetry(controlplane.Plane{}, contract.Desired{})

	assert.True(t, p.Telemetry.IsZero(), "the telemetry of a plane that binds no Cockpit: %+v", p.Telemetry)
}
