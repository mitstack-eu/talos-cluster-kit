package robotclustertest_test

// Block drives the kit's block guards over a cluster of one with no dedicated server, settled on the fakes and observed with each request's bindings.

import (
	"context"
	"os"
	"testing"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/verify/kittest"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func cloudOnly(e *robotclustertest.Env) {
	e.Config.DedicatedServerOptional, e.Config.DeclaredSize, e.Config.ClusterType = true, 1, "github.runner-cluster"
	e.Params["controlPlaneSize"], e.Params["cloudPoolServerTypes"], e.Params["cloudPoolLocations"] = "1", "cx43", "fsn1"
	e.Params["cloudPoolMin"], e.Params["cloudPoolMax"], e.Params["cloudPoolIdleMinutes"] = "1", "4", "15"
}

func TestNew_SetsTheOperatorsEgressAddressWhereTheEnvironmentHoldsAnother(t *testing.T) {
	t.Setenv(robotcluster.EgressEnv, "203.0.113.9")

	robotclustertest.New(t, "sub_0b10c4d1e2f3", cloudOnly)

	assert.Equal(t, robotclustertest.Egress, os.Getenv(robotcluster.EgressEnv), "the address the operator reads as its own")
}

func TestBlock_HoldsTheKitsBlockGuardsOverAClusterOfOneWithNoDedicatedServer(t *testing.T) {
	e := robotclustertest.New(t, "sub_0b10c4d1e2f3", cloudOnly)
	manifest, err := os.ReadFile("testdata/cloud-only-manifest.yaml")
	require.NoError(t, err)
	m, err := contract.ParseManifest(manifest)
	require.NoError(t, err)
	snapshot, err := os.ReadFile("testdata/type-snapshot.json")
	require.NoError(t, err)
	types, err := contract.ParseTypeSnapshot(snapshot)
	require.NoError(t, err)
	observers, all := map[string]handler.Observer{}, e.Cluster.Observers()
	for _, r := range m.Block.Spec.Resources {
		observers[r.Name] = all[r.Name]
	}

	kittest.AssertBlock(t, e.Block(handler.Config{Resource: e.Cluster, Manifest: manifest, Observers: observers, Types: types,
		JWKSURL: "https://api.mitstack.test/.well-known/jwks.json"}))
}

func TestBlock_SettlesAClusterBoundToACockpitObservingItWithTheBindingsOfTheRequestItSent(t *testing.T) {
	e := robotclustertest.New(t, "sub_0b10c4d1e2f3", cloudOnly)
	manifest, err := os.ReadFile("testdata/cloud-only-manifest.yaml")
	require.NoError(t, err)
	settling := e.Block(handler.Config{Resource: e.Cluster, Manifest: manifest}).Config.Resource.(handler.OwnSecretsReporter)
	d := e.Desired()
	d.Bindings = map[string]map[string]string{"scaleway.cockpit": {"otlpTokenHeader": "X-TOKEN",
		"otlpMetricsEndpoint": "https://0f1e2d3c.metrics.cockpit.fr-par.scw.cloud/otlp/v1/metrics",
		"otlpLogsEndpoint":    "https://0f1e2d3c.logs.cockpit.fr-par.scw.cloud/otlp/v1/logs"}}
	d.RequirementTypes = map[string]string{"scaleway.cockpit": "scaleway.cockpit"}

	_, own, err := settling.EnsureResourcesOwning(context.Background(), d)

	require.NoError(t, err, "the harness reads a cluster that runs the bound Cockpit's Collector present only with the request's bindings")
	d.OwnSecrets = own
	obs, err := e.Cluster.Observe(context.Background(), d)
	require.NoError(t, err)
	assert.Equal(t, components.TelemetryOTLPEndpoint, obs.Outputs["otlpEndpoint"], "where a pod on the bound cluster pushes its telemetry")
}
