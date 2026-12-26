package controlplane_test

// A cluster that hosts the platform gives where its copies open their tunnels, and runs the guard's policy writer with
// the platform's origin and every range no tunnel reaches.

import (
	"strings"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestOutputs_GivesTheEgressGuardsAddressOnlyOnAClusterThatHostsThePlatform(t *testing.T) {
	for name, tc := range map[string]struct {
		opts []func(*harness)
		want bool
	}{
		"a cluster that hosts the platform": {[]func(*harness){hosting}, true},
		"a cluster that hosts none":         {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, tc.opts...)
			require.NoError(t, h.converge())

			outputs, _ := h.plane.Outputs(h.read())

			if !tc.want {
				assert.NotContains(t, outputs, controlplane.EgressGuardOutput, "a cluster that runs no guard")
				return
			}
			assert.Equal(t, "mitstack-egress-guard.mitstack-egress.svc.cluster.local:4750", outputs[controlplane.EgressGuardOutput])
		})
	}
}

func policyWriters(t *testing.T, h *harness) []map[string]any {
	t.Helper()
	var writers []map[string]any
	for _, d := range testutil.Kind(inlineManifests(t, builderConfiguration(t, h))["mitstack-node-report"], "Deployment") {
		if testutil.Field(t, d, "metadata", "name") == components.EgressPolicyWriter {
			writers = append(writers, d)
		}
	}
	return writers
}

func TestInstall_RunsTheGuardsPolicyWriterWithThePlatformsOriginAndThePodServiceNodeNetworkAndAPIEndpointRanges(t *testing.T) {
	h := newHarness(t, hosting)
	require.NoError(t, h.converge())

	writers := policyWriters(t, h)

	require.Len(t, writers, 1)
	env := testutil.ContainerEnv(t, testutil.Field(t, writers[0], "spec", "template", "spec", "containers", "0"))
	assert.Equal(t, platformURL, env["MITSTACK_PLATFORM_ORIGIN"])
	assert.Equal(t, []string{constants.DefaultIPv4PodCIDR, constants.DefaultIPv4ServiceCIDR, controlplane.NetworkIPRange,
		h.loadBalancer(controlplane.RoleAPI).PrivateIPs[h.network().ID] + "/32"}, strings.Split(env["EGRESS_DENY_FIXED"], ","))
}

func TestRelease_RunsAPolicyWriterInEachLocationOfTheControlPlaneOfWhichTheLeaseHolderAloneWrites(t *testing.T) {
	h := newHarness(t, hosting)
	require.NoError(t, h.converge())

	docs := testutil.Documents(t, testutil.Manifest(t, "mitstack-node-report", h.release().Components).Bytes)

	writer := testutil.Named(t, docs, "Deployment", components.EgressPolicyWriter)
	assert.Equal(t, 3, testutil.Field(t, writer, "spec", "replicas"))
	assert.Equal(t, []any{"/usr/local/bin/run-with-lease", "--lease", "mitstack-node/mitstack-egress-policy", "--", "egress-report", "follow"},
		testutil.Field(t, writer, "spec", "template", "spec", "containers", "0", "command"))
}

func TestInstall_RunsNoGuardPolicyWriterOnAClusterThatHostsNone(t *testing.T) {
	h := newHarness(t)
	require.NoError(t, h.converge())

	assert.Empty(t, policyWriters(t, h))
}
