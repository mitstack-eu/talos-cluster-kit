package robotcluster_test

// A hosting cluster's guard lets in the copies of the namespaces block-kit labels guard-only, by the label block-kit names.

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// guardOnlySelectors is each endpoint selector of the guard's flows that names block-kit's guard-only namespace label.
func guardOnlySelectors(t *testing.T, flows []map[string]any) []any {
	t.Helper()
	key := "k8s:io.cilium.k8s.namespace.labels." + egressnames.GuardOnlyNamespaceLabel
	var selectors []any
	for _, policy := range flows {
		for _, spec := range testutil.ListOf(policy["specs"]) {
			labels, _ := testutil.Field(t, spec, "endpointSelector", "matchLabels").(map[string]any)
			if value, ok := labels[key]; ok {
				selectors = append(selectors, value)
			}
		}
	}
	return selectors
}

func TestHosting_TheServedGuardFlowsSelectBlockKitsGuardOnlyNamespaceLabel(t *testing.T) {
	e := hostingOnHel1(t)

	var flows []map[string]any
	for _, doc := range testutil.Kind(servedHosting(t, e), "KubeInlineManifestConfig") {
		if testutil.ManifestName(doc["name"].(string)) == components.EgressGuardFlowsName {
			flows = testutil.Documents(t, []byte(doc["manifest"].(string)))
		}
	}

	require.NotEmpty(t, flows, "the served hosting set holds the guard's flows")
	assert.Equal(t, []any{egressnames.GuardOnlyNamespaceValue}, guardOnlySelectors(t, flows))
}

func TestHosting_EveryReleaseCarriesGuardFlowsSelectingBlockKitsGuardOnlyNamespaceLabel(t *testing.T) {
	e := hostingOnHel1(t)
	p, err := e.Cluster.PlaneFor(e.Cloud, e.Desired())
	require.NoError(t, err, "the subscription's plane")
	st, err := p.Read(context.Background())
	require.NoError(t, err, "the subscription's resources")
	ca, err := gateway.NewCA(e.Now, time.Hour, []netip.Addr{netip.MustParseAddr(controlplane.GatewayAddress)})
	require.NoError(t, err, "a gateway CA")
	p.GatewayCA = &ca

	release, err := robotcluster.ReleaseFor(p, st, true, clusterrepo.For(robotclustertest.Owner, robotclustertest.App))

	require.NoError(t, err, "the release")
	flows := testutil.Documents(t, testutil.Manifest(t, components.EgressGuardFlowsName, release.Components).Bytes)
	assert.Equal(t, []any{egressnames.GuardOnlyNamespaceValue}, guardOnlySelectors(t, flows))
}
