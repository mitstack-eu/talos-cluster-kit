package robotcluster_test

// An upgrade that changes the cluster's Cloud workers commits the labeller naming each node with its location.

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/topology"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const labellerFile = "components/mitstack-node-topology/manifest.yaml"

var labellerCronJob = testutil.ObjectRef{Group: "batch", Kind: "CronJob", Namespace: topology.Namespace, Name: "mitstack-node-topology"}

// labelled is each node the labeller Argo CD runs names, with its location.
func labelled(e *robotclustertest.Env) []string {
	e.T.Helper()
	container := testutil.Field(e.T, e.Argo.Object(labellerCronJob), "spec", "jobTemplate", "spec", "template", "spec", "containers", "0")
	return strings.Fields(testutil.ContainerEnv(e.T, container)["TOPOLOGY_NODES"])
}

// withCloudPool sets the request's Cloud pool to size workers of types over locations.
func withCloudPool(types, locations string, size int) robotclustertest.Option {
	return func(e *robotclustertest.Env) {
		e.Params["cloudPoolServerTypes"], e.Params["cloudPoolLocations"] = types, locations
		e.Params["cloudPoolMin"], e.Params["cloudPoolMax"] = fmt.Sprint(size), fmt.Sprint(size)
	}
}

func cloudWorkers(e *robotclustertest.Env) []controlplane.Server {
	return e.ByRole(controlplane.RoleCloudWorker)
}

// relabelGateways labels each gateway as built from list, as a gateway an earlier release built.
func relabelGateways(e *robotclustertest.Env, list string) {
	e.T.Helper()
	for _, gw := range e.ByRole(controlplane.RoleGateway) {
		labels := maps.Clone(gw.Labels)
		labels[controlplane.KeyGatewayList] = list
		require.NoError(e.T, e.Cloud.SetServerLabels(e.T.Context(), gw.ID, labels))
	}
}

// carriedInOne drives an upgrade that lands one commit and settles, and returns the paths that commit changed.
func carriedInOne(e *robotclustertest.Env) []string {
	e.T.Helper()
	c := carriedCommit(e)
	return slices.Sorted(slices.Values(slices.Concat(c.Written, c.TakenOut)))
}

func TestUpgrade_ThatGrowsTheCloudPoolCommitsIstiodsSpreadAndTheLabellerNamingTheNewWorkerWithItsLocation(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	nodes := labelled(e)
	withCloudPool("cpx32", "nbg1", 1)(e)

	written := carriedInOne(e)

	require.Len(t, cloudWorkers(e), 1, "the Cloud pool's workers")
	assert.Equal(t, []string{"components/istiod/manifest.yaml", labellerFile}, written,
		"what the commit after the pool step wrote, istiod spreading over the second node that may take it")
	assert.Equal(t, append(nodes, cloudWorkers(e)[0].Name+"=nbg1"), labelled(e), "the nodes the cluster's labeller names once the upgrade settled")
}

// The file written back stands in for a cluster that gained its worker while its labeller named the Cloud nodes alone.
func TestUpgrade_OfAClusterThatAlreadyRunsACloudWorkerCommitsTheLabellerNamingItWithItsLocation(t *testing.T) {
	t.Parallel()
	e := subscribedOnHel1(t)
	nodes := labelled(e)
	before := e.GitHub.RepoFiles(e.Repo())[labellerFile]
	withCloudPool("cpx32", "fsn1", 1)(e)
	e.Driven("upgrade")
	e.GitHub.Plant(e.Repo(), labellerFile, before)
	relabelGateways(e, "an-earlier-list")
	e.Progress()
	require.Equal(t, nodes, labelled(e), "the nodes the cluster's labeller named before the upgrade")

	written := carriedInOne(e)

	require.Len(t, cloudWorkers(e), 1, "the Cloud pool's workers")
	assert.Equal(t, []string{labellerFile}, written, "what the upgrade's commit wrote")
	assert.Equal(t, append(nodes, cloudWorkers(e)[0].Name+"=fsn1"), labelled(e), "the nodes the cluster's labeller names once the upgrade settled")
}
