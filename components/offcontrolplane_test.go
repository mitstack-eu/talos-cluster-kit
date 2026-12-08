package components_test

// KeepOffControlPlane takes the control-plane toleration out of every Argo CD and istiod pod, once per manifest, and leaves the rest of the set.

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestKeepOffControlPlane_TakesTheTolerationOutOfEveryArgoCDAndIstiodPodAndRefusesASetItCannotEdit(t *testing.T) {
	built := components.Default()
	kept, err := built.KeepOffControlPlane()
	require.NoError(t, err)

	for _, name := range []string{"argocd", "istiod"} {
		templates := podTemplates(t, testutil.Manifest(t, name, kept.Served))
		require.NotEmpty(t, templates, "the %s manifest's workloads", name)
		for workload, template := range templates {
			assert.False(t, testutil.ToleratesControlPlane(testutil.Field(t, template, "spec")), "%s still runs on the control-plane nodes", workload)
		}
	}
	argoCD := podTemplates(t, testutil.Manifest(t, "argocd", kept.Served))["argocd/argocd-server"]
	assert.NotContains(t, testutil.Field(t, argoCD, "spec"), "tolerations", "a pod left with no toleration carries no empty list")
	istiod := podTemplates(t, testutil.Manifest(t, "istiod", kept.Served))["istio-system/istiod"]
	assert.Len(t, testutil.Field(t, istiod, "spec", "tolerations"), 1, "istiod keeps the chart's toleration of a node whose mesh agent is not ready")
	assert.Equal(t, testutil.Manifest(t, "cilium", built.Served), testutil.Manifest(t, "cilium", kept.Served), "a manifest of neither")

	_, err = kept.KeepOffControlPlane()
	assert.ErrorContains(t, err, "no pod of the argocd manifest tolerates the control-plane taint", "a set already kept off")
	noIstiod := components.Set{Served: slices.DeleteFunc(slices.Clone(built.Served), func(m components.Manifest) bool { return m.Name == "istiod" })}
	_, err = noIstiod.KeepOffControlPlane()
	assert.ErrorContains(t, err, "the set serves no istiod manifest", "a set without istiod")
}

func TestKeepOffControlPlane_EditsTheSameManifestsOnceSoEveryReleaseAfterTheFirstReadsNoYAML(t *testing.T) {
	built := components.Default()
	first, err := built.KeepOffControlPlane()
	require.NoError(t, err)

	var again components.Set
	allocations := testing.AllocsPerRun(5, func() {
		again, err = built.KeepOffControlPlane()
	})
	require.NoError(t, err)
	assert.Equal(t, testutil.Manifest(t, "argocd", first.Served), testutil.Manifest(t, "argocd", again.Served), "the edited Argo CD manifest")
	assert.Equal(t, testutil.Manifest(t, "istiod", first.Served), testutil.Manifest(t, "istiod", again.Served), "the edited istiod manifest")
	assert.LessOrEqual(t, allocations, 10.0, "allocations of a second edit of the same set, which decoding the Argo CD manifest alone runs into the hundreds of thousands")
}
