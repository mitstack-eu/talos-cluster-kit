package components_test

// SecretReadersOnControlPlane runs each reader of every namespace's Secrets on the control plane, once per manifest, and refuses a set it cannot edit.

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestSecretReadersOnControlPlane_PlacesEachReaderOnTheControlPlaneOnceAndLeavesEveryOtherPod(t *testing.T) {
	built := components.Default()
	kept, err := built.KeepOffControlPlane()
	require.NoError(t, err)

	placed, err := kept.SecretReadersOnControlPlane()
	require.NoError(t, err)

	readers := []string{"argocd/argocd-application-controller", "cnpg-system/cloudnative-pg", "istio-system/istiod"}
	for _, name := range []string{"argocd", "cloudnative-pg", "istiod"} {
		before := testutil.Workloads(t, testutil.Documents(t, testutil.Manifest(t, name, kept.Served).Bytes))
		for i, w := range testutil.Workloads(t, testutil.Documents(t, testutil.Manifest(t, name, placed.Served).Bytes)) {
			if !slices.Contains(readers, w.Namespace+"/"+w.Name) {
				assert.Equal(t, before[i], w, "%s, which reads no Secret of every namespace", w)
				continue
			}
			assert.True(t, testutil.RunsOnControlPlane(w.Spec()), "%s selects the control-plane nodes and tolerates their taint", w)
		}
	}
	assert.Equal(t, testutil.Manifest(t, "cilium", kept.Served), testutil.Manifest(t, "cilium", placed.Served), "a manifest with no reader")

	again, err := built.SecretReadersOnControlPlane()
	require.NoError(t, err)
	istiod := testutil.Workloads(t, testutil.Kind(testutil.Documents(t, testutil.Manifest(t, "istiod", again.Served).Bytes), "Deployment"))
	require.Len(t, istiod, 1, "istiod's Deployment")
	tolerating := slices.DeleteFunc(slices.Clone(testutil.ListOf(istiod[0].Spec()["tolerations"])), func(toleration any) bool {
		return testutil.Field(t, toleration, "key") != components.ControlPlaneLabel
	})
	assert.Len(t, tolerating, 1, "istiod as the chart renders it already tolerates the taint, so it gains no second toleration")
}

func TestSecretReadersOnControlPlane_StopsTheCloudNativePGOperatorsOldPodBeforeItsNewOneNeedsAControlPlaneNode(t *testing.T) {
	for _, tc := range []struct {
		name         string
		controlPlane []string
	}{
		{"a control plane in one zone, which a pod spread by zone before keeps the new pod out of", []string{"fsn1"}},
		{"a control plane in three zones", []string{"fsn1", "nbg1", "hel1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			placed, err := components.Default().SecretReadersOnControlPlane()
			require.NoError(t, err)

			spread, err := placed.ControllersAcrossZones([]string{"fsn1", "nbg1", "hel1"}, tc.controlPlane)

			require.NoError(t, err)
			operator := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "cloudnative-pg", spread.Served).Bytes), "Deployment", "cloudnative-pg")
			assert.Equal(t, oneAtATime, testutil.Field(t, operator, "spec", "strategy"), "the update strategy of the operator on control-plane nodes in %v", tc.controlPlane)
			for _, r := range []struct{ manifest, kind, name, rollout string }{{"istiod", "Deployment", "istiod", "strategy"}, {"argocd", "StatefulSet", "argocd-application-controller", "updateStrategy"}} {
				assert.Equal(t, testutil.Field(t, testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, r.manifest, components.Default().Served).Bytes), r.kind, r.name), "spec", r.rollout), testutil.Field(t, testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, r.manifest, spread.Served).Bytes), r.kind, r.name), "spec", r.rollout), "%s, another reader, keeps its chart's rollout", r.name)
			}
		})
	}
}

func TestSecretReadersOnControlPlane_EditsTheSameManifestsOnceSoEveryReleaseAfterTheFirstReadsNoYAML(t *testing.T) {
	built := components.Default()
	first, err := built.SecretReadersOnControlPlane()
	require.NoError(t, err)

	var again components.Set
	allocations := testing.AllocsPerRun(5, func() {
		again, err = built.SecretReadersOnControlPlane()
	})
	require.NoError(t, err)
	assert.Equal(t, first.Served, again.Served, "the edited manifests")
	assert.LessOrEqual(t, allocations, 10.0, "allocations of a second edit of the same set, which decoding the Argo CD manifest alone runs into the hundreds of thousands")
}

func TestSecretReadersOnControlPlane_RefusesASetWithoutAReaderOrWhoseReaderItCannotPlace(t *testing.T) {
	withIstiod := func(yaml string) components.Set {
		set := components.Default()
		served := slices.Clone(set.Served)
		i := slices.IndexFunc(served, func(m components.Manifest) bool { return m.Name == "istiod" })
		served[i].Bytes = []byte(yaml)
		set.Served = served
		return set
	}
	for _, tc := range []struct {
		name string
		set  components.Set
		want string
	}{
		{"a set without istiod", components.Set{Served: slices.DeleteFunc(slices.Clone(components.Default().Served), func(m components.Manifest) bool { return m.Name == "istiod" })},
			"the set serves no istiod manifest to run the Deployment istiod on the control plane"},
		{"an istiod manifest without its Deployment", withIstiod("kind: Service\nmetadata:\n  name: istiod\n"),
			"the istiod manifest: it holds no Deployment istiod"},
		{"an istiod Deployment without a pod template", withIstiod("kind: Deployment\nmetadata:\n  name: istiod\nspec: {}\n"),
			"the istiod manifest: the Deployment istiod: it holds no pod template"},
		{"an istiod Deployment whose tolerations are no list", withIstiod("kind: Deployment\nmetadata:\n  name: istiod\nspec:\n  template:\n    spec:\n      tolerations: none\n"),
			"the istiod manifest: the Deployment istiod: its tolerations are no list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.set.SecretReadersOnControlPlane()

			assert.ErrorContains(t, err, tc.want, "the refusal")
		})
	}
}
