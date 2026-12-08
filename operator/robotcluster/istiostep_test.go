package robotcluster

// A release's Istio is judged against the oldest Istio the cluster runs, and istiod against the release it carries.

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// istioAt is Istio's three images at version.
func istioAt(version string) []components.Image {
	digest := "sha256:" + strings.Repeat("ab", 32)
	var images []components.Image
	for _, name := range []string{"docker.io/istio/install-cni", "docker.io/istio/pilot", "docker.io/istio/ztunnel"} {
		images = append(images, components.Image{Name: name, Tag: version + "-distroless", Digest: digest})
	}
	return images
}

// listing is the report's image list of images beside an image no Istio component runs.
func listing(images ...components.Image) []report.ImageRef {
	digest := "sha256:" + strings.Repeat("cd", 32)
	refs := []report.ImageRef{{Image: "quay.io/cilium/cilium:v1.19.2@" + digest, Digest: digest}}
	for _, image := range images {
		refs = append(refs, report.ImageRef{Image: image.Ref(), Digest: image.Digest})
	}
	return refs
}

func TestJudgeIstio_RefusesTheReleaseOnIstio1321ForAClusterOn1307NamingBothAndTheKitReleaseOn1315ToTakeFirst(t *testing.T) {
	wait, err := judgeIstio(listing(istioAt("1.30.7")...), istioAt("1.32.1"))

	assert.Empty(t, wait)
	var refused *controlplane.Refusal
	require.ErrorAs(t, err, &refused, "the judgement of a jump over Istio 1.31")
	assert.Equal(t, ClassIstioMinorJump, refused.Class)
	assert.Contains(t, refused.Message, "Istio 1.32.1", "the refusal names the Istio the release runs")
	assert.Contains(t, refused.Message, "Istio 1.30.7", "the refusal names the Istio the cluster runs")
	assert.Contains(t, refused.Message, "talos-cluster-kit v0.186.0, on Istio 1.31.5", "the refusal names the kit release to take first")
}

func TestJudgeIstio_AllowsAnUpgradeOfOneMinorRelease(t *testing.T) {
	for _, step := range []struct{ running, release string }{{"1.30.7", "1.31.5"}, {"1.31.5", "1.32.1"}, {"1.32.1", "1.32.1"}} {
		t.Run(step.running+"-to-"+step.release, func(t *testing.T) {
			wait, err := judgeIstio(listing(istioAt(step.running)...), istioAt(step.release))

			require.NoError(t, err)
			assert.Empty(t, wait)
		})
	}
}

func TestJudgeIstio_RefusesWhileZtunnelRunsAnIstioTwoMinorReleasesBehindTheRelease(t *testing.T) {
	running := slices.Concat(istioAt("1.31.5")[:2], istioAt("1.30.7")[2:])

	_, err := judgeIstio(listing(running...), istioAt("1.32.1"))

	var refused *controlplane.Refusal
	require.ErrorAs(t, err, &refused, "the judgement of istiod on 1.31.5 beside ztunnel on 1.30.7")
	assert.Equal(t, ClassIstioMinorJump, refused.Class)
	assert.Contains(t, refused.Message, "Istio 1.30.7", "the refusal names the oldest Istio the cluster runs")
	assert.Contains(t, refused.Message, "docker.io/istio/ztunnel", "the refusal names the image that runs it")
}

func TestJudgeIstio_WaitsNamingTheImageWhoseTagNamesNoIstioRelease(t *testing.T) {
	running := istioAt("1.31.5")
	running[2].Tag = "latest-distroless"

	wait, err := judgeIstio(listing(running...), istioAt("1.32.1"))

	require.NoError(t, err, "a tag naming no release is no refusal")
	assert.Contains(t, wait, "docker.io/istio/ztunnel:latest-distroless", "the wait names the image")
	assert.Contains(t, wait, "names no Istio release")
}

func TestIstiodReady_ReadsIstiodReadyOnlyFromAReportMadeSinceTheCommitShowingItsReleaseImageSyncedHealthyAndSucceeded(t *testing.T) {
	committed := time.Date(2026, 12, 3, 17, 38, 0, 0, time.UTC)
	release, earlier := istioAt("1.32.1")[1:2], istioAt("1.31.5")[1:2]
	ready := map[string]any{"name": "component-istiod", "health": "Healthy", "sync": "Synced", "operation": map[string]any{"phase": "Succeeded"}}
	with := func(changes map[string]any) map[string]any {
		app := maps.Clone(ready)
		maps.Copy(app, changes)
		return app
	}
	cases := []struct {
		name   string
		at     time.Time
		images any
		apps   []map[string]any
		wait   string
	}{
		{"a report made after the commit listing istiod on the release's image, Synced, Healthy and Succeeded reads ready",
			committed.Add(time.Minute), listing(release...), []map[string]any{ready}, ""},
		{"a report made before the commit waits naming when the commit was made",
			committed.Add(-time.Minute), listing(release...), []map[string]any{ready}, "2026-12-03T17:38:00Z"},
		{"a report made at the commit's own second waits, since it may predate the commit",
			committed, listing(release...), []map[string]any{ready}, "2026-12-03T17:38:00Z"},
		{"a report listing istiod on the Istio the cluster ran before waits naming that image",
			committed.Add(time.Minute), listing(earlier...), []map[string]any{ready}, "docker.io/istio/pilot:1.31.5-distroless"},
		{"a report listing istiod on both releases while component-istiod reads Progressing, as during its rollout, waits naming its health",
			committed.Add(time.Minute), listing(slices.Concat(release, earlier)...), []map[string]any{with(map[string]any{"health": "Progressing"})}, "Progressing"},
		{"a report listing an evicted pod's earlier istiod beside the release's, with component-istiod Healthy, reads ready",
			committed.Add(time.Minute), listing(slices.Concat(release, earlier)...), []map[string]any{ready}, ""},
		{"a report listing no istiod image waits naming the image it looked for",
			committed.Add(time.Minute), listing(), []map[string]any{ready}, "docker.io/istio/pilot"},
		{"a report whose image list failed waits naming the failed read",
			committed.Add(time.Minute), map[string]any{"read": "pods", "exitStatus": 1, "stderr": "pods is forbidden"}, []map[string]any{ready}, "pods is forbidden"},
		{"a report listing no Application component-istiod waits naming it",
			committed.Add(time.Minute), listing(release...), nil, "component-istiod"},
		{"an Application component-istiod reading OutOfSync waits naming its sync",
			committed.Add(time.Minute), listing(release...), []map[string]any{with(map[string]any{"sync": "OutOfSync"})}, "OutOfSync"},
		{"an Application component-istiod reading Progressing waits naming its health",
			committed.Add(time.Minute), listing(release...), []map[string]any{with(map[string]any{"health": "Progressing"})}, "Progressing"},
		{"an Application component-istiod whose last sync failed waits naming the phase",
			committed.Add(time.Minute), listing(release...), []map[string]any{with(map[string]any{"operation": map[string]any{"phase": "Failed", "message": "one or more objects failed to apply"}})}, "Failed"},
		{"an Application component-istiod never synced waits saying so",
			committed.Add(time.Minute), listing(release...), []map[string]any{with(map[string]any{"operation": nil})}, "no sync"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"images": tc.images, "argocd": map[string]any{"applications": tc.apps}})
			require.NoError(t, err)

			wait := istiodReady(report.Read{Body: body, At: tc.at}, release, committed)

			if tc.wait == "" {
				assert.Empty(t, wait, "istiod read ready")
				return
			}
			assert.Contains(t, wait, tc.wait, "the wait names what keeps istiod from reading ready")
			assert.Contains(t, wait, "istiod", "the wait names istiod")
		})
	}
}

func TestJudgeIstio_WaitsNamingEachIstioImageWhileTheReportListsNone(t *testing.T) {
	wait, err := judgeIstio(listing(), istioAt("1.32.1"))

	require.NoError(t, err)
	assert.Contains(t, wait, "lists none of the Istio images")
	for _, image := range istioAt("1.32.1") {
		assert.Contains(t, wait, image.Name, "the wait names each image it looked for")
	}
}
