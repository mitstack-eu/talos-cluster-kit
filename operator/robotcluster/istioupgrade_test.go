package robotcluster_test

// An Update carries a release on another Istio only while the oldest Istio the cluster runs is one minor release from it.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pinnedIstio is the Istio release the kit's components run and each Istio image they name.
func pinnedIstio(t *testing.T) (string, []components.Image) {
	t.Helper()
	var images []components.Image
	for _, m := range components.Default().Served {
		for _, name := range components.IstioRunners {
			if m.Name == name {
				found, err := m.Images()
				require.NoError(t, err, "the images of %s", name)
				images = append(images, found...)
			}
		}
	}
	require.NotEmpty(t, images, "the kit's components name Istio's images")
	version, _, _ := strings.Cut(images[0].Tag, "-")
	return version, images
}

// istioMinors is a patch release of the Istio minor release minors away from pinned.
func istioMinors(t *testing.T, pinned string, minors int) string {
	t.Helper()
	var major, minor int
	_, err := fmt.Sscanf(pinned, "%d.%d.", &major, &minor)
	require.NoError(t, err, "the pinned Istio %q names a release", pinned)
	return fmt.Sprintf("%d.%d.7", major, minor+minors)
}

// heldIstio is main's copy of each Istio component file, on the pinned Istio.
func heldIstio(t *testing.T, e *robotclustertest.Env, pinned string) map[string]string {
	t.Helper()
	held := map[string]string{}
	for _, name := range components.IstioRunners {
		path := rollout.ComponentFile(name)
		held[path] = e.GitHub.RepoFiles(e.Repo())[path]
		require.Contains(t, held[path], pinned+"-", "main holds %s on the pinned Istio", path)
	}
	return held
}

// plantIstio puts on main the Istio files of the release carried on version, as an earlier subscribe left them.
func plantIstio(e *robotclustertest.Env, held map[string]string, pinned, version string) {
	for path, content := range held {
		e.GitHub.Plant(e.Repo(), path, strings.ReplaceAll(content, ":"+pinned+"-", ":"+version+"-"))
	}
}

// istioListing is the image list of a node report on a cluster running each Istio image on the release version names
// for it, leaving out an image it names none for.
func istioListing(images []components.Image, pinned string, version func(components.Image) string) []map[string]any {
	listed := []map[string]any{}
	for _, image := range images {
		if v := version(image); v != "" {
			image.Tag = strings.Replace(image.Tag, pinned, v, 1)
			listed = append(listed, map[string]any{"image": image.Ref(), "digest": image.Digest})
		}
	}
	return listed
}

// The cases share one standing cluster, each planting on main the Istio files of the release it was carried before and
// sending the report of what the cluster runs.
func TestUpdate_CarriesAReleaseOnAnotherIstioOnlyOneMinorReleaseFromTheOldestIstioTheClusterRuns(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := standingCluster(t)
	held := heldIstio(t, e, pinned)
	runs := func(version func(components.Image) string) {
		e.Images = istioListing(images, pinned, version)
		e.Now = e.Now.Add(time.Minute)
		e.ReportNodes()
	}
	all := func(version string) func(components.Image) string {
		return func(components.Image) string { return version }
	}
	mainHolds := func(version string) bool {
		files := e.GitHub.RepoFiles(e.Repo())
		for path := range held {
			if !strings.Contains(files[path], ":"+version+"-") {
				return false
			}
		}
		return true
	}

	t.Run("WaitsAndCommitsNothingWhileTheNewestReportListsNoIstioImage", func(t *testing.T) {
		earlier := istioMinors(t, pinned, -1)
		plantIstio(e, held, pinned, earlier)
		runs(func(components.Image) string { return "" })
		landed := len(e.GitHub.Landed(e.Repo()))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe while the report lists no Istio image")

		assert.NotEqual(t, contract.Present, obs.State, "the observe while which Istio the cluster runs is unknown")
		assert.Contains(t, obs.StatusDetail, "lists none of Istio's images", "the observe names why the release waits")
		for _, image := range images {
			assert.Contains(t, obs.StatusDetail, image.Name, "the observe names each Istio image it looked for")
		}
		assert.False(t, obs.Redrive, "no subscribe is asked for, since only a new node report ends the wait")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
		assert.True(t, mainHolds(earlier), "main keeps the Istio the cluster was carried before")
	})

	t.Run("RefusesAReleaseTwoMinorReleasesAheadNamingBothIstioReleasesAndCommitsNothing", func(t *testing.T) {
		earlier := istioMinors(t, pinned, -2)
		plantIstio(e, held, pinned, earlier)
		runs(all(earlier))
		landed := len(e.GitHub.Landed(e.Repo()))

		obs := e.Observe()
		err := e.Ensure()

		assert.Contains(t, obs.StatusDetail, robotcluster.ClassIstioMinorJump, "the observe names the refusal")
		var refused *handler.Refused
		require.ErrorAs(t, err, &refused, "the subscribe on an Istio minor jump")
		assert.Equal(t, robotcluster.ClassIstioMinorJump, refused.Class)
		assert.Contains(t, refused.Detail, "Istio "+pinned, "the refusal names the Istio the release runs")
		assert.Contains(t, refused.Detail, "Istio "+earlier, "the refusal names the Istio the cluster runs")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
		assert.True(t, mainHolds(earlier), "main keeps the Istio the cluster runs")
	})

	t.Run("RefusesAReleaseWhileOneIstioComponentRunsTwoMinorReleasesBehindTheOthers", func(t *testing.T) {
		earlier, oldest := istioMinors(t, pinned, -1), istioMinors(t, pinned, -2)
		plantIstio(e, held, pinned, earlier)
		runs(func(image components.Image) string {
			if strings.HasSuffix(image.Name, "/ztunnel") {
				return oldest
			}
			return earlier
		})
		landed := len(e.GitHub.Landed(e.Repo()))

		err := e.Ensure()

		var refused *handler.Refused
		require.ErrorAs(t, err, &refused, "the subscribe while ztunnel runs two minor releases behind")
		assert.Equal(t, robotcluster.ClassIstioMinorJump, refused.Class)
		assert.Contains(t, refused.Detail, "Istio "+oldest, "the refusal names the oldest Istio the cluster runs")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
	})

	t.Run("WaitsAndCommitsNothingWhileTheNewestReportWasMadeBeforeTheNewestServer", func(t *testing.T) {
		earlier := istioMinors(t, pinned, -1)
		plantIstio(e, held, pinned, earlier)
		report := e.Report()
		report["images"] = istioListing(images, pinned, all(earlier))
		report["madeAt"] = newestCreated(e).Add(-time.Minute)
		for _, gw := range report["gateways"].([]map[string]any) {
			gw["probedAt"] = e.Now
		}
		e.Now = e.Now.Add(time.Minute)
		e.SendReport(report)
		landed := len(e.GitHub.Landed(e.Repo()))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on a report made before the newest server")

		assert.Contains(t, obs.StatusDetail, "no node report since its newest server", "the observe names why the release waits")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
		assert.True(t, mainHolds(earlier), "main keeps the Istio the cluster was carried before")
	})

	t.Run("WaitsAndCommitsNothingWhileTheNewestReportsImageListCannotBeRead", func(t *testing.T) {
		earlier := istioMinors(t, pinned, -1)
		plantIstio(e, held, pinned, earlier)
		report := e.Report()
		report["images"] = map[string]any{"read": "pods", "exitStatus": 1, "stderr": "pods is forbidden"}
		e.Now = e.Now.Add(time.Minute)
		e.SendReport(report)
		landed := len(e.GitHub.Landed(e.Repo()))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on a report whose image list failed")

		assert.Contains(t, obs.StatusDetail, "image list cannot be read", "the observe names why the release waits")
		assert.Contains(t, obs.StatusDetail, "pods is forbidden", "the observe names the failed read")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
		assert.True(t, mainHolds(earlier), "main keeps the Istio the cluster was carried before")
	})

	t.Run("CarriesAReleaseOneMinorReleaseAheadInOneCommit", func(t *testing.T) {
		earlier := istioMinors(t, pinned, -1)
		plantIstio(e, held, pinned, earlier)
		runs(all(earlier))
		landed := len(e.GitHub.Landed(e.Repo()))

		obs, err := e.Settle()

		require.NoError(t, err, "the subscribe one minor release ahead: %s", obs.StatusDetail)
		commits := e.GitHub.Landed(e.Repo())[landed:]
		require.NotEmpty(t, commits, "the release is committed")
		for path := range held {
			assert.Contains(t, commits[0], path, "the first commit carries %s", path)
		}
		assert.True(t, mainHolds(pinned), "main holds the release's Istio")
	})
}

// newestCreated is when the cluster's newest server was created.
func newestCreated(e *robotclustertest.Env) time.Time {
	var newest time.Time
	for _, r := range []controlplane.Role{controlplane.RoleGateway, controlplane.RoleNode, controlplane.RoleCloudWorker} {
		for _, s := range e.ByRole(r) {
			if s.Created.After(newest) {
				newest = s.Created
			}
		}
	}
	return newest
}

func TestUpdate_JudgesTheIstioMainHeldAtTheHeadItCarriesFromThoughMainMovesBeforeItReadsTheFiles(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := standingCluster(t)
	held := heldIstio(t, e, pinned)
	earlier := istioMinors(t, pinned, -2)
	plantIstio(e, held, pinned, earlier)
	e.Images = istioListing(images, pinned, func(components.Image) string { return earlier })
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	landed := len(e.GitHub.Landed(e.Repo()))
	e.GitHub.MoveMainOnRead(e.Repo(), held)

	err := e.Ensure()

	var refused *handler.Refused
	require.ErrorAs(t, err, &refused, "the subscribe judging the files of the head it read, on Istio %s", earlier)
	assert.Equal(t, robotcluster.ClassIstioMinorJump, refused.Class)
	assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
}

func TestUpdate_ReplacesAPoolWorkerLostOutsideMitstackBeforeItRefusesAReleaseTwoIstioMinorReleasesAhead(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := robotclustertest.New(t, cloudOnlySub, cloudOnly)
	_, err := e.Settle()
	require.NoError(t, err)
	earlier := istioMinors(t, pinned, -2)
	plantIstio(e, heldIstio(t, e, pinned), pinned, earlier)
	e.Images = istioListing(images, pinned, func(components.Image) string { return earlier })
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	gone := e.ByRole(controlplane.RoleCloudWorker)
	require.Len(t, gone, 1)
	landed := len(e.GitHub.Landed(e.Repo()))

	require.NoError(t, e.Cloud.DeleteServer(context.Background(), gone[0].ID), "the delete outside mitstack")
	_, err = e.Settle()

	var refused *handler.Refused
	require.ErrorAs(t, err, &refused, "the subscribe once no step is left")
	assert.Equal(t, robotcluster.ClassIstioMinorJump, refused.Class)
	back := e.ByRole(controlplane.RoleCloudWorker)
	require.Len(t, back, 1, "the pool's workers back at its minimum before the refusal")
	assert.NotEqual(t, gone[0].ID, back[0].ID, "the worker is a new server")
	assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
}
