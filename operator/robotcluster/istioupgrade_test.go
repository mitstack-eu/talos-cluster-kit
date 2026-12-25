package robotcluster_test

// An Update carries a release on another Istio only one minor release from the oldest Istio the cluster runs, istiod first.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/report"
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
		reportAMinuteOn(e)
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
		assert.Contains(t, obs.StatusDetail, "lists none of the Istio images", "the observe names why the release waits")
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
		refused := refusedAs(t, err, robotcluster.ClassIstioMinorJump)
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

		assert.Contains(t, refusedAs(t, err, robotcluster.ClassIstioMinorJump).Detail, "Istio "+oldest, "the refusal names the oldest Istio the cluster runs")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
	})

	t.Run("WaitsAndCommitsNothingWhileTheNewestReportWasMadeBeforeTheNewestServer", func(t *testing.T) {
		earlier := istioMinors(t, pinned, -1)
		plantIstio(e, held, pinned, earlier)
		report := e.Report()
		report["images"] = istioListing(images, pinned, all(earlier))
		sendReportMadeAt(e, report, newestCreated(e).Add(-time.Minute))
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
		sendAMinuteOn(e, report)
		landed := len(e.GitHub.Landed(e.Repo()))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on a report whose image list failed")

		assert.Contains(t, obs.StatusDetail, "image list cannot be read", "the observe names why the release waits")
		assert.Contains(t, obs.StatusDetail, "pods is forbidden", "the observe names the failed read")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
		assert.True(t, mainHolds(earlier), "main keeps the Istio the cluster was carried before")
	})
}

// istiodOn is the Istio release a cluster runs each image on while istiod runs istiod's and every other image runs rest.
func istiodOn(istiod, rest string) func(components.Image) string {
	return func(image components.Image) string {
		if strings.HasSuffix(image.Name, "/pilot") {
			return istiod
		}
		return rest
	}
}

// runsOn is whether main holds the file at path on Istio version.
func runsOn(e *robotclustertest.Env, path, version string) bool {
	return strings.Contains(e.GitHub.RepoFiles(e.Repo())[path], ":"+version+"-")
}

// The cases run in order on one cluster moving Istio one minor release, from its first subscribe to the commit of the
// node agents.
func TestUpdate_CommitsIstiodAndHoldsZtunnelAndIstioCNIUntilANewerReportShowsIstiodReadyOnTheRelease(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := standingCluster(t)
	held := heldIstio(t, e, pinned)
	earlier := istioMinors(t, pinned, -1)
	istiod, ztunnel, cni := rollout.ComponentFile("istiod"), rollout.ComponentFile("ztunnel"), rollout.ComponentFile("istio-cni")
	other := rollout.ComponentFile("cilium")
	require.NotEmpty(t, e.GitHub.RepoFiles(e.Repo())[other], "main holds %s", other)
	plantIstio(e, held, pinned, earlier)
	e.GitHub.Plant(e.Repo(), other, e.GitHub.RepoFiles(e.Repo())[other]+"\n# an earlier release\n")
	e.Images = istioListing(images, pinned, func(components.Image) string { return earlier })
	reportAMinuteOn(e)
	before := e.GitHub.Head(e.Repo())

	t.Run("TheFirstCommitCarriesIstiodAndEveryOtherChangedFileAndHoldsZtunnelAndIstioCNIWithAWaitNamingIstiod", func(t *testing.T) {
		landed := len(e.GitHub.Landed(e.Repo()))

		e.EnsureOrWait("the subscribe moving Istio one minor release")
		obs := e.Observe()

		commits := e.GitHub.Landed(e.Repo())[landed:]
		require.Len(t, commits, 1, "the subscribe commits once")
		assert.Contains(t, commits[0], istiod, "the commit carries istiod")
		assert.Contains(t, commits[0], other, "the commit carries every other changed file")
		assert.NotContains(t, commits[0], ztunnel, "the commit holds ztunnel back")
		assert.NotContains(t, commits[0], cni, "the commit holds istio-cni back")
		assert.True(t, runsOn(e, istiod, pinned), "main holds istiod on the release's Istio")
		assert.True(t, runsOn(e, ztunnel, earlier) && runsOn(e, cni, earlier), "main keeps the node agents on the Istio the cluster runs")
		assert.Contains(t, obs.StatusDetail, "istiod", "the observe names the wait on istiod")
		assert.False(t, obs.Redrive, "no subscribe is asked for, since only a node report showing istiod ready ends the wait")
	})

	t.Run("WaitsWhileTheNewestReportWasMadeBeforeTheIstiodCommit", func(t *testing.T) {
		report := e.Report()
		report["images"] = istioListing(images, pinned, istiodOn(pinned, earlier))
		sendReportMadeAt(e, report, e.Now.Add(-time.Minute))
		landed := len(e.GitHub.Landed(e.Repo()))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on a report made before the istiod commit")

		assert.Contains(t, obs.StatusDetail, "istiod", "the observe names the wait on istiod")
		assert.Contains(t, obs.StatusDetail, "before", "the observe names the report as older than the commit")
		assert.False(t, obs.Redrive, "no subscribe is asked for")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
		assert.True(t, runsOn(e, ztunnel, earlier) && runsOn(e, cni, earlier), "main keeps the node agents on the Istio the cluster runs")
	})

	t.Run("WaitsWhileComponentIstiodReadsHealthyOnTheRevisionBeforeTheIstiodCommit", func(t *testing.T) {
		e.Images = istioListing(images, pinned, istiodOn(pinned, earlier))
		e.AppRevision = map[string]string{"component-istiod": before}
		defer func() { e.AppRevision = nil }()
		passAMinute(e)
		landed := len(e.GitHub.Landed(e.Repo()))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on a report whose component-istiod synced the revision before the istiod commit")

		assert.Contains(t, obs.StatusDetail, "component-istiod", "the observe names istiod's Application")
		assert.Contains(t, obs.StatusDetail, before, "the observe names the revision istiod's Application synced")
		assert.False(t, obs.Redrive, "no subscribe is asked for")
		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
		assert.True(t, runsOn(e, ztunnel, earlier) && runsOn(e, cni, earlier), "main keeps the node agents on the Istio the cluster runs")
	})

	t.Run("KeepsZtunnelAndIstioCNIHeldThroughSeveralReportsWhileComponentIstiodReadsProgressing", func(t *testing.T) {
		e.Images = istioListing(images, pinned, istiodOn(pinned, earlier))
		e.AppHealth = map[string]string{"component-istiod": "Progressing"}
		landed := len(e.GitHub.Landed(e.Repo()))

		subscribeAMinute(e, 3, "the subscribe while istiod reads Progressing")
		obs := e.Observe()

		assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
		assert.True(t, runsOn(e, ztunnel, earlier) && runsOn(e, cni, earlier), "main keeps the node agents on the Istio the cluster runs")
		assert.Contains(t, obs.StatusDetail, "component-istiod", "the observe names istiod's Application")
		assert.Contains(t, obs.StatusDetail, "Progressing", "the observe names its health")
	})

	t.Run("CommitsZtunnelAndIstioCNIOnceANewerReportShowsIstiodReadyOnTheRelease", func(t *testing.T) {
		e.AppHealth = nil
		passAMinute(e)
		landed := len(e.GitHub.Landed(e.Repo()))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe once istiod reads ready")

		assert.True(t, obs.Redrive, "the observe asks for the subscribe that commits the node agents")
		commits := e.GitHub.Landed(e.Repo())[landed:]
		require.NotEmpty(t, commits, "the node agents are committed")
		assert.Contains(t, commits[0], ztunnel, "the commit carries ztunnel")
		assert.Contains(t, commits[0], cni, "the commit carries istio-cni")
		assert.True(t, runsOn(e, ztunnel, pinned) && runsOn(e, cni, pinned), "main holds the node agents on the release's Istio")
	})
}

// The cases run in order on one cluster whose main moves on from the revision istiod's Application synced, ending with
// the commit of the node agents.
func TestUpdate_TakesIstiodReadyOnARevisionThatDiffersFromMainOnlyByTheRequestForANodeReport(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := standingCluster(t)
	earlier := istioMinors(t, pinned, -1)
	ztunnel, cni := rollout.ComponentFile("ztunnel"), rollout.ComponentFile("istio-cni")
	const app, added, content = "apps/app.yaml", "apps/added.yaml", "kind: ConfigMap\n"
	plant := func(path, content string) { e.GitHub.Plant(e.Repo(), path, content) }
	plantIstio(e, heldIstio(t, e, pinned), pinned, earlier)
	plant(app, content)
	e.Images = istioListing(images, pinned, func(components.Image) string { return earlier })
	reportAMinuteOn(e)
	e.EnsureOrWait("the subscribe that commits istiod")
	assert.Equal(t, []string{"component-istiod"}, slices.Collect(maps.Keys(e.AwaitedApplications())), "the Applications the request beside istiod waits on while the node agents wait")
	synced, asked := e.GitHub.Head(e.Repo()), e.GitHub.RepoFiles(e.Repo())[report.AskFile]
	e.Images = istioListing(images, pinned, istiodOn(pinned, earlier))
	plant(report.AskFile, asked+"# a later request\n")

	for _, tc := range []struct {
		name, revision string
		moves, back    func()
		says           string
	}{
		{"WaitsWhileMainHoldsAnotherFileBesides", synced, func() { plant(added, content) }, func() { e.GitHub.RemoveFile(e.Repo(), added) }, ""},
		{"WaitsWhileMainChangedAnotherFileBesides", synced, func() { plant(app, "kind: Secret\n") }, func() { plant(app, content) }, ""},
		{"WaitsWhileMainLacksAnotherFileBesides", synced, func() { e.GitHub.RemoveFile(e.Repo(), app) }, func() { plant(app, content) }, ""},
		{"WaitsWhileGitHubKnowsNoSuchRevision", strings.Repeat("a", 40), func() {}, func() {}, "cannot be compared"},
		{"WaitsWhileTheRevisionIsNoFullCommitID", "main", func() {}, func() {}, "cannot be compared"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.moves()
			defer tc.back()
			e.AppRevision = map[string]string{"component-istiod": tc.revision}
			passAMinute(e)
			landed := len(e.GitHub.Landed(e.Repo()))

			obs := e.Observe()
			e.EnsureOrWait("the subscribe while istiod synced " + tc.revision)

			assert.Contains(t, obs.StatusDetail, "component-istiod last synced revision "+strconv.Quote(tc.revision), "the observe names the wait")
			assert.Contains(t, obs.StatusDetail, tc.says, "the observe says why it cannot tell the two revisions apart")
			assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
			assert.True(t, runsOn(e, ztunnel, earlier) && runsOn(e, cni, earlier), "main keeps the node agents on the Istio the cluster runs")
		})
	}

	t.Run("SaysOnAReportMadeBeforeMainMovedThatTheRevisionCannotBeCompared", func(t *testing.T) {
		e.AppRevision = map[string]string{"component-istiod": strings.Repeat("a", 40)}
		passAMinute(e)
		e.Now = e.Now.Add(time.Minute)
		plant(report.AskFile, asked+"# one more request\n")

		obs := e.Observe()

		assert.Contains(t, obs.StatusDetail, "at or before the time", "the observe names the report's age")
		assert.Contains(t, obs.StatusDetail, "cannot be compared", "the observe says why the request may be what made the report too old")
	})

	t.Run("CommitsTheNodeAgentsOnAReportMadeBeforeTheRequestThatMovedMain", func(t *testing.T) {
		e.AppRevision = map[string]string{"component-istiod": synced}
		passAMinute(e)
		e.Now = e.Now.Add(time.Minute)
		plant(report.AskFile, asked+"# the latest request\n")

		obs := e.Observe()
		e.EnsureOrWait("the subscribe once istiod reads ready")

		assert.True(t, obs.Redrive, "the observe asks for the subscribe that commits the node agents: %s", obs.StatusDetail)
		assert.True(t, runsOn(e, ztunnel, pinned) && runsOn(e, cni, pinned), "main holds the node agents on the release's Istio")
		assert.Subset(t, slices.Collect(maps.Keys(e.AwaitedApplications())), []string{"component-cilium", "component-istiod", "component-istio-cni", "component-ztunnel"},
			"the Applications the request beside the node agents waits on")
	})
}

func TestUpdate_CommitsAReleaseMovingOnlyZtunnelInOneCommitWhileIstiodRunsTheReleaseReady(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := standingCluster(t)
	earlier := istioMinors(t, pinned, -1)
	ztunnel := rollout.ComponentFile("ztunnel")
	plantIstio(e, map[string]string{ztunnel: heldIstio(t, e, pinned)[ztunnel]}, pinned, earlier)
	e.Images = istioListing(images, pinned, func(image components.Image) string {
		if strings.HasSuffix(image.Name, "/ztunnel") {
			return earlier
		}
		return pinned
	})
	reportAMinuteOn(e)
	landed := len(e.GitHub.Landed(e.Repo()))

	e.EnsureOrWait("the subscribe moving ztunnel alone")

	commits := e.GitHub.Landed(e.Repo())[landed:]
	require.Len(t, commits, 1, "the subscribe commits once")
	assert.Equal(t, []string{ztunnel}, commits[0], "the one commit carries ztunnel")
	assert.True(t, runsOn(e, ztunnel, pinned), "main holds ztunnel on the release's Istio")
}

func TestUpdate_CommitsAReleaseThatMovesNoIstioImageInOneCommit(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	other := rollout.ComponentFile("cilium")
	stated := e.GitHub.RepoFiles(e.Repo())[other]
	require.NotEmpty(t, stated, "main holds %s", other)
	e.GitHub.Plant(e.Repo(), other, stated+"\n# an earlier release\n")
	reportAMinuteOn(e)
	landed := len(e.GitHub.Landed(e.Repo()))

	e.EnsureOrWait("the subscribe moving no Istio image")

	commits := e.GitHub.Landed(e.Repo())[landed:]
	require.Len(t, commits, 1, "the subscribe commits once")
	assert.Equal(t, []string{other}, commits[0], "the one commit carries the changed file")
	assert.Equal(t, stated, e.GitHub.RepoFiles(e.Repo())[other], "main holds the release's file")
}

func TestEnsure_CommitsEveryComponentOfAFirstBuildIstioIncludedInOneCommit(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)

	var carrying [][]string
	for _, commit := range e.GitHub.Landed(e.Repo()) {
		if slices.Contains(commit, rollout.ComponentFile("istiod")) {
			carrying = append(carrying, commit)
		}
	}
	require.NotEmpty(t, carrying, "the first build commits istiod")
	for _, name := range components.IstioRunners {
		assert.Contains(t, carrying[0], rollout.ComponentFile(name), "the first build's one commit carries %s beside istiod", name)
	}
	assert.Contains(t, carrying[0], rollout.ComponentFile("cilium"), "the first build's one commit carries the other components beside Istio")
	for _, later := range carrying[1:] {
		for _, name := range components.IstioRunners[1:] {
			assert.NotContains(t, later, rollout.ComponentFile(name),
				"istiod leaves the control plane once the dedicated server's worker is written, which moves no Istio node agent")
		}
	}
}

// A gateway reading is dated by its probedAt before the report's madeAt, so the gateways read current in an older report.
func sendReportMadeAt(e *robotclustertest.Env, report map[string]any, madeAt time.Time) {
	report["madeAt"] = madeAt
	for _, gw := range report["gateways"].([]map[string]any) {
		gw["probedAt"] = e.Now
	}
	sendAMinuteOn(e, report)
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
	reportAMinuteOn(e)
	landed := len(e.GitHub.Landed(e.Repo()))
	e.GitHub.MoveMainOnRead(e.Repo(), held)

	err := e.Ensure()

	assertRefused(t, err, robotcluster.ClassIstioMinorJump)
	assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
}

func TestUpdate_ReplacesAPoolWorkerLostOutsideMitstackBeforeItRefusesAReleaseTwoIstioMinorReleasesAhead(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := settledCloudOnly(t)
	earlier := istioMinors(t, pinned, -2)
	plantIstio(e, heldIstio(t, e, pinned), pinned, earlier)
	e.Images = istioListing(images, pinned, func(components.Image) string { return earlier })
	reportAMinuteOn(e)
	gone := e.ByRole(controlplane.RoleCloudWorker)
	require.Len(t, gone, 1)
	landed := len(e.GitHub.Landed(e.Repo()))

	require.NoError(t, e.Cloud.DeleteServer(context.Background(), gone[0].ID), "the delete outside mitstack")
	_, err := e.Settle()

	assertRefused(t, err, robotcluster.ClassIstioMinorJump)
	back := e.ByRole(controlplane.RoleCloudWorker)
	require.Len(t, back, 1, "the pool's workers back at its minimum before the refusal")
	assert.NotEqual(t, gone[0].ID, back[0].ID, "the worker is a new server")
	assert.Len(t, e.GitHub.Landed(e.Repo()), landed, "nothing is committed to the cluster repository")
}

func TestUpdate_NamesTheLocationAnIstiodInstanceWaitsForWhileItHoldsTheNodeAgents(t *testing.T) {
	t.Parallel()
	pinned, images := pinnedIstio(t)
	e := lacksWorkerInNbg1(t)
	e.Instances = []string{"istiod"}
	earlier := istioMinors(t, pinned, -1)
	plantIstio(e, heldIstio(t, e, pinned), pinned, earlier)
	e.Images = istioListing(images, pinned, istiodOn(pinned, earlier))
	reportAMinuteOn(e)
	e.EnsureOrWait("the subscribe that commits istiod")
	progressAMinute(e)

	obs := e.Observe()

	assert.Contains(t, obs.StatusDetail, "Istio's node agents", "what the cluster says it holds")
	assert.Contains(t, obs.StatusDetail, "location nbg1 has no Ready worker, so one of the three instances of istiod waits for it", "why")

	e.Full = e.OrderAsTheAutoscaler("steady-nbg1", e.WorkerImage()).Name
	progressAMinute(e)
	full := e.Observe().StatusDetail
	assert.Regexp(t, `^location nbg1 has no node for istio-system/istiod: the scheduler says `, full, "why, before anything else, once the location's worker has no room")
	assert.Contains(t, full, "Istio's node agents", "what the cluster says it holds")
}
