package robotcluster_test

// An Update gives each zone in turn the release's machine configuration and the kit's Talos through that zone's rollout
// Job in the cluster repository, judged by a node report made since the cluster's newest server and naming every node.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotclustertest"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	rolloutSub     = "sub_0e1f2a3b4c5d"
	earlierRelease = "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
)

// earlierTalos is a patch release of the Talos minor release the kit pins other than the pinned one.
var earlierTalos = func() string {
	var major, minor, patch int
	if _, err := fmt.Sscanf(tools.Pin("TALOS_VERSION"), "v%d.%d.%d", &major, &minor, &patch); err != nil {
		panic("the pinned Talos release names no release: " + err.Error())
	}
	other := 0
	if patch == 0 {
		other = 1
	}
	return fmt.Sprintf("v%d.%d.%d", major, minor, other)
}()

// first is the zone the rollout takes first, where the dedicated server of standingCluster runs too.
var first = controlplane.Locations[0]

// standingCluster is a dedicated-server cluster that reads present with main holding the release's component set.
func standingCluster(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := newCluster(t, opts...)
	obs, err := e.Settle()
	require.NoError(t, err, "the subscribe: %s", obs.StatusDetail)
	return e
}

// newCluster is the cluster standingCluster stands up, before its first subscribe.
func newCluster(t *testing.T, opts ...robotclustertest.Option) *robotclustertest.Env {
	t.Helper()
	e := robotclustertest.New(t, rolloutSub, append([]robotclustertest.Option{robotclustertest.WithParams(map[string]string{
		robotcluster.ParamRobotServer: fmt.Sprint(productionServer), "serverType": "cx23,cpx22,cpx32",
	})}, opts...)...)
	e.Robot.AddServer(robottest.Server{Number: productionServer, IP: "203.0.113.50", DC: "FSN1-DC14"})
	return e
}

// nodeNames is every node the cluster runs, the Robot worker included.
func nodeNames(e *robotclustertest.Env) []string {
	zones := nodesIn(e)
	var names []string
	for _, zone := range controlplane.Locations {
		names = append(names, zones[zone]...)
	}
	return names
}

// nodesIn is the nodes the cluster runs in each zone, the Robot worker in the zone of its dedicated server.
func nodesIn(e *robotclustertest.Env) map[string][]string {
	zones := map[string][]string{}
	for _, s := range append(e.ByRole(controlplane.RoleNode), e.ByRole(controlplane.RoleCloudWorker)...) {
		zones[s.Location] = append(zones[s.Location], s.Name)
	}
	zones[first] = append(zones[first], e.Plane().Name("worker"))
	return zones
}

// behind sets every node the cluster runs on an earlier release's machine configuration and an earlier Talos.
func behind(e *robotclustertest.Env) {
	e.Earlier, e.EarlierTalos = map[string]string{}, map[string]string{}
	for _, name := range nodeNames(e) {
		e.Earlier[name], e.EarlierTalos[name] = earlierRelease, earlierTalos
	}
}

func holds(e *robotclustertest.Env, path string) bool {
	_, held := e.GitHub.RepoFiles(e.Repo())[path]
	return held
}

// rollouts is every rollout main holds.
func rollouts(e *robotclustertest.Env) []string {
	var paths []string
	for path := range e.GitHub.RepoFiles(e.Repo()) {
		if noderollout.IsPath(path) {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	return paths
}

func plant(e *robotclustertest.Env, path string) {
	e.GitHub.Plant(e.Repo(), path, "kind: Job\n")
}

// otherMinor is a Kubernetes release one minor release before the kit's pin.
func otherMinor(t *testing.T) string {
	t.Helper()
	parts := strings.Split(tools.Pin("KUBERNETES_VERSION"), ".")
	require.Len(t, parts, 3, "the pinned Kubernetes release")
	minor, err := strconv.Atoi(parts[1])
	require.NoError(t, err, "the pinned Kubernetes minor release")
	return fmt.Sprintf("%s.%d.%s", parts[0], minor-1, parts[2])
}

// The walk holds the next zone once on a failing gate, so that hold shares this cluster rather than building its own.
func TestUpdate_GivesEachZoneInTurnTheReleasesConfigurationAndThePinnedTalosThroughItsOwnRolloutJobAndTakesEachOutOnceTheGateAfterItPasses(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	release := e.Release()
	zones := nodesIn(e)
	require.Len(t, zones, len(controlplane.Locations), "a node in each zone")
	behind(e)
	plant(e, noderollout.Path(earlierRelease, controlplane.Locations[1]))
	plant(e, "cluster/mitstack-machine-config-eeeeeeeeeeee.yaml")
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	before := e.Observe()
	require.Equal(t, contract.Unknown, before.State, "the observe while every node runs an earlier release")
	for _, name := range nodeNames(e) {
		assert.Contains(t, before.StatusDetail, name, "the observe names each node behind")
	}
	assert.True(t, before.Redrive, "the observe asks for the subscribe that writes the first zone's rollout")

	for i, zone := range controlplane.Locations {
		e.EnsureOrWait("the subscribe that writes the rollout of " + zone)
		assert.Equal(t, []string{noderollout.Path(release, zone)}, rollouts(e), "main holds the rollout of %s alone", zone)
		job := e.GitHub.RepoFiles(e.Repo())[noderollout.Path(release, zone)]
		assert.Contains(t, job, "name: "+noderollout.JobName(release, zone), "the rollout of %s holds its zone's Job", zone)
		running := e.Observe()
		assert.False(t, running.Redrive, "no subscribe is asked for while the Job of %s runs", zone)

		e.Now = e.Now.Add(time.Minute)
		e.Progress()
		for _, later := range controlplane.Locations[i+1:] {
			for _, name := range zones[later] {
				assert.Equal(t, earlierTalos, e.EarlierTalos[name], "%s in %s keeps its Talos while the rollout of %s runs", name, later, zone)
				assert.Equal(t, earlierRelease, e.Earlier[name], "%s in %s keeps its configuration while the rollout of %s runs", name, later, zone)
			}
		}
		for _, name := range zones[zone] {
			assert.NotContains(t, e.EarlierTalos, name, "%s takes the pinned Talos from the rollout of %s", name, zone)
		}
		if i == 0 {
			holdsTheNextZoneWhileTheGateAfterItFails(t, e, zones)
		}
		ran := e.Observe()
		assert.True(t, ran.Redrive, "the observe once %s runs the release asks for the subscribe that moves on", zone)
	}
	e.EnsureOrWait("the subscribe that takes the last zone's rollout out")
	assert.Empty(t, rollouts(e), "main holds no rollout once every zone runs the release")

	obs, err := e.Settle()
	require.NoError(t, err)
	assert.Contains(t, obs.StatusDetail, "every node runs the release's machine configuration")
}

func TestUpdate_HasTheRolloutForwardEachNodesLogsOnlyOnAClusterBoundToACockpitAndGiveWorkersCrunOnlyOnOneWhoseRunnersIsolateJobs(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		opts               []robotclustertest.Option
		forwards, isolates string
	}{
		"bound to a cockpit":         {opts: []robotclustertest.Option{boundToACockpit}, forwards: "true", isolates: "false"},
		"runners isolating each job": {opts: []robotclustertest.Option{withRunners(isolatingPool)}, forwards: "false", isolates: "true"},
		"runners sharing their node": {opts: []robotclustertest.Option{withRunners(sharedPool)}, forwards: "false", isolates: "false"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := standingCluster(t, tc.opts...)
			behind(e)
			e.Now = e.Now.Add(time.Minute)
			e.ReportNodes()
			e.Observe()

			e.EnsureOrWait("the subscribe that writes the first zone's rollout")

			jobs := testutil.Kind(testutil.Documents(t, []byte(e.GitHub.RepoFiles(e.Repo())[noderollout.Path(e.Release(), first)])), "Job")
			require.Len(t, jobs, 1, "the Job of the rollout of %s", first)
			env := testutil.ContainerEnv(t, testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0"))
			assert.Equal(t, tc.forwards, env["FORWARD_LOGS"], "whether the Job's script renders each node's configuration forwarding its lines")
			assert.Equal(t, tc.isolates, env["ISOLATE_JOBS"], "whether the Job's script upgrades each worker through its platform's crun installer")
		})
	}
}

// The cases share one standing cluster, since each sets anew what its nodes run, and only the last two find a rollout
// in main, which each writes or plants itself.
func TestUpdate_WritesNoRolloutToAClusterOnTheReleaseOrOneItRefusesOrHoldsAndTheFirstZonesForAKubernetesPatchBehind(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	reads := func(set func()) {
		e.Earlier, e.EarlierTalos, e.Kubelets = nil, nil, nil
		set()
		e.Now = e.Now.Add(time.Minute)
		e.ReportNodes()
	}

	t.Run("CommitsNoRolloutToAClusterWhoseNodesAllRunTheReleaseAndThePinnedTalosAndKubernetes", func(t *testing.T) {
		reads(func() {})

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on the release every node already runs")

		assert.Equal(t, contract.Present, obs.State, "the observe of a cluster every node of which runs the release: %s", obs.StatusDetail)
		assert.False(t, obs.Redrive, "no subscribe is asked for")
		assert.Empty(t, rollouts(e), "no rollout Job is committed, so no node reboots")
	})

	t.Run("RefusesAReleaseThatJumpsAKubernetesMinorReleaseNamingBothAndWritesNoRollout", func(t *testing.T) {
		running := otherMinor(t)
		reads(func() {
			behind(e)
			e.Kubelets = map[string]string{}
			for _, name := range nodeNames(e) {
				e.Kubelets[name] = running
			}
		})

		obs := e.Observe()
		err := e.Ensure()

		assert.Equal(t, contract.Unknown, obs.State, "the observe on a minor jump")
		assert.Contains(t, obs.StatusDetail, robotcluster.ClassKubernetesMinorJump, "the observe names the refusal")
		var refused *handler.Refused
		require.ErrorAs(t, err, &refused, "the subscribe on a minor jump")
		assert.Equal(t, robotcluster.ClassKubernetesMinorJump, refused.Class)
		assert.Contains(t, refused.Detail, tools.Pin("KUBERNETES_VERSION"), "the refusal names the release the kit pins")
		assert.Contains(t, refused.Detail, running, "the refusal names the release the nodes run")
		assert.Empty(t, rollouts(e), "no rollout is written")
	})

	for _, minors := range []int{-2, -1, 1} {
		running := talosMinors(t, minors)
		t.Run("RefusesANodeOnAnotherTalosMinorReleaseThanThePinnedNamingBothAndWritesNoRollout/"+running, func(t *testing.T) {
			reads(func() {
				behind(e)
				e.EarlierTalos[nodeNames(e)[0]] = running
			})

			obs := e.Observe()
			err := e.Ensure()

			assert.Contains(t, obs.StatusDetail, robotcluster.ClassTalosMinorJump, "the observe names the refusal")
			var refused *handler.Refused
			require.ErrorAs(t, err, &refused, "the subscribe on a node on another Talos minor release, which the zone upgrade does not move")
			assert.Equal(t, robotcluster.ClassTalosMinorJump, refused.Class)
			assert.Contains(t, refused.Detail, tools.Pin("TALOS_VERSION"), "the refusal names the release the kit pins")
			assert.Contains(t, refused.Detail, running, "the refusal names the release the node runs")
			assert.Contains(t, refused.Detail, nodeNames(e)[0], "the refusal names the node")
			assert.Empty(t, rollouts(e), "no rollout is written")
		})
	}

	t.Run("WritesNoRolloutAndNamesTheNodeWhoseTalosReleaseTheReportGivesAsNoRelease", func(t *testing.T) {
		reads(func() {
			behind(e)
			e.EarlierTalos[nodeNames(e)[0]] = "unknown"
		})

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on a node whose Talos release names no release")

		assert.Equal(t, contract.Unknown, obs.State, "the observe on a node whose Talos release names no release")
		assert.Contains(t, obs.StatusDetail, "gives node "+nodeNames(e)[0]+` the Talos release "unknown"`, "the observe names the node")
		assert.Empty(t, rollouts(e), "no rollout is written")
	})

	// stray is a node the report lists in the first zone that the cluster does not name, which the zone's Job changes too.
	strayIn := func(zone string, ready bool, machineConfig, talos string) {
		e.Earlier, e.EarlierTalos, e.Kubelets = nil, nil, nil
		body := e.Report()
		body["nodes"] = append(body["nodes"].([]map[string]any), map[string]any{"name": "stray-node", "ready": ready,
			"machineConfig": machineConfig, "zone": zone, "talosVersion": talos, "kubeletVersion": tools.Pin("KUBERNETES_VERSION")})
		e.Now = e.Now.Add(time.Minute)
		e.SendReport(body)
	}
	stray := func(machineConfig, talos string) { strayIn(first, true, machineConfig, talos) }

	t.Run("WritesNoRolloutAndNamesANodeTheReportListsButTheClusterDoesNotNameThatReadsNotReady", func(t *testing.T) {
		strayIn(first, false, earlierRelease, tools.Pin("TALOS_VERSION"))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe while an unnamed node of a zone reads not Ready")

		assert.Equal(t, contract.Unknown, obs.State, "the observe while a node the zone's Job would change does not serve")
		assert.Contains(t, obs.StatusDetail, "stray-node", "the observe names the node")
		assert.Contains(t, obs.StatusDetail, "not Ready", "the observe names why no zone starts")
		assert.Empty(t, rollouts(e), "no zone starts a Job that could not change the node")
	})

	t.Run("JudgesNoNodeTheReportListsInNoZoneThatTheClusterDoesNotName", func(t *testing.T) {
		strayIn("", true, earlierRelease, talosMinors(t, -1))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe while an unnamed node carries no zone")

		assert.Equal(t, contract.Present, obs.State, "the observe while the only node behind is one no zone's Job changes")
		assert.Empty(t, rollouts(e), "no zone's Job changes a node in no zone")
	})

	t.Run("RefusesANodeTheReportListsButTheClusterDoesNotNameOnAnotherTalosMinorReleaseAndWritesNoRollout", func(t *testing.T) {
		stray(e.Release(), talosMinors(t, -1))

		err := e.Ensure()

		var refused *handler.Refused
		require.ErrorAs(t, err, &refused, "the subscribe on a node the cluster does not name on another Talos minor release")
		assert.Equal(t, robotcluster.ClassTalosMinorJump, refused.Class)
		assert.Contains(t, refused.Detail, "stray-node", "the refusal names the node")
		assert.Empty(t, rollouts(e), "no rollout is written")
	})

	t.Run("GivesTheZoneOfANodeTheReportListsButTheClusterDoesNotNameItsRolloutUntilThatNodeRunsTheRelease", func(t *testing.T) {
		stray(earlierRelease, tools.Pin("TALOS_VERSION"))

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on a cluster whose unnamed node runs an earlier release")

		assert.NotEqual(t, contract.Present, obs.State, "the observe while a node of the cluster runs an earlier release")
		require.Equal(t, []string{noderollout.Path(e.Release(), first)}, rollouts(e), "the first zone's rollout reaches the node")

		stray(e.Release(), tools.Pin("TALOS_VERSION"))
		e.EnsureOrWait("the subscribe once the unnamed node runs the release")

		assert.Empty(t, rollouts(e), "the zone's rollout is taken out once its gate passes")
	})

	t.Run("GivesTheFirstZoneItsRolloutWhileItsKubeletsRunAnotherPatchReleaseOfThePinnedMinor", func(t *testing.T) {
		pinned := tools.Pin("KUBERNETES_VERSION")
		patch := pinned[:strings.LastIndex(pinned, ".")] + ".99"
		reads(func() {
			behind(e)
			e.Kubelets = map[string]string{}
			for _, name := range nodeNames(e) {
				e.Kubelets[name] = patch
			}
		})

		e.EnsureOrWait("the subscribe that writes the rollout of " + first)

		assert.Equal(t, []string{noderollout.Path(e.Release(), first)}, rollouts(e), "main holds the rollout of %s", first)
	})

	t.Run("NamesTheNodeTheNewestReportGivesNoZoneAndKeepsTheRollout", func(t *testing.T) {
		e.Earlier, e.EarlierTalos, e.Kubelets = nil, nil, nil
		path := noderollout.Path(e.Release(), first)
		plant(e, path)
		body := e.Report()
		nodes := body["nodes"].([]map[string]any)
		unplaced := nodes[0]["name"].(string)
		delete(nodes[0], "zone")
		e.Now = e.Now.Add(time.Minute)
		e.SendReport(body)

		obs := e.Observe()
		e.EnsureOrWait("the subscribe on a report that gives a node no zone")

		assert.Equal(t, contract.Unknown, obs.State, "the observe on a report that gives a node no zone")
		assert.Contains(t, obs.StatusDetail, "gives no zone of node "+unplaced, "the observe names the node")
		assert.True(t, holds(e, path), "the rollout stays while the report gives a node no zone")
	})
}

// holdsTheNextZoneWhileTheGateAfterItFails takes down an etcd member of the next zone once the first zone ran, checks
// that the block holds every later zone naming the zone and the check, then brings the member back.
func holdsTheNextZoneWhileTheGateAfterItFails(t *testing.T, e *robotclustertest.Env, zones map[string][]string) {
	t.Helper()
	release := e.Release()
	down := zones[controlplane.Locations[1]][0]
	e.EtcdDown = down
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()
	e.EnsureOrWait("the subscribe while the gate after " + first + " fails")

	assert.Equal(t, contract.Unknown, obs.State, "the observe while the gate fails")
	assert.Contains(t, obs.StatusDetail, "zone "+first, "the observe names the zone")
	assert.Contains(t, obs.StatusDetail, "etcd reads "+down+" not healthy", "the observe names the check")
	assert.False(t, obs.Redrive, "no subscribe is asked for while the gate fails")
	assert.Equal(t, []string{noderollout.Path(release, first)}, rollouts(e), "main keeps the rollout of %s and holds none of the next zone", first)
	for _, zone := range controlplane.Locations[1:] {
		for _, name := range zones[zone] {
			assert.Equal(t, earlierTalos, e.EarlierTalos[name], "%s in %s keeps its Talos", name, zone)
		}
	}

	e.EtcdDown = ""
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
}

// talosMinors is a Talos release minors minor releases from the kit's pin.
func talosMinors(t *testing.T, minors int) string {
	t.Helper()
	var major, minor, patch int
	_, err := fmt.Sscanf(tools.Pin("TALOS_VERSION"), "v%d.%d.%d", &major, &minor, &patch)
	require.NoError(t, err, "the pinned Talos release")
	return fmt.Sprintf("v%d.%d.0", major, minor+minors)
}

func TestUpdate_MovesEachZoneInTurnToThePinnedKubernetesPatchReleaseItsKubeletsRunBehindAndReadsPresentOnceEveryNodeRunsIt(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	release := e.Release()
	pinned := tools.Pin("KUBERNETES_VERSION")
	var major, minor, patch int
	_, err := fmt.Sscanf(pinned, "v%d.%d.%d", &major, &minor, &patch)
	require.NoError(t, err, "the pinned Kubernetes release %q", pinned)
	earlierPatch := fmt.Sprintf("v%d.%d.%d", major, minor, max(patch, 1)-1)
	require.NotEqual(t, pinned, earlierPatch)
	e.Kubelets = map[string]string{}
	for _, name := range nodeNames(e) {
		e.Kubelets[name] = earlierPatch
	}
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	before := e.Observe()
	require.Equal(t, contract.Unknown, before.State, "the observe while every kubelet runs an earlier patch release")
	assert.Contains(t, before.StatusDetail, pinned, "the observe names the Kubernetes release the nodes move to")
	for _, zone := range controlplane.Locations {
		e.EnsureOrWait("the subscribe that writes the rollout of " + zone)
		assert.Equal(t, []string{noderollout.Path(release, zone)}, rollouts(e), "main holds the rollout of %s alone", zone)
		e.Now = e.Now.Add(time.Minute)
		e.Progress()
	}
	e.EnsureOrWait("the subscribe that takes the last zone's rollout out")

	assert.Empty(t, e.Kubelets, "every kubelet runs the pinned Kubernetes release")
	assert.Empty(t, rollouts(e), "main holds no rollout once every zone runs the pinned Kubernetes")
	obs, err := e.Settle()
	require.NoError(t, err)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
}

func TestUpdate_HoldsTheNextZoneAndNamesTheZoneAndTheDeadlineWhileTheZonesJobFailedPastIt(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	release := e.Release()
	zones := nodesIn(e)
	behind(e)
	e.RolloutPastDeadline = true
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	e.EnsureOrWait("the subscribe that writes the rollout of " + first)
	e.Now = e.Now.Add(time.Minute)
	e.Progress()

	obs := e.Observe()
	e.EnsureOrWait("the subscribe while the rollout of " + first + " failed past its deadline")

	assert.Equal(t, contract.Unknown, obs.State, "the observe once the zone's Job failed")
	assert.Contains(t, obs.StatusDetail, "zone "+first, "the observe names the zone")
	assert.Contains(t, obs.StatusDetail, "its Job failed: Job was active longer than specified deadline", "the observe names why")
	assert.False(t, obs.Redrive, "no subscribe is asked for while the zone's Job failed")
	assert.Equal(t, []string{noderollout.Path(release, first)}, rollouts(e), "main keeps the rollout of %s and holds none of the next zone", first)
	for _, zone := range controlplane.Locations[1:] {
		for _, name := range zones[zone] {
			assert.Equal(t, earlierTalos, e.EarlierTalos[name], "%s in %s keeps its Talos", name, zone)
		}
	}
}

func TestUpdate_HoldsTheNextZoneAndNamesTheZoneAndTheApplicationWhileAKitComponentReadsOutOfSyncOnceTheZoneRan(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	release := e.Release()
	zones := nodesIn(e)
	behind(e)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	e.EnsureOrWait("the subscribe that writes the rollout of " + first)
	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	require.Equal(t, []string{noderollout.Path(release, first)}, rollouts(e), "main holds the rollout of %s alone", first)
	e.Argo.Drift("component-cilium")
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()
	e.EnsureOrWait("the subscribe while component-cilium reads OutOfSync once " + first + " ran")

	assert.Equal(t, contract.Unknown, obs.State, "the observe while a kit component reads OutOfSync")
	assert.Contains(t, obs.StatusDetail, "zone "+first, "the observe names the zone")
	assert.Contains(t, obs.StatusDetail, "component-cilium", "the observe names the Application")
	assert.Contains(t, obs.StatusDetail, "OutOfSync", "the observe names the check")
	assert.Less(t, strings.Index(obs.StatusDetail, "zone "+first), strings.Index(obs.StatusDetail, "does not read the release back"),
		"the zone's gate leads the read-back problem in %q", obs.StatusDetail)
	assert.False(t, obs.Redrive, "no subscribe is asked for while the gate fails")
	assert.Equal(t, []string{noderollout.Path(release, first)}, rollouts(e), "main keeps the rollout of %s and holds none of the next zone", first)
	for _, zone := range controlplane.Locations[1:] {
		for _, name := range zones[zone] {
			assert.Equal(t, earlierTalos, e.EarlierTalos[name], "%s in %s keeps its Talos", name, zone)
		}
	}
}

func TestUpdate_NamesTheReadBackProblemAloneWhileAKitComponentReadsOutOfSyncBeforeAnyZonesRolloutIsCommitted(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	behind(e)
	e.Argo.Drift("component-cilium")
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "the observe while a kit component reads OutOfSync and no zone is held")
	assert.True(t, strings.HasPrefix(obs.StatusDetail, "the newest node report does not read the release back: Argo CD's Application component-cilium reads sync \"OutOfSync\""),
		"the read-back problem leads in %q", obs.StatusDetail)
	assert.NotContains(t, obs.StatusDetail, "on a machine configuration other than the release's", "no zone is held, so no zone's wait is named")
	assert.Empty(t, rollouts(e), "the observe commits no rollout")
}

func TestUpdate_NamesTheReadBackProblemBesideTheRefusalOfARolloutAcrossAKubernetesMinorRelease(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	jumped := nodeNames(e)[0]
	e.Kubelets = map[string]string{jumped: otherMinor(t)}
	e.Argo.Drift("component-cilium")
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "the observe while the rollout refuses and a kit component reads OutOfSync")
	assert.Contains(t, obs.StatusDetail, "refuses with "+robotcluster.ClassKubernetesMinorJump, "the observe names the refusal")
	assert.Contains(t, obs.StatusDetail, "does not read the release back: Argo CD's Application component-cilium reads sync \"OutOfSync\"",
		"the observe names the read-back problem")
	assert.Empty(t, rollouts(e), "no zone starts while the rollout refuses")
}

func TestUpdate_RunsTheRolloutAgainForAPoolWorkerThatJoinsAfterItRanAndReadsPresentOnceTheWorkerRunsTheRelease(t *testing.T) {
	t.Parallel()
	e := standingCluster(t, robotclustertest.WithParams(map[string]string{
		"cloudPoolServerTypes": "cpx32", "cloudPoolLocations": first, "cloudPoolMin": "1", "cloudPoolMax": "1",
	}))
	e.Earlier = map[string]string{}
	for _, name := range nodeNames(e) {
		e.Earlier[name] = earlierRelease
	}
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	e.EnsureOrWait("the subscribe that writes the rollout")
	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	require.True(t, holds(e, noderollout.Path(e.Release(), first)), "main holds the rollout the Job ran from")
	gone := e.ByRole(controlplane.RoleCloudWorker)
	require.Len(t, gone, 1)

	e.Boots = earlierRelease
	require.NoError(t, e.Cloud.DeleteServer(context.Background(), gone[0].ID), "the delete outside mitstack")
	obs, err := e.Settle()

	require.NoError(t, err, "the subscribe after the delete: %s", obs.StatusDetail)
	back := e.ByRole(controlplane.RoleCloudWorker)
	require.Len(t, back, 1, "the pool's workers back at its minimum")
	assert.NotEqual(t, gone[0].ID, back[0].ID, "the worker is a new server")
	assert.Contains(t, obs.StatusDetail, "every node runs the release's machine configuration")
	assert.Empty(t, rollouts(e), "the rollout is taken out once the new worker runs the release's configuration")
}

// rolledOut is a standing cluster whose first zone's rollout Job ran, with missed, a control-plane node of that zone,
// read behind the release.
func rolledOut(t *testing.T) (e *robotclustertest.Env, missed string) {
	t.Helper()
	e = standingCluster(t)
	e.Earlier = map[string]string{}
	for _, name := range nodeNames(e) {
		e.Earlier[name] = earlierRelease
	}
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	e.EnsureOrWait("the subscribe that writes the rollout")
	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	require.True(t, holds(e, noderollout.Path(e.Release(), first)), "main holds the rollout the Job ran from")
	missed = controlplane.ServersIn(e.ByRole(controlplane.RoleNode), first)[0].Name
	e.Earlier = map[string]string{missed: earlierRelease}
	return e, missed
}

func TestUpdate_TakesOutARolloutWhoseJobCompletedWithANodeBehindAndCommitsItAgainOnlyOnceArgoCDPrunesTheJob(t *testing.T) {
	t.Parallel()
	e, missed := rolledOut(t)
	path := noderollout.Path(e.Release(), first)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	completed := e.Observe()
	assert.Contains(t, completed.StatusDetail, "reads "+missed+" on a machine configuration other than the release's", "the observe names the node behind")
	assert.Contains(t, completed.StatusDetail, "its Job completed without reaching them, so it is taken out to run again", "the observe says why the rollout is taken out")
	assert.True(t, completed.Redrive, "the observe asks for the subscribe that takes the rollout out")
	e.EnsureOrWait("the subscribe that takes the completed rollout out")
	require.False(t, holds(e, path), "the rollout whose Job completed with a node behind is taken out")

	pruning := e.Observe()
	assert.Contains(t, pruning.StatusDetail, "the rollout is committed again once Argo CD prunes the release's earlier Job", "the observe while Argo CD still holds the Job")
	assert.False(t, pruning.Redrive, "no subscribe is asked for while Argo CD still holds the Job")
	e.EnsureOrWait("the subscribe while Argo CD still holds the Job")
	assert.False(t, holds(e, path), "the rollout stays out while Argo CD still holds the Job")

	obs, err := e.Settle()
	require.NoError(t, err, "the subscribes once Argo CD prunes the Job: %s", obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, "every node runs the release's machine configuration")
	assert.NotContains(t, e.Earlier, missed, "a new Job gives the node behind the release's configuration")
}

func TestUpdate_KeepsARolloutWhoseJobCompletedWithANodeBehindAndNamesTheCheckWhileTheGateAgainstItsRecordFails(t *testing.T) {
	t.Parallel()
	e, missed := rolledOut(t)
	down := controlplane.ServersIn(e.ByRole(controlplane.RoleNode), controlplane.Locations[1])[0].Name
	e.EtcdDown = down
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()
	e.EnsureOrWait("the subscribe while the rollout's first run left an etcd member unhealthy")

	assert.Contains(t, obs.StatusDetail, missed, "the observe names the node behind")
	assert.Contains(t, obs.StatusDetail, "etcd reads "+down+" not healthy", "the observe names what the first run left down")
	assert.True(t, holds(e, noderollout.Path(e.Release(), first)),
		"the rollout stays, so a rerun records no baseline without what the first run took down")
}

// unresolvedOpenBao is the OpenBao part of a runner pool's node report: the cluster runs no OpenBao, and its report
// lists each member as a read that could not resolve the member's host.
const unresolvedOpenBao = `{"leader":null,"members":[
	{"name":"openbao-0","error":{"read":"sys/seal-status","stderr":"curl: (6) Could not resolve host: openbao-0.openbao-internal.openbao.svc\n","exitStatus":6},"active":null,"sealed":null,"initialized":null},
	{"name":"openbao-1","error":{"read":"sys/seal-status","stderr":"curl: (6) Could not resolve host: openbao-1.openbao-internal.openbao.svc\n","exitStatus":6},"active":null,"sealed":null,"initialized":null},
	{"name":"openbao-2","error":{"read":"sys/seal-status","stderr":"curl: (6) Could not resolve host: openbao-2.openbao-internal.openbao.svc\n","exitStatus":6},"active":null,"sealed":null,"initialized":null}]}`

func TestUpdate_CommitsEachZonesRolloutInTurnToAClusterThatRunsNoOpenBaoWhoseReportListsEachOpenBaoMemberUnresolved(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	behind(e)
	body := e.Report()
	body["openbao"] = json.RawMessage(unresolvedOpenBao)
	e.Now = e.Now.Add(time.Minute)
	e.SendReport(body)

	obs := e.Observe()
	e.EnsureOrWait("the subscribe that writes the rollout of " + first)

	assert.True(t, obs.Redrive, "the observe asks for the subscribe that writes the first zone's rollout: %s", obs.StatusDetail)
	assert.NotContains(t, obs.StatusDetail, "OpenBao", "the observe of a cluster that runs no OpenBao judges none")
	assert.Equal(t, []string{noderollout.Path(e.Release(), first)}, rollouts(e), "main holds the rollout of %s", first)
	job := e.GitHub.RepoFiles(e.Repo())[noderollout.Path(e.Release(), first)]
	assert.Contains(t, job, "name: "+noderollout.JobName(e.Release(), first), "the rollout of %s holds its zone's Job", first)

	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	body = e.Report()
	body["openbao"] = json.RawMessage(unresolvedOpenBao)
	e.Now = e.Now.Add(time.Minute)
	e.SendReport(body)
	e.EnsureOrWait("the subscribe that writes the rollout of " + controlplane.Locations[1])
	assert.Equal(t, []string{noderollout.Path(e.Release(), controlplane.Locations[1])}, rollouts(e),
		"the gate after %s judges no OpenBao member, so the next zone starts", first)
}

// hostingCluster is standingCluster on a cluster that hosts the platform.
func hostingCluster(t *testing.T) *robotclustertest.Env {
	t.Helper()
	return standingCluster(t, hostsPlatform(t))
}

// hostsPlatform has the cluster host the platform.
func hostsPlatform(t *testing.T) robotclustertest.Option {
	t.Helper()
	_, recipient := testutil.Recipient(t)
	return robotclustertest.WithParams(map[string]string{
		robotcluster.ParamHostsPlatform: "true", robotcluster.ParamRecipient: string(recipient),
	})
}

func TestUpdate_OfAClusterThatHostsThePlatformStartsNoZoneWhileAnOpenBaoMemberReadsSealedAndHoldsTheNextZoneWhileOneDoesAfterIt(t *testing.T) {
	t.Parallel()
	e := hostingCluster(t)
	release := e.Release()
	behind(e)
	e.Sealed = "openbao-1"
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	before := e.Observe()
	e.EnsureOrWait("the subscribe while an OpenBao member reads sealed before any node changes")

	assert.Contains(t, before.StatusDetail, "OpenBao reads openbao-1 not unsealed", "the observe names the sealed member")
	assert.Contains(t, before.StatusDetail, "zone "+first, "the observe names the zone")
	assert.Empty(t, rollouts(e), "no zone starts while an OpenBao member reads sealed")

	e.Sealed = ""
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	e.EnsureOrWait("the subscribe that writes the rollout of " + first)
	require.Equal(t, []string{noderollout.Path(release, first)}, rollouts(e), "main holds the rollout of %s once OpenBao reads unsealed", first)
	e.Now = e.Now.Add(time.Minute)
	e.Progress()
	e.Sealed = "openbao-1"
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	after := e.Observe()
	e.EnsureOrWait("the subscribe while the gate after " + first + " fails")

	assert.Contains(t, after.StatusDetail, "the next zone waits for the gate after it: OpenBao reads openbao-1 not unsealed",
		"the observe names the check the gate after the zone fails")
	assert.Equal(t, []string{noderollout.Path(release, first)}, rollouts(e), "main keeps the rollout of %s and holds none of the next zone", first)
}

func TestUpdate_KeepsTheRolloutAndNamesTheReportWhileTheNewestReportCarriesNoHealthOfWhatArgoCDApplied(t *testing.T) {
	t.Parallel()
	e, missed := rolledOut(t)
	e.NoJobHealth = true
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()
	e.EnsureOrWait("the subscribe on a report that carries no Job health")

	assert.Contains(t, obs.StatusDetail, "reads "+missed+" on a machine configuration other than the release's", "the observe names the node behind")
	assert.Contains(t, obs.StatusDetail, "carries no health of what the Application "+controlplane.RemovalApplication+" applied", "the observe names the report that carries no Job health")
	assert.False(t, obs.Redrive, "no subscribe is asked for while the report carries no Job health")
	assert.True(t, holds(e, noderollout.Path(e.Release(), first)), "the rollout stays while the report carries no Job health")
}

func TestPlane_ReadsANodeAReportNamesOnAnEarlierMachineConfigurationBehindTheReleaseSoAReplacementWaitsForIt(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	nodes := e.ByRole(controlplane.RoleNode)
	e.Earlier = map[string]string{nodes[0].Name: earlierRelease}
	body, err := json.Marshal(e.Report())
	require.NoError(t, err)

	behind, err := e.Plane().NodesBehindRelease(report.Read{Body: body, At: e.Now})

	require.NoError(t, err)
	assert.Equal(t, []string{nodes[0].Name}, behind, "the nodes a replacement of a control-plane node or Cloud worker waits on before it ends")
}

func TestUpdate_RefusesTheRolloutNamingTheEtcdMemberTheNewestReportReadsUnhealthyAndWritesNoJob(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	nodes := e.ByRole(controlplane.RoleNode)
	e.Earlier = map[string]string{nodes[0].Name: earlierRelease}
	e.EtcdDown = nodes[1].Name
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs := e.Observe()
	err := e.Ensure()

	assert.Equal(t, contract.Unknown, obs.State, "the observe while an etcd member is unhealthy")
	assert.Contains(t, obs.StatusDetail, redundant.ClassBelowMinimum, "the observe names the refusal")
	assert.Contains(t, obs.StatusDetail, nodes[1].Name, "the observe names the unhealthy member")
	var refused *handler.Refused
	require.ErrorAs(t, err, &refused, "the subscribe while an etcd member is unhealthy")
	assert.Equal(t, redundant.ClassBelowMinimum, refused.Class)
	assert.Contains(t, refused.Detail, nodes[1].Name, "the refusal names the unhealthy member")
	assert.Empty(t, rollouts(e), "no rollout Job is written")
}

func TestUpdate_NamesTheSettingARolloutJobRefusesAsANodeTakesItOnlyAtRebootAndChangesNoNode(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	e.Earlier = map[string]string{}
	for _, name := range nodeNames(e) {
		e.Earlier[name] = earlierRelease
	}
	refusal := "apply-machine-config: " + nodeNames(e)[0] + " at 10.0.0.3: machine-config: the release changes " +
		".machine.kernel.modules: a node takes this setting only when it reboots, so no node changes"
	e.RolloutRefuses = refusal
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	e.EnsureOrWait("the subscribe that writes the rollout")
	e.Now = e.Now.Add(time.Minute)
	e.Progress()

	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "the observe once the rollout Job refused the release")
	assert.Contains(t, obs.StatusDetail, refusal, "the observe names the setting, as the Job's failed pod left it")
	for _, name := range nodeNames(e) {
		assert.Equal(t, earlierRelease, e.Earlier[name], "%s keeps its configuration after the refusal", name)
	}
	assert.True(t, holds(e, noderollout.Path(e.Release(), first)), "the refused rollout stays on main")
	assert.False(t, obs.Redrive, "no subscribe is asked for, since a retry renders the same refusal")
}

// heldWorker is a standing cluster whose runners isolate each job and whose dedicated worker joined held back from CI
// jobs, with every node on the release, the pinned Kubernetes and the pinned Talos.
func heldWorker(t *testing.T) (*robotclustertest.Env, string) {
	t.Helper()
	e := standingCluster(t, withRunners(isolatingPool))
	worker := e.Plane().Name("worker")
	e.HeldBack = map[string]bool{worker: true}
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	return e, worker
}

func TestUpdate_GivesADedicatedWorkerHeldBackFromCIJobsItsZonesRolloutAndReadsTheClusterPresentOnceTheRolloutLiftsTheHold(t *testing.T) {
	t.Parallel()
	e, worker := heldWorker(t)

	held := e.Observe()
	e.EnsureOrWait("the subscribe that commits the held worker's rollout")

	assert.Equal(t, contract.Unknown, held.State, "the observe while the worker is held back")
	assert.Contains(t, held.StatusDetail, worker+" joined held back from CI jobs", "the observe names the held worker")
	assert.True(t, held.Redrive, "a subscribe is asked for, which commits the rollout")
	assert.Equal(t, []string{noderollout.Path(e.Release(), first)}, rollouts(e), "the rollout of the worker's zone alone")

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribes after the rollout: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.False(t, e.HeldBack[worker], "the worker's hold once its zone's rollout ran")
}

func TestUpdate_KeepsADedicatedWorkerHeldBackFromCIJobsAndNamesItAndWhyWhileItsIsolatedJobPodDoesNotStart(t *testing.T) {
	t.Parallel()
	e, worker := heldWorker(t)
	failure := "apply-machine-config: the isolated job pod on " + worker + ` reads Pending, its last event "no runtime for crun is configured", so ` +
		worker + " stays held back from CI jobs"
	e.RolloutRefuses = failure
	e.EnsureOrWait("the subscribe that commits the held worker's rollout")
	e.Now = e.Now.Add(time.Minute)
	e.Progress()

	obs := e.Observe()

	assert.Equal(t, contract.Unknown, obs.State, "the observe once the check failed")
	assert.Contains(t, obs.StatusDetail, worker+" joined held back from CI jobs", "the observe names the held worker")
	assert.Contains(t, obs.StatusDetail, failure, "the observe names why the check failed, as the Job's failed pod left it")
	assert.True(t, e.HeldBack[worker], "the worker keeps its hold after the failed check")
	assert.True(t, holds(e, noderollout.Path(e.Release(), first)), "the failed rollout stays on main")
}

func TestValidate_NamesTheRebootOfADedicatedWorkerHeldBackFromCIJobsWhoseRolloutUpgradesItAtTheTalosItRuns(t *testing.T) {
	t.Parallel()
	e, worker := heldWorker(t)

	_, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster)

	assert.Contains(t, findings, contract.Finding{Kind: contract.FindingPlan, Text: "the Update gives 1 of the cluster's 4 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1 and each zone's control-plane nodes first: " +
		worker + "; the upgrade to Talos " + tools.Pin("TALOS_VERSION") + " reboots " + worker})
}

func TestUpdate_LiftsTheHoldFromCIJobsOfADedicatedWorkerOfAClusterWhoseRunnersIsolateNoJobAndReadsTheClusterPresent(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	worker := e.Plane().Name("worker")
	e.HeldBack = map[string]bool{worker: true}
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	held := e.Observe()
	e.EnsureOrWait("the subscribe that commits the worker's rollout")

	assert.Equal(t, contract.Unknown, held.State, "the observe while the worker carries the hold")
	assert.Contains(t, held.StatusDetail, worker+" carries the hold from CI jobs while the cluster's runners isolate no job, so its zone's Job lifts it",
		"the observe names the worker and that no isolated job pod is needed")
	assert.Equal(t, []string{noderollout.Path(e.Release(), first)}, rollouts(e), "the rollout of the worker's zone alone")

	obs, err := e.Settle()

	require.NoError(t, err, "the subscribes after the rollout: %s", obs.StatusDetail)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.False(t, e.HeldBack[worker], "the worker's hold once its zone's rollout ran")
}

func TestUpdate_ReadsNoNodeOnTheReleaseFromAReportThatOmitsANodeTheClusterRunsAndKeepsTheRollout(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	plant(e, noderollout.Path(e.Release(), first))
	report := e.Report()
	nodes := report["nodes"].([]map[string]any)
	omitted := nodes[0]["name"].(string)
	nodes[0]["name"] = "a-node-the-cluster-does-not-run"
	e.Now = e.Now.Add(time.Minute)
	e.SendReport(report)

	obs := e.Observe()
	e.EnsureOrWait("the subscribe on a report that omits a node")

	assert.Equal(t, contract.Unknown, obs.State, "the observe on a report that omits a node")
	assert.Contains(t, obs.StatusDetail, omitted, "the observe names the node the report omits")
	assert.True(t, holds(e, noderollout.Path(e.Release(), first)), "the rollout stays while the report omits a node")
}

func TestUpdate_ReadsNoNodeOnTheReleaseFromAReportMadeBeforeTheClustersNewestServerAndKeepsTheRollout(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	plant(e, noderollout.Path(e.Release(), first))
	var newest time.Time
	for _, r := range []controlplane.Role{controlplane.RoleGateway, controlplane.RoleNode, controlplane.RoleCloudWorker} {
		for _, s := range e.ByRole(r) {
			if s.Created.After(newest) {
				newest = s.Created
			}
		}
	}
	report := e.Report()
	madeAt := newest.Add(-time.Minute)
	report["madeAt"] = madeAt
	for _, gw := range report["gateways"].([]map[string]any) {
		gw["probedAt"] = e.Now
	}
	e.Now = e.Now.Add(time.Minute)
	e.SendReport(report)

	obs := e.Observe()
	e.EnsureOrWait("the subscribe on a report made before the newest server")

	assert.Equal(t, contract.Unknown, obs.State, "the observe on a report made before the newest server")
	assert.Contains(t, obs.StatusDetail, madeAt.UTC().Format(time.RFC3339), "the observe names when the report was made")
	assert.True(t, holds(e, noderollout.Path(e.Release(), first)), "the rollout stays while the newest report predates the newest server")
	assert.NotContains(t, obs.StatusDetail, "every node runs", "no node is read on the release")
}

// clusterFindings sends a validate naming replace, served under manifest, and returns its answer and the findings of
// the cluster's own resource, named clusterType.
func clusterFindings(t *testing.T, e *robotclustertest.Env, manifest, clusterType string, replace ...string) (contract.Response, []contract.Finding) {
	t.Helper()
	status, resp := e.Validate(manifest, replace...)
	require.Equal(t, http.StatusOK, status, "the validate: %s%s", resp.Error, resp.StatusDetail)
	observed := resp.Resources[clusterType].Observe
	require.NotNil(t, observed, "the validate observes %s", clusterType)
	require.Empty(t, observed.Error, "the observe of %s", clusterType)
	return resp, observed.Findings
}

// The cases share one standing cluster, since each sets anew what its nodes run before its validate. The Job takes
// each zone's control-plane node before the Robot worker, as its sort_by(.role != "control", .name) does.
func TestValidate_NamesTheMachineConfigurationRollAnUpdateRunsZoneByZoneControlPlaneFirstWithItsRebootsThroughBlockKitsHandler(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	names, talos := nodeNames(e), tools.Pin("TALOS_VERSION")
	nodeIn := func(loc string) string { return controlplane.ServersIn(e.ByRole(controlplane.RoleNode), loc)[0].Name }
	fsn1, worker, nbg1, hel1 := nodeIn("fsn1"), e.Plane().Name("worker"), nodeIn("nbg1"), nodeIn("hel1")
	reads := func(set func()) {
		e.Earlier, e.EarlierTalos, e.Kubelets, e.HeldBack = nil, nil, nil, nil
		set()
		e.Now = e.Now.Add(time.Minute)
		e.ReportNodes()
	}

	t.Run("AClusterWhoseNodesAllRunTheReleaseGetsNoRollFinding", func(t *testing.T) {
		reads(func() {})

		_, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster)

		assert.Empty(t, findings, "no roll is planned while every node runs the release")
	})

	t.Run("AThreeLocationClusterOnThePreviousReleaseGetsAFindingNamingEveryNodeAndItsReboot", func(t *testing.T) {
		reads(func() { behind(e) })

		_, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster)

		order := strings.Join([]string{fsn1, worker, nbg1, hel1}, ", ")
		assert.Equal(t, []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 4 of the cluster's 4 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1, nbg1, hel1 and each zone's control-plane nodes first: " +
			order + "; the upgrade to Talos " + talos + " reboots " + order}}, findings)
	})

	t.Run("NodesBehindOnTheirConfigurationAloneRollWithNoReboot", func(t *testing.T) {
		reads(func() {
			e.Earlier = map[string]string{}
			for _, name := range names {
				e.Earlier[name] = earlierRelease
			}
		})

		_, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster)

		assert.Equal(t, []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 4 of the cluster's 4 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1, nbg1, hel1 and each zone's control-plane nodes first: " +
			strings.Join([]string{fsn1, worker, nbg1, hel1}, ", ") + "; no node reboots, since each runs Talos " + talos}}, findings)
	})

	t.Run("AWorkerCarryingTheHoldFromCIJobsOfAClusterWhoseRunnersIsolateNoJobRollsWithNoReboot", func(t *testing.T) {
		reads(func() { e.HeldBack = map[string]bool{worker: true} })

		_, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster)

		assert.Equal(t, []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 1 of the cluster's 4 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1 and each zone's control-plane nodes first: " +
			worker + "; no node reboots, since each runs Talos " + talos}}, findings)
	})

	t.Run("AnUpdateThatAlsoReplacesOneNodeNamesItsReplacementAndTheRollOfTheOthers", func(t *testing.T) {
		reads(func() { behind(e) })
		replaced := robotcluster.Located(robotcluster.ResourceNode, "nbg1")

		resp, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster, replaced)

		assert.Equal(t, []string{replaced}, resp.Replaces, "the validate names the node the Update replaces")
		order := strings.Join([]string{fsn1, worker, hel1}, ", ")
		assert.Equal(t, []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 3 of the cluster's 4 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1, hel1 and each zone's control-plane nodes first: " +
			order + "; the upgrade to Talos " + talos + " reboots " + order}}, findings, "the roll skips the zone whose one node is replaced")
	})

	t.Run("AReplacedNodeBootingFromAClusterImageOfAnEarlierReleaseRollsInItsZoneWithItsRebootUnknown", func(t *testing.T) {
		reads(func() { behind(e) })
		imageOfAnEarlierRelease(t, e)

		_, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster, robotcluster.Located(robotcluster.ResourceNode, "nbg1"))

		assert.Equal(t, []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 4 of the cluster's 4 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1, nbg1, hel1 and each zone's control-plane nodes first: " +
			strings.Join([]string{fsn1, worker, nbg1, hel1}, ", ") + "; the upgrade to Talos " + talos + " reboots " + strings.Join([]string{fsn1, worker, hel1}, ", ") +
			"; the replaced node " + nbg1 + " starts from an image of an earlier release, so whether the upgrade reboots it is unknown"}}, findings)
	})

	t.Run("AReplacedNodeOfAnEarlierImageBesideNodesOnTheReleasesTalosLeavesNoOtherNodeRebooting", func(t *testing.T) {
		reads(func() {
			e.Earlier = map[string]string{}
			for _, name := range names {
				e.Earlier[name] = earlierRelease
			}
		})
		imageOfAnEarlierRelease(t, e)

		_, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster, robotcluster.Located(robotcluster.ResourceNode, "nbg1"))

		assert.Equal(t, []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 4 of the cluster's 4 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1, nbg1, hel1 and each zone's control-plane nodes first: " +
			strings.Join([]string{fsn1, worker, nbg1, hel1}, ", ") + "; no other node reboots, since each runs Talos " + talos +
			"; the replaced node " + nbg1 + " starts from an image of an earlier release, so whether the upgrade reboots it is unknown"}}, findings)
	})

	t.Run("AKubernetesMinorJumpRefusesTheValidateAsABlockerNamingTheRefusalTheUpdateMeets", func(t *testing.T) {
		running := otherMinor(t)
		reads(func() {
			behind(e)
			e.Kubelets = map[string]string{}
			for _, name := range names {
				e.Kubelets[name] = running
			}
		})

		status, resp := e.Validate(dedicatedServerManifest)

		assert.Equal(t, http.StatusBadRequest, status, "the Update refuses the roll, so the dry run fails: %s", resp.Error)
		assert.Contains(t, resp.Error, "blocker", "the validate answers the blocker")
		assert.Contains(t, resp.Error, robotcluster.ClassKubernetesMinorJump, "the answer names the class the Update refuses with")
		assert.Contains(t, resp.Error, tools.Pin("KUBERNETES_VERSION"), "the answer names the release the kit pins")
		assert.Contains(t, resp.Error, running, "the answer names the release the nodes run")
	})

	t.Run("AReportThatOmitsANodeGetsAFindingThatTheRollIsUnknown", func(t *testing.T) {
		reads(func() { behind(e) })
		report := e.Report()
		nodes := report["nodes"].([]map[string]any)
		omitted := nodes[0]["name"].(string)
		nodes[0]["name"] = "a-node-the-cluster-does-not-run"
		e.Now = e.Now.Add(time.Minute)
		e.SendReport(report)

		_, findings := clusterFindings(t, e, dedicatedServerManifest, robotcluster.ResourceCluster)

		assert.Equal(t, []contract.Finding{{Kind: contract.FindingPlan, Text: "which nodes the Update gives the release's machine configuration is unknown, since the newest node report does not name node " +
			omitted + ", so whether it runs the release's machine configuration is unknown"}}, findings)
	})
}

// asRunnerCluster declares the cluster as a runner cluster's block does.
func asRunnerCluster(e *robotclustertest.Env) { e.Config.ClusterType = runnerClusterType }

const (
	runnerClusterType     = "github.runner-cluster"
	runnerClusterManifest = "robotclustertest/testdata/cloud-only-manifest.yaml"
)

func TestValidate_NamesTheRollOfAOneLocationRunnerClusterCountingItsControlPlaneNodeAndEachCloudPoolWorker(t *testing.T) {
	t.Parallel()
	e, _ := settledGateway(t, asRunnerCluster)
	node := e.ByRole(controlplane.RoleNode)
	workers := e.ByRole(controlplane.RoleCloudWorker)
	require.Len(t, node, 1, "the one control-plane node")
	require.NotEmpty(t, workers, "the Cloud pool's workers")
	var poolWorkers []string
	e.Earlier, e.EarlierTalos = map[string]string{}, map[string]string{}
	for _, s := range append(node, workers...) {
		e.Earlier[s.Name], e.EarlierTalos[s.Name] = earlierRelease, earlierTalos
	}
	for _, s := range workers {
		poolWorkers = append(poolWorkers, s.Name)
	}
	slices.Sort(poolWorkers)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	_, findings := clusterFindings(t, e, runnerClusterManifest, runnerClusterType)

	order := strings.Join(append([]string{node[0].Name}, poolWorkers...), ", ")
	count := fmt.Sprint(1 + len(workers))
	assert.Equal(t, []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives " + count + " of the cluster's " + count + " nodes the release's machine configuration, one node at a time, zone by zone in the order " +
		node[0].Location + " and each zone's control-plane nodes first: " + order + "; the upgrade to Talos " + tools.Pin("TALOS_VERSION") + " reboots " + order}}, findings)
}

// labelImage sets the release label of the image of role, which a replaced node boots from, to mark until t ends.
func labelImage(t *testing.T, e *robotclustertest.Env, role controlplane.Role, mark string) {
	t.Helper()
	var images int
	for _, snap := range e.Cloud.Snapshots {
		if snap.Labels[controlplane.KeyRole] == string(role) {
			was, had := snap.Labels[controlplane.KeyImageRelease]
			snap.Labels[controlplane.KeyImageRelease] = mark
			t.Cleanup(func() {
				if delete(snap.Labels, controlplane.KeyImageRelease); had {
					snap.Labels[controlplane.KeyImageRelease] = was
				}
			})
			images++
		}
	}
	require.Equal(t, 1, images, "the %s", role)
}

// imageOfAnEarlierRelease labels the cluster image as built from an earlier release until t ends.
func imageOfAnEarlierRelease(t *testing.T, e *robotclustertest.Env) {
	t.Helper()
	labelImage(t, e, controlplane.RoleImage, "an-earlier-release")
}

// releaseMarkOf is the release label the install wrote on the cluster image, the mark of the release it renders.
func releaseMarkOf(t *testing.T, e *robotclustertest.Env) string {
	t.Helper()
	for _, snap := range e.Cloud.Snapshots {
		if snap.Labels[controlplane.KeyRole] == string(controlplane.RoleImage) {
			require.NotEmpty(t, snap.Labels[controlplane.KeyImageRelease], "the install labels the cluster image with its release")
			return snap.Labels[controlplane.KeyImageRelease]
		}
	}
	require.Fail(t, "the cluster has no cluster image")
	return ""
}

func TestValidate_NamesTheRollOfARunnerClusterWhoseEveryNodeTheUpdateReplacesByTheReleaseOfEachImageItBootsFrom(t *testing.T) {
	const earlierImage = "an-earlier-release"
	startsEarlier := func(node string) string {
		return "; the replaced node " + node + " starts from an image of an earlier release, so whether the upgrade reboots it is unknown"
	}
	cases := []struct {
		name        string
		nodeImage   string
		workerImage string
		want        func(node, worker string) []contract.Finding
	}{
		{"ImagesOfTheReleaseStartEveryNodeOnItSoNoRollIsNamed", "", "", func(string, string) []contract.Finding { return nil }},
		{"AClusterImageOfAnEarlierReleaseRollsTheReplacedControlPlaneNodeWithItsRebootUnknown", earlierImage, "", func(node, _ string) []contract.Finding {
			return []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 1 of the cluster's 2 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1 and each zone's control-plane nodes first: " +
				node + startsEarlier(node)}}
		}},
		{"AWorkerImageOfAnEarlierReleaseRollsTheReplacedCloudWorkerWithItsRebootUnknown", "", earlierImage, func(_, worker string) []contract.Finding {
			return []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 1 of the cluster's 2 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1 and each zone's control-plane nodes first: " +
				worker + startsEarlier(worker)}}
		}},
		{"ImagesOfAnEarlierReleaseRollBothReplacedNodesWithTheirRebootsUnknown", earlierImage, earlierImage, func(node, worker string) []contract.Finding {
			return []contract.Finding{{Kind: contract.FindingPlan, Text: "the Update gives 2 of the cluster's 2 nodes the release's machine configuration, one node at a time, zone by zone in the order fsn1 and each zone's control-plane nodes first: " +
				node + ", " + worker + "; the replaced nodes " + node + ", " + worker + " start from an image of an earlier release, so whether the upgrade reboots them is unknown"}}
		}},
		{"AWorkerImageNamingNoReleaseAsAnInstallBuildsItLeavesTheRollUnknown", "", "-", func(string, string) []contract.Finding {
			return []contract.Finding{{Kind: contract.FindingPlan, Text: "which nodes the Update gives the release's machine configuration is unknown, since the worker image a replaced Cloud worker boots from names no release it was built from"}}
		}},
		{"AClusterImageNamingNoReleaseLeavesTheRollUnknown", "-", "", func(string, string) []contract.Finding {
			return []contract.Finding{{Kind: contract.FindingPlan, Text: "which nodes the Update gives the release's machine configuration is unknown, since the cluster keeps no one image labelled with the release it was built from, and a replaced control-plane node boots from that image"}}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, _ := settledGateway(t, asRunnerCluster)
			node := e.ByRole(controlplane.RoleNode)
			workers := e.ByRole(controlplane.RoleCloudWorker)
			require.Len(t, node, 1, "the one control-plane node")
			require.Len(t, workers, 1, "the Cloud pool's one worker")
			require.Equal(t, []string{"fsn1", "fsn1"}, []string{node[0].Location, workers[0].Location}, "the nodes' zone")
			replace := []string{robotcluster.Located(robotcluster.ResourceNode, node[0].Location), robotcluster.MemberName(workers[0].Labels[pools.KeyMember])}
			e.Earlier, e.EarlierTalos = map[string]string{}, map[string]string{}
			for _, s := range append(node, workers...) {
				e.Earlier[s.Name], e.EarlierTalos[s.Name] = earlierRelease, earlierTalos
			}
			release := releaseMarkOf(t, e)
			switch tc.nodeImage {
			case "":
			case "-":
				labelImage(t, e, controlplane.RoleImage, "")
			default:
				labelImage(t, e, controlplane.RoleImage, tc.nodeImage)
			}
			switch tc.workerImage {
			case "":
				labelImage(t, e, controlplane.RoleWorkerImage, release)
			case "-":
			default:
				labelImage(t, e, controlplane.RoleWorkerImage, tc.workerImage)
			}
			e.Now = e.Now.Add(time.Minute)
			e.ReportNodes()

			resp, findings := clusterFindings(t, e, runnerClusterManifest, runnerClusterType, replace...)

			assert.ElementsMatch(t, replace, resp.Replaces, "the validate names every node the Update replaces")
			assert.Equal(t, tc.want(node[0].Name, workers[0].Name), findings)
		})
	}
}

func TestValidate_AnswersAnErrorNamingTheFailedReadNeverAnEmptyPlanWhenTheNodesReleasesCannotBeRead(t *testing.T) {
	t.Parallel()
	e, _ := settledGateway(t, asRunnerCluster)
	e.Config.NodeReports = func(context.Context, contract.Desired, string) ([]observe.NodeReport, error) {
		return nil, errors.New("the platform answered 502 to the node reports")
	}
	e.Cluster = robotcluster.New(e.Config)

	status, resp := e.Validate(runnerClusterManifest)

	observed := resp.Resources[runnerClusterType].Observe
	require.NotNil(t, observed, "the validate observes the cluster: %d %s%s", status, resp.Error, resp.StatusDetail)
	assert.Contains(t, observed.Error, "the platform answered 502 to the node reports", "the observe names the failed read")
	assert.Empty(t, observed.Findings, "no plan is answered beside the failed read")
}

// reportedZones is the nodes the newest report reads in each zone.
func reportedZones(e *robotclustertest.Env) map[string][]string {
	zones := map[string][]string{}
	for _, node := range e.Report()["nodes"].([]map[string]any) {
		zones[node["zone"].(string)] = append(zones[node["zone"].(string)], node["name"].(string))
	}
	return zones
}

// rolloutsLanded is each rollout a commit to main wrote, in the order they landed.
func rolloutsLanded(e *robotclustertest.Env) []string {
	var paths []string
	for _, commit := range e.GitHub.Landed(e.Repo()) {
		for _, path := range commit {
			if noderollout.IsPath(path) && !slices.Contains(paths, path) {
				paths = append(paths, path)
			}
		}
	}
	return paths
}

// zoneUpgrade is a cluster built through the hooks whose every node reads another Talos patch release than the kit pins,
// so an upgrade gives each zone in turn the pinned release; after runs once a zone's rollout Job ran.
func zoneUpgrade(t *testing.T, apps map[string]robotclustertest.AppState, after func(e *robotclustertest.Env, zone string)) *robotclustertest.Env {
	t.Helper()
	e := subscribedOnHel1(t)
	e.Apps, e.EarlierTalos = apps, map[string]string{}
	for _, nodes := range reportedZones(e) {
		for _, node := range nodes {
			e.EarlierTalos[node] = earlierTalos
		}
	}
	e.OnZoneRan = func(zone string) { after(e, zone) }
	return e
}

// heldAfterTheFirstZone is the outcome every gate case shares, in which only the first zone moved.
func heldAfterTheFirstZone(t *testing.T, e *robotclustertest.Env, last robotclustertest.Answer, check string) {
	t.Helper()
	require.NoError(t, last.Err(), "the upgrade drive's last answer")
	assert.True(t, last.Pending, "the upgrade drive's last answer waits on the gate: %s", last.Detail)
	require.NotNil(t, last.Observed(robotcluster.ResourceCluster), "the last answer's observe of the cluster")
	waiting := last.Observed(robotcluster.ResourceCluster).StatusDetail
	assert.Contains(t, waiting, "every node of zone "+first+" runs the release's machine configuration", "the cluster's detail names the zone the gate follows")
	assert.Contains(t, waiting, "the next zone waits for the gate after it: "+check, "the cluster's detail names the check the gate fails")
	assert.Equal(t, []string{first}, e.ZonesRun(), "the zones whose rollout Job ran")
	assert.Equal(t, []string{noderollout.Path(e.Release(), first)}, rolloutsLanded(e), "the rollouts the upgrade wrote")
	for zone, nodes := range reportedZones(e) {
		for _, node := range nodes {
			if zone == first {
				assert.NotContains(t, e.EarlierTalos, node, "the Talos of %s in %s, which the upgrade moved first", node, zone)
				continue
			}
			assert.Equal(t, earlierTalos, e.EarlierTalos[node], "the Talos of %s in %s, which the upgrade holds", node, zone)
		}
	}
}

func TestUpgrade_HoldsTheNextZoneNamingTheZoneAndTheCheckWhileAnAppApplicationHealthyAsTheFirstZoneStartedReadsDegradedAfterIt(t *testing.T) {
	t.Parallel()
	e := zoneUpgrade(t, map[string]robotclustertest.AppState{"shop": {Health: "Healthy", Sync: "Synced"}}, func(e *robotclustertest.Env, zone string) {
		if zone == first {
			e.Apps["shop"] = robotclustertest.AppState{Health: "Degraded", Sync: "Synced"}
		}
	})

	_, last := e.Driven("upgrade")

	heldAfterTheFirstZone(t, e, last, "the Application shop (Degraded) read Healthy as the zone started and does not now")
}

func TestUpgrade_SentAgainAfterItStoppedAtTheSecondZoneGivesTheOtherZonesTheReleaseAndRunsTheFirstZonesJobNoSecondTime(t *testing.T) {
	t.Parallel()
	e := zoneUpgrade(t, map[string]robotclustertest.AppState{}, func(e *robotclustertest.Env, zone string) {
		if zone == first {
			e.Apps["component-cilium"] = robotclustertest.AppState{Health: "Healthy", Sync: "OutOfSync"}
		}
	})
	e.Earlier = map[string]string{}
	for _, nodes := range reportedZones(e) {
		for _, node := range nodes {
			e.Earlier[node] = earlierRelease
		}
	}
	_, stopped := e.Driven("upgrade")
	heldAfterTheFirstZone(t, e, stopped, "the kit component Application component-cilium (Healthy, OutOfSync) does not read Healthy and Synced")
	for _, node := range reportedZones(e)[first] {
		require.NotContains(t, e.Earlier, node, "the machine configuration of %s, which the stopped upgrade moved", node)
	}
	require.NotEmpty(t, e.Earlier, "the nodes the stopped upgrade left on the earlier machine configuration")
	e.Apps, e.OnZoneRan = nil, nil

	_, settled := e.Driven("upgrade")

	assert.False(t, settled.Pending, "the settle check once the upgrade is sent again: %s", settled.Detail)
	assert.Equal(t, controlplane.Locations, e.ZonesRun(), "the zones whose rollout Job ran, the first once")
	assert.Empty(t, e.Earlier, "the nodes the newest report reads on an earlier machine configuration")
}

func TestUpgrade_GivesEveryZoneThePinnedTalosWhileAnOpenBaoMemberReadsSealedOnAClusterThatHostsNoPlatform(t *testing.T) {
	t.Parallel()
	e := zoneUpgrade(t, nil, func(e *robotclustertest.Env, zone string) {
		if zone == first {
			e.EditReport = func(report map[string]any) {
				var members []map[string]any
				for i := range 3 {
					members = append(members, map[string]any{"name": fmt.Sprintf("openbao-%d", i), "initialized": true, "sealed": i == 1})
				}
				report["openbao"] = map[string]any{"members": members}
			}
		}
	})

	e.SettledUpgrade()

	assert.Equal(t, controlplane.Locations, e.ZonesRun(), "the zones whose rollout Job ran, in turn")
	assert.Empty(t, e.EarlierTalos, "the nodes the newest report reads on another Talos release")
}

const selfSigned = "curl: (60) SSL certificate problem: self-signed certificate"

// readKubelets has each report read a kubelet self-signed on stuck and on a node at an earlier release's configuration,
// and returns the control-plane nodes whose zone's Job ran with VERIFY_KUBELETS true.
func readKubelets(t *testing.T, e *robotclustertest.Env, stuck string) map[string]bool {
	t.Helper()
	verifying, control := map[string]bool{}, map[string]bool{}
	for _, s := range e.ByRole(controlplane.RoleNode) {
		control[s.Name] = true
	}
	e.EditReport = func(body map[string]any) {
		for _, node := range body["nodes"].([]map[string]any) {
			name := node["name"].(string)
			node["controlPlane"], node["verifiesKubelets"], node["kubeletServing"] = control[name], verifying[name], map[string]any{"verified": true}
			if _, earlier := e.Earlier[name]; earlier || name == stuck {
				node["kubeletServing"] = map[string]any{"verified": false, "error": map[string]any{"exitStatus": 60, "message": selfSigned}}
			}
		}
	}
	e.OnZoneRan = func(zone string) {
		jobs := testutil.Kind(testutil.Documents(t, []byte(e.GitHub.RepoFiles(e.Repo())[noderollout.Path(e.Release(), zone)])), "Job")
		require.Len(t, jobs, 1, "the rollout of %s", zone)
		verify := testutil.ContainerEnv(t, testutil.Field(t, jobs[0], "spec", "template", "spec", "containers", "0"))["VERIFY_KUBELETS"]
		for _, s := range controlplane.ServersIn(e.ByRole(controlplane.RoleNode), zone) {
			if verify == "true" {
				verifying[s.Name] = true
			}
		}
	}
	return verifying
}

func TestUpdate_GivesAClusterWhoseKubeletsAreSelfSignedTheReleaseThenEachAPIServerTheKubeletAuthorityInASecondPassOnceEveryKubeletReadsVerified(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	verifying := readKubelets(t, e, "")
	behind(e)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs, err := e.Settle()

	require.NoError(t, err)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	ran := e.ZonesRun()
	require.Greater(t, len(ran), len(controlplane.Locations), "the zones run: %q", ran)
	assert.Equal(t, controlplane.Locations, ran[:len(controlplane.Locations)], "each zone takes the release before every kubelet reads verified")
	for _, zone := range ran[len(controlplane.Locations):] {
		assert.NotEmpty(t, controlplane.ServersIn(e.ByRole(controlplane.RoleNode), zone), "a second run of %s, which holds no control-plane node", zone)
	}
	for _, s := range e.ByRole(controlplane.RoleNode) {
		assert.True(t, verifying[s.Name], "%s's API server verifies kubelets once every kubelet reads verified", s.Name)
	}
	assert.Empty(t, rollouts(e), "main holds no rollout once every API server verifies kubelets")
	assert.Nil(t, obs.Unhealthy, "the health of a cluster whose every kubelet reads verified")
}

func TestUpdate_GivesNoAPIServerTheKubeletAuthorityWhileANodeStaysUnverifiedAndNamesThatNodeAndWhyInTheClustersHealth(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	stuck := e.Plane().Name("worker")
	verifying := readKubelets(t, e, stuck)
	behind(e)
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()

	obs, err := e.Settle()

	require.NoError(t, err)
	assert.Equal(t, contract.Present, obs.State, obs.StatusDetail)
	assert.Equal(t, controlplane.Locations, e.ZonesRun(), "each zone takes the release once")
	assert.Empty(t, verifying, "an API server verifying kubelets while one reads unverified")
	require.NotNil(t, obs.Unhealthy, "the cluster's health")
	assert.Equal(t, "a node's kubelet serves a certificate the cluster's authority does not verify, so an API server that checks kubelet certificates cannot read that node's logs or run commands on it, and one that does not check them yet starts checking only once every kubelet reads verified; the detail names each node and why, so check that the node's serving certificate request was approved",
		obs.Unhealthy.Cause, "the platform's catalogue lists the cause word for word")
	assert.Contains(t, obs.Unhealthy.Detail, stuck+": "+selfSigned, "the health names the node and why its kubelet reads unverified")
}

func TestObserve_AndHealthReadOfAClusterWhoseKubeletsAllReadVerifiedAndWhoseAPIServersDoNotYetVerifyThemChangeNoNodeAndAskForARedrive(t *testing.T) {
	t.Parallel()
	e := standingCluster(t)
	readKubelets(t, e, "")
	e.Now = e.Now.Add(time.Minute)
	e.ReportNodes()
	from, ran := commitCount(e), e.ZonesRun()

	obs, health := e.Observe(), e.Post("validate")

	assert.Equal(t, contract.Unknown, obs.State, obs.StatusDetail)
	assert.Contains(t, obs.StatusDetail, "reads every kubelet verified while the API server of ", "why the cluster reads unknown")
	assert.True(t, health.Redrive, "the health read's redrive: %s", health.Detail)
	assert.Empty(t, commitsSince(e, from), "the commits a status and a health read made")
	assert.Equal(t, ran, e.ZonesRun(), "the zones a status and a health read rolled")
}
