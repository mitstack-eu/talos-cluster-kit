// A run asked to replace one Cloud worker asks the kit for it once, also when it is killed and started again, and reports what it took.
package main

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	replacedWorker = "cloud-worker/nbg1-1"
	oldWorker      = int64(41)
	newWorker      = int64(47)
)

func TestCLI_TakesAWorkersReplacementOnlyByItsNameAndBesideTheUpdateReadings(t *testing.T) {
	for name, c := range map[string]struct {
		flags []string
		says  string
	}{
		"beside the update readings": {flags: []string{"-every-location", "-update-readings", "-replace", replacedWorker}},
		"on its own":                 {flags: []string{"-every-location", "-replace", replacedWorker}, says: "-replace is read by the update readings, so it takes -update-readings beside it"},
		"beside the outage check": {flags: []string{"-every-location", "-zone-outage-check", "-replace", replacedWorker},
			says: "-replace is read by the update readings, so it takes -update-readings beside it"},
		"a control-plane node": {flags: []string{"-every-location", "-update-readings", "-replace", "node/nbg1"}, says: "-replace takes one Cloud worker, such as cloud-worker/nbg1-1"},
		"a key alone":          {flags: []string{"-every-location", "-update-readings", "-replace", "nbg1-1"}, says: "-replace takes one Cloud worker, such as cloud-worker/nbg1-1"},
		"two workers": {flags: []string{"-every-location", "-update-readings", "-replace", "cloud-worker/nbg1-1,cloud-worker/hel1-1"},
			says: "-replace takes one Cloud worker, such as cloud-worker/nbg1-1"},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs

			code := cli(append([]string{"-label", "mit7286", "-tools-image", testToolsImage}, c.flags...), envWithout(), &stderr,
				func(_ context.Context, in inputs) error {
					got = in
					return nil
				})

			if c.says != "" {
				assert.Equal(t, exitRefused, code, "the exit code of %v", c.flags)
				assert.Contains(t, stderr.String(), c.says, "the refusal of %v", c.flags)
				return
			}
			assert.Equal(t, exitOK, code, "the exit code of %v; stderr: %s", c.flags, stderr.String())
			assert.Equal(t, replacedWorker, got.replace, "the worker of %v", c.flags)
		})
	}
}

func TestCommitRunArgs_PassesTheWorkerToReplace(t *testing.T) {
	got := commitRunArgs(inputs{updateReadings: true, replace: replacedWorker})

	assert.Equal(t, []string{"-replace", replacedWorker, "-update-readings"}, got[len(got)-3:], "the last arguments of a run that replaces a worker")
}

// withWorkers adds a Cloud worker in nbg1 and one in hel1 to w.
func withWorkers(w *outageWorld) *outageWorld {
	w.networkLabels = map[string]string{}
	w.servers[oldWorker] = cloudWorker("nbg1-1")
	w.servers[42] = cloudWorker("hel1-1")
	w.kubeletWrites(oldKubelet)
	w.storePod(outageNamespace, replacedReader, replacedNode, "DaemonSet", outageReader, object{appLabel: outageReader})
	return w
}

func cloudWorker(key string) *worldServer {
	labels := clusterLabels(pools.RoleCloudWorker)
	labels[pools.KeyMember] = key
	location, _, _ := strings.Cut(key, "-")
	return &worldServer{name: "worker-" + key, location: location, address: "10.0.1.1", labels: labels, on: true}
}

// replaces is a run on w that replaces replacedWorker, with the state an earlier run left in dir when that is set.
func (w *outageWorld) replaces(t *testing.T, dir string) *zoneOutage {
	t.Helper()
	z := w.check(t)
	z.in.zoneOutage, z.in.updateReadings, z.in.replace = false, true, replacedWorker
	if dir != "" {
		z.dir = dir
	}
	return z
}

func standing(z *zoneOutage) builtCommits {
	return builtCommits{Stands: z.in.commit, Began: z.in.commit}
}

func (w *outageWorld) do(change func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	change()
}

// kitRecords is what the kit writes on the network when an upgrade names the worker.
func (w *outageWorld) kitRecords() {
	w.networkLabels[controlplane.KeyWorkerReplace+"nbg1-1"] = strconv.FormatInt(oldWorker, 10) + "-" + strconv.FormatInt(time.Now().Unix(), 10)
}

// drains stores the Job the kit drains the worker with, under the name and namespace the kit renders.
func (w *outageWorld) drains(t *testing.T, status object) {
	t.Helper()
	jobs, err := pools.RemovalJobs("nbg1-1", "worker-nbg1-1")
	require.NoError(t, err)
	metadata := testutil.Documents(t, jobs)[0]["metadata"].(map[string]any)
	w.store("/apis/batch/v1/namespaces/"+metadata["namespace"].(string)+"/jobs/"+metadata["name"].(string),
		object{"metadata": object{"name": metadata["name"], "namespace": metadata["namespace"]}, "status": status})
}

func (w *outageWorld) successorStands() {
	w.commits("c0", oldKubelet.heard.Add(40*time.Second))
	w.takesOut("c-out")
	w.successorServes()
	w.kubeletWrites(newKubelet)
}

// successorServes is what Hetzner lists once the kit has built the worker again.
func (w *outageWorld) successorServes() {
	delete(w.servers, oldWorker)
	w.servers[newWorker] = cloudWorker("nbg1-1")
	delete(w.networkLabels, controlplane.KeyWorkerReplace+"nbg1-1")
}

// onceSaid is closed once z says text.
func onceSaid(z *zoneOutage, text string) <-chan struct{} {
	said, say := make(chan struct{}), z.results.say
	z.results.say = func(format string, args ...any) {
		say(format, args...)
		if said != nil && strings.Contains(format, text) {
			close(said)
			said = nil
		}
	}
	return said
}

func await(t *testing.T, what string, happened <-chan struct{}) {
	t.Helper()
	select {
	case <-happened:
	case <-time.After(10 * time.Second):
		require.Fail(t, "never came: "+what)
	}
}

func namesToKit(t *testing.T, z *zoneOutage) []string {
	t.Helper()
	names, err := z.replace(t.Context())
	require.NoError(t, err)
	return names
}

// killed is a run on w that named the worker to the kit and then ended without a word.
func (w *outageWorld) killed(t *testing.T) *zoneOutage {
	t.Helper()
	z := w.replaces(t, "")
	require.NoError(t, z.start(t.Context(), standing(z)))
	require.Equal(t, []string{replacedWorker}, namesToKit(t, z), "what the killed run named")
	z.stopFollowing()
	z.watched.stop()
	return z
}

func (w *outageWorld) endReplacement(t *testing.T, z *zoneOutage) error {
	t.Helper()
	z.updated(t.Context())
	a, err := z.open(t.Context())
	require.NoError(t, err)
	z.replaced(t.Context(), a, true)
	return z.end(t.Context(), nil)
}

func TestReplacement_AsksTheKitOnceAndReportsTheServersTheDrainTheWholeTimeAndTheSpread(t *testing.T) {
	w := withWorkers(newOutageWorld(t))
	z := w.replaces(t, "")
	drainBegan, drainEnded := onceSaid(z, "the drain of %s began"), onceSaid(z, "the drain of %s ended")
	require.NoError(t, z.start(t.Context(), standing(z)))

	first := namesToKit(t, z)
	w.do(w.kitRecords)
	second := namesToKit(t, z)
	began := time.Now().Truncate(time.Second).Add(time.Second).UTC()
	w.do(func() { w.drains(t, object{"startTime": began.Format(time.RFC3339)}) })
	await(t, "the drain's beginning", drainBegan)
	w.do(func() {
		w.drains(t, object{"startTime": began.Format(time.RFC3339), "completionTime": began.Add(95 * time.Second).Format(time.RFC3339)})
	})
	await(t, "the drain's end", drainEnded)
	w.do(w.successorStands)
	third := namesToKit(t, z)
	err := w.endReplacement(t, z)

	require.NoError(t, err, "the run's end; it said:\n%s", w.said())
	assert.Equal(t, [][]string{{replacedWorker}, nil, nil}, [][]string{first, second, third}, "the workers each call to the kit names")
	assert.Contains(t, w.said(), "cloud-worker/nbg1-1 runs on server 47 in place of server 41", "the servers")
	assert.Contains(t, w.said(), "the drain of cloud-worker/nbg1-1 took 95.0s", "the drain")
	assert.Contains(t, w.said(), "the whole replacement of cloud-worker/nbg1-1 took ", "the whole time")
	assert.Contains(t, w.said(), "ready pods in each location after the replacement", "the spread")
	assert.Contains(t, w.said(), "during the Update, the page over http through nbg1", "the reads from outside")
	assert.NoFileExists(t, z.replacementFile(), "a later run may replace the worker again")
}

func TestReplacement_StartedAgainAfterAKillCarriesOnWithoutBeginningASecondOne(t *testing.T) {
	for name, c := range map[string]struct {
		killedWhen func(t *testing.T, w *outageWorld)
		names      []string
	}{
		"before the kit recorded it": {func(*testing.T, *outageWorld) {}, []string{replacedWorker}},
		"while the worker drained": {func(t *testing.T, w *outageWorld) {
			w.kitRecords()
			w.drains(t, object{"startTime": time.Now().UTC().Format(time.RFC3339)})
		}, nil},
		"with the old server gone and no new one": {func(_ *testing.T, w *outageWorld) {
			w.kitRecords()
			delete(w.servers, oldWorker)
		}, nil},
		"with the new server there": {func(_ *testing.T, w *outageWorld) { w.successorStands() }, nil},
	} {
		t.Run(name, func(t *testing.T) {
			w := withWorkers(newOutageWorld(t))
			dir := w.killed(t).dir
			w.do(func() { c.killedWhen(t, w) })
			z := w.replaces(t, dir)

			require.NoError(t, z.start(t.Context(), standing(z)), "the second start")
			names := namesToKit(t, z)
			if names != nil {
				w.do(w.kitRecords)
			}
			after := namesToKit(t, z)
			w.do(w.successorStands)
			err := w.endReplacement(t, z)

			require.NoError(t, err, "the second run's end; it said:\n%s", w.said())
			assert.Equal(t, c.names, names, "what the second run names")
			assert.Nil(t, after, "what it names once the kit has recorded the replacement")
			assert.Contains(t, w.said(), "cloud-worker/nbg1-1 runs on server 47 in place of server 41", "the servers")
			assert.Contains(t, w.said(), "over 2 starts of this run", "the whole time covers both runs")
		})
	}
}

func TestReplacement_StartedAgainWhileItsReadsCannotBeTakenSaysSoAndCarriesOn(t *testing.T) {
	w := withWorkers(newOutageWorld(t))
	dir := w.killed(t).dir
	w.do(func() {
		w.kitRecords()
		delete(w.servers, oldWorker)
		w.broken["the readers log nothing"] = true
	})
	z := w.replaces(t, dir)
	z.times.firstAnswer = 200 * time.Millisecond

	err := z.start(t.Context(), standing(z))
	w.do(w.successorStands)
	end := w.endReplacement(t, z)

	require.NoError(t, err, "the second start goes on to the kit")
	assert.ErrorContains(t, end, "NOT TAKEN: the reads while cloud-worker/nbg1-1 is replaced: ", "the run's result")
	assert.Contains(t, w.said(), "cloud-worker/nbg1-1 runs on server 47 in place of server 41", "the servers")
}

func TestReplacement_KilledDuringTheChecksThatFollowItIsReportedAgainAndNotBegunAgain(t *testing.T) {
	w := withWorkers(newOutageWorld(t))
	killed := w.killed(t)
	w.do(w.successorStands)
	stopped, stop := context.WithCancel(t.Context())
	killed.updated(stopped)
	a, err := killed.open(stopped)
	require.NoError(t, err)
	killed.replaced(stopped, a, true)
	stop()
	_ = killed.end(stopped, errors.New("the run was stopped"))
	z := w.replaces(t, killed.dir)

	require.NoError(t, z.start(t.Context(), standing(z)), "the second start")
	names := namesToKit(t, z)

	assert.Nil(t, names, "what the second run names")
	assert.NoError(t, w.endReplacement(t, z), "the second run's end")
}

func TestReplacement_IsRefusedBeforeTheKitIsCalled(t *testing.T) {
	for name, c := range map[string]struct {
		before func(w *outageWorld)
		built  func(z *zoneOutage) builtCommits
		left   *workerReplacement
		says   string
	}{
		"a worker the cluster does not have": {before: func(w *outageWorld) { delete(w.servers, oldWorker) },
			says: "the cluster has no cloud-worker/nbg1-1; it has cloud-worker/hel1-1"},
		"a cluster at another commit": {built: func(*zoneOutage) builtCommits { return builtCommits{Stands: "older"} },
			says: "-replace is read on its own, so it takes a cluster that already stands at "},
		"beside the unfinished replacement of another worker": {left: &workerReplacement{Worker: "cloud-worker/hel1-1", Old: 42},
			says: "an earlier run's replacement of cloud-worker/hel1-1 is unfinished, so run it with -replace cloud-worker/hel1-1 first"},
		"a replacement the kit withdrew": {left: &workerReplacement{Worker: replacedWorker, Old: oldWorker, Recorded: true},
			says: "the kit withdrew the replacement of cloud-worker/nbg1-1, which still runs on server 41; start the run again to ask for a new one"},
	} {
		t.Run(name, func(t *testing.T) {
			w := withWorkers(newOutageWorld(t))
			if c.before != nil {
				c.before(w)
			}
			z := w.replaces(t, "")
			if c.left != nil {
				require.NoError(t, writeJSON(z.replacementFile(), c.left))
			}
			built := standing(z)
			if c.built != nil {
				built = c.built(z)
			}

			err := z.start(t.Context(), built)

			assert.ErrorContains(t, err, c.says)
			assert.Nil(t, z.watched, "the reads, which begin with the replacement")
			if c.left != nil && c.left.Recorded {
				assert.NoFileExists(t, z.replacementFile(), "the withdrawn replacement is over")
			}
		})
	}
}

func TestReplacement_FailsTheRunThatEndsWithTheOldServerOrWithTwoInstancesInOneLocation(t *testing.T) {
	for name, c := range map[string]struct {
		broken   []string
		replaced bool
		says     string
	}{
		"the old server still there":    {nil, false, "FAILED: cloud-worker/nbg1-1 still runs on server 41"},
		"two instances in one location": {[]string{"front piled up"}, true, "FAILED: the Deployment web/front does not have a ready pod in every location after the replacement"},
	} {
		t.Run(name, func(t *testing.T) {
			w := withWorkers(newOutageWorld(t, c.broken...))
			z := w.replaces(t, "")
			require.NoError(t, z.start(t.Context(), standing(z)))
			require.True(t, slices.Contains(namesToKit(t, z), replacedWorker), "what the run named")
			if c.replaced {
				w.do(w.successorStands)
			}

			assert.ErrorContains(t, w.endReplacement(t, z), c.says)
		})
	}
}
