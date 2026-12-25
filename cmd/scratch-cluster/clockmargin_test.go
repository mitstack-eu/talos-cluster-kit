// A run that replaces a Cloud worker prints how far the listing its removal Job judges by lies from both kubelets' heartbeats.
package main

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

const (
	replacedNode   = "worker-nbg1-1"
	replacedReader = "reader-" + replacedNode
	removalFile    = "cluster/mitstack-remove-node-nbg1-1.yaml"
)

// worldCommit is one commit that touched a file; without content it took the file out.
type worldCommit struct {
	sha, path, content string
	at                 time.Time
}

// kubelet is what a worker's kubelet wrote to its Node object.
type kubelet struct {
	uid, boot      string
	created, heard time.Time
}

func (k kubelet) node() object {
	ready := readyIs(true)[0].(object)
	if !k.heard.IsZero() {
		ready["lastHeartbeatTime"] = k.heard.UTC().Format(time.RFC3339)
	}
	return object{"metadata": object{"name": replacedNode, "uid": k.uid, "creationTimestamp": k.created.UTC().Format(time.RFC3339),
		"labels": object{components.ZoneLabel: "nbg1"}}, "status": object{"nodeInfo": object{"bootID": k.boot}, "conditions": []any{ready}}}
}

// kubeletWrites takes w.mu as held, or w as not served yet.
func (w *outageWorld) kubeletWrites(k kubelet) { w.store("/api/v1/nodes/"+replacedNode, k.node()) }

var listedAt = regexp.MustCompile(`(LISTED_AT\s+value: )"[^"]*"`)

// commits puts the worker's removal file, listed at that time and rendered as the kit renders it, into the repository.
func (w *outageWorld) commits(sha string, listed time.Time) {
	jobs, err := pools.RemovalJobs("nbg1-1", replacedNode)
	if err != nil {
		panic(err)
	}
	content := listedAt.ReplaceAllString(string(jobs), `$1"`+listed.UTC().Format(time.RFC3339)+`"`)
	w.history = append(w.history, worldCommit{sha: sha, path: removalFile, content: content, at: time.Now()})
}

func (w *outageWorld) takesOut(sha string) {
	w.history = append(w.history, worldCommit{sha: sha, path: removalFile, at: time.Now()})
}

// removalJobEnds stores the ended pod of the removal Job.
func (w *outageWorld) removalJobEnds() {
	name := "mitstack-remove-node-nbg1-1-x7k2p"
	w.store("/api/v1/namespaces/"+nodeconfig.TalosAPINamespace+"/pods/"+name, object{"metadata": object{"name": name,
		"namespace": nodeconfig.TalosAPINamespace, "creationTimestamp": time.Now().Add(time.Second).UTC().Format(time.RFC3339),
		"labels": object{"job-name": "mitstack-remove-node-nbg1-1"}}, "status": object{"phase": "Succeeded"}})
}

func today(clock string) time.Time {
	t, err := time.Parse(time.RFC3339, "2026-12-25T"+clock+"Z")
	if err != nil {
		panic(err)
	}
	return t
}

var (
	oldKubelet = kubelet{uid: "uid-old", boot: "boot-old", created: today("08:00:00"), heard: today("12:00:00")}
	newKubelet = kubelet{uid: "uid-new", boot: "boot-new", created: today("12:01:58"), heard: today("12:02:00")}
)

func TestReplacement_PrintsTheListingBothHeartbeatsTheRemovalJobsOutputAndTheSuccessorsClock(t *testing.T) {
	for name, c := range map[string]struct {
		successor kubelet
		listed    []string
		says      []string
	}{
		"a Node object of its own": {newKubelet, []string{"12:00:40"}, []string{
			"commit c0 put the removal of worker-nbg1-1 into the repository, its server listed off or gone at 12:00:40 UTC, and commit c-out took it out",
			"the successor's first heartbeat came 80.0s after the listing of 12:00:40 UTC, and the old kubelet's last one 40.0s before it",
			"the last heartbeat of the old kubelet was at 12:00:00 UTC, in the Node object uid-old with the boot id boot-old, created at 08:00:00 UTC",
			"the first heartbeat of the successor was at 12:02:00 UTC, in the Node object uid-new with the boot id boot-new, created at 12:01:58 UTC"}},
		"the old Node object under a new boot id": {kubelet{uid: "uid-old", boot: "boot-new", created: today("08:00:00"), heard: today("12:02:00")},
			[]string{"12:00:40"}, []string{"the successor's kubelet took over the old Node object uid-old, whose boot id went from boot-old to boot-new"}},
		"a removal written twice": {newKubelet, []string{"12:00:40", "12:01:40"}, []string{
			"commit c0 put the removal of worker-nbg1-1 into the repository, its server listed off or gone at 12:00:40 UTC, and commit c1 replaced it",
			"the successor's first heartbeat came 80.0s after the listing of 12:00:40 UTC",
			"the successor's first heartbeat came 20.0s after the listing of 12:01:40 UTC, and the old kubelet's last one 100.0s before it"}},
	} {
		t.Run(name, func(t *testing.T) {
			w := withWorkers(newOutageWorld(t))
			w.readerLog = func(pod string) string {
				read := func(at time.Time) string { return fmt.Sprintf("READ %d outbound 200 0 404\n", at.UnixMilli()) }
				if pod == replacedReader {
					return read(today("12:09:07").Add(300 * time.Millisecond))
				}
				return read(time.Now().Add(-30*time.Second)) + read(time.Now())
			}
			w.history = append(w.history, worldCommit{sha: "earlier", path: removalFile, at: time.Now().Add(-time.Hour)})
			z := w.replaces(t, "")
			came, said := onceSaid(z, "the Node object of %s is now"), onceSaid(z, "the removal Job's pod %s said")
			require.NoError(t, z.start(t.Context(), standing(z)))
			namesToKit(t, z)
			w.do(func() {
				w.successorServes()
				w.kubeletWrites(c.successor)
				for i, listed := range c.listed {
					w.commits(fmt.Sprintf("c%d", i), today(listed))
				}
				w.takesOut("c-out")
				w.removalJobEnds()
			})
			await(t, "the successor's Node object", came)
			await(t, "the removal Job's output", said)
			later := c.successor
			later.heard = later.heard.Add(5 * time.Minute)
			w.do(func() { w.kubeletWrites(later) })

			require.NoError(t, w.endReplacement(t, z), "the run's end; it said:\n%s", w.said())

			for _, says := range append(c.says, "the removal Job's pod mitstack-remove-node-nbg1-1-x7k2p said: node \"worker-nbg1-1\" deleted",
				"the clock of worker-nbg1-1 read 12:09:07.5 UTC or later when this machine's read between ") {
				assert.Contains(t, w.said(), says)
			}
			assert.NotContains(t, w.said(), "commit earlier", "a removal of an earlier replacement")
		})
	}
}

func TestReplacement_FailsWhenTheListingDoesNotTellTheTwoKubeletsApart(t *testing.T) {
	for name, c := range map[string]struct {
		listed, says string
	}{
		"the successor was heard before the listing": {"12:02:00", "FAILED: the successor's first heartbeat came 0.0s after the listing of 12:02:00 UTC"},
		"the old worker was heard after the listing": {"11:59:50", "FAILED: the successor's first heartbeat came 130.0s after the listing of 11:59:50 UTC, and the old kubelet's last one -10.0s before it"},
	} {
		t.Run(name, func(t *testing.T) {
			w := withWorkers(newOutageWorld(t))
			z := w.replaces(t, "")
			require.NoError(t, z.start(t.Context(), standing(z)))
			namesToKit(t, z)
			w.do(func() {
				w.successorServes()
				w.kubeletWrites(newKubelet)
				w.commits("c0", today(c.listed))
			})

			err := w.endReplacement(t, z)

			assert.ErrorContains(t, err, c.says)
			assert.Contains(t, w.said(), "and it is still there", "a removal no commit took out")
		})
	}
}

func TestReplacement_SaysWhichPartOfTheMarginItCouldNotRead(t *testing.T) {
	for name, c := range map[string]struct {
		change func(w *outageWorld)
		says   string
	}{
		"no removal was ever committed": {func(w *outageWorld) { w.kubeletWrites(newKubelet) },
			"NOT TAKEN: how far the listing lies from both heartbeats: the repository held no removal of worker-nbg1-1 since "},
		"no new kubelet was heard": {func(w *outageWorld) { w.commits("c0", today("12:00:40")) },
			"NOT TAKEN: how far the listing lies from both heartbeats: no run saw a heartbeat of the successor"},
		"no reader runs on the successor": {func(w *outageWorld) {
			w.kubeletWrites(newKubelet)
			w.commits("c0", today("12:00:40"))
			delete(w.objects, "/api/v1/namespaces/"+outageNamespace+"/pods/"+replacedReader)
		}, "NOT TAKEN: the clock of worker-nbg1-1: no reader runs on it"},
	} {
		t.Run(name, func(t *testing.T) {
			w := withWorkers(newOutageWorld(t))
			z := w.replaces(t, "")
			require.NoError(t, z.start(t.Context(), standing(z)))
			namesToKit(t, z)
			w.do(func() {
				w.successorServes()
				c.change(w)
			})

			assert.ErrorContains(t, w.endReplacement(t, z), c.says)
		})
	}
}

func TestWorkerReplacement_SeesTheOldKubeletsLastHeartbeatAndTheFirstOfEachLaterOne(t *testing.T) {
	var r workerReplacement
	unheard := newKubelet
	unheard.heard = time.Time{}
	beat := func(k kubelet, clock string) kubelet {
		k.heard = today(clock)
		return k
	}
	seen := func(k kubelet) (node kubeObject) {
		raw, err := json.Marshal(k.node())
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &node))
		return node
	}

	var began []bool
	for _, k := range []kubelet{oldKubelet, beat(oldKubelet, "12:00:20"), unheard, beat(newKubelet, "12:02:00"), beat(newKubelet, "12:07:00")} {
		began = append(began, r.see(seen(k), today("12:10:00")))
	}

	assert.Equal(t, []bool{true, false, false, true, false}, began, "what began a kubelet's own heartbeats")
	require.Len(t, r.Nodes, 2, "the kubelets")
	assert.Equal(t, today("12:00:20"), r.Nodes[0].Last, "the old kubelet's last heartbeat")
	assert.Equal(t, today("12:02:00"), r.Nodes[1].First, "the successor's first heartbeat")
	assert.Equal(t, "uid-new boot-new", strings.Join([]string{r.Nodes[1].UID, r.Nodes[1].Boot}, " "), "the successor's Node object")
}
