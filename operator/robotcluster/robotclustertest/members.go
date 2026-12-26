package robotclustertest

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/require"
)

// DrainHeldLine is the line the kit's drain script ends an attempt a disruption budget holds with, as a report carries it.
const DrainHeldLine = "drain: pod shop/web-0 waits on a disruption budget in namespace shop: The disruption budget web needs 1 healthy pods and has 1 currently"

// drainJobPrefix opens the name of a Cloud worker's drain Job, which the pool's key ends.
const drainJobPrefix = "mitstack-drain-"

// members is what TrackMembers keeps of the running cluster: each control-plane node's etcd member and Node object, and
// the location each ran in.
type members struct {
	etcd, objects map[string]bool
	zones         map[string]string
	// holders is whose member and Node object stand under each node's name.
	holders map[string]testutil.NodeHolder
	// removals holds each etcd removal Job Argo CD holds, which runs once, as Argo CD creates it.
	removals map[string]bool
	// removedStanding holds each server that stood while a Job removed its member and Node object.
	removedStanding []int64
}

type heldDrain struct {
	began    time.Time
	attempts int
	timeout  time.Duration
}

// DrainLimits reads the attempts and the timeout of each attempt of the drain Job content holds.
func DrainLimits(t *testing.T, content []byte) (int, time.Duration) {
	t.Helper()
	job := testutil.Kind(testutil.Documents(t, content), "Job")
	require.Len(t, job, 1, "the drain file's Jobs")
	backoff, err := strconv.Atoi(fmt.Sprint(testutil.Field(t, job[0], "spec", "backoffLimit")))
	require.NoError(t, err, "the drain Job's backoffLimit")
	timeout, err := time.ParseDuration(testutil.ContainerEnv(t, testutil.Field(t, job[0], "spec", "template", "spec", "containers", "0"))["DRAIN_TIMEOUT"])
	require.NoError(t, err, "the drain Job's DRAIN_TIMEOUT")
	return backoff + 1, timeout
}

// playMembers registers each running control-plane node's member and Node object, then runs each etcd removal Job
// Argo CD newly holds, which removes its node's unless it spares a successor's.
func (e *Env) playMembers(files map[string][]byte) {
	if !e.TrackMembers {
		return
	}
	m := &e.members
	if m.etcd == nil {
		m.etcd, m.objects, m.zones, m.removals = map[string]bool{}, map[string]bool{}, map[string]string{}, map[string]bool{}
		m.holders = map[string]testutil.NodeHolder{}
	}
	for _, node := range e.ByRole(controlplane.RoleNode) {
		if node.Status == controlplane.ServerRunning {
			m.etcd[node.Name], m.objects[node.Name], m.zones[node.Name] = true, true, node.Location
			m.holders[node.Name] = testutil.NodeHolder{Server: node.ID, Heard: e.Now}
		}
	}
	if files == nil {
		return
	}
	held := map[string]bool{}
	for path, content := range files {
		if !etcd.IsRemovalPath(path) || content == nil {
			continue
		}
		job := strings.TrimSuffix(strings.TrimPrefix(path, etcd.RemovalDir), ".yaml")
		held[job] = true
		if m.removals[job] {
			continue
		}
		hostname := strings.TrimPrefix(job, etcd.JobName(""))
		if e.removalSpares(content, hostname) {
			continue
		}
		delete(m.etcd, hostname)
		delete(m.objects, hostname)
		for _, node := range e.ByRole(controlplane.RoleNode) {
			if node.Name == hostname {
				m.removedStanding = append(m.removedStanding, node.ID)
			}
		}
	}
	m.removals = held
}

// removalSpares is whether the removal Job content holds leaves hostname's member and Node object alone, as its script
// does when another member than the one it names holds the hostname, or a kubelet wrote after the report it names.
func (e *Env) removalSpares(content []byte, hostname string) bool {
	job := testutil.Kind(testutil.Documents(e.T, content), "Job")[0]
	spec, _ := job["spec"].(map[string]any)
	template, _ := spec["template"].(map[string]any)
	pod, _ := template["spec"].(map[string]any)
	return e.members.holders[hostname].SparedBy(containerEnv(pod, "containers"), e.members.etcd[hostname])
}

// CommitsOf is each write and take-out of a path kept selects, in commit order.
func (e *Env) CommitsOf(kept func(string) bool) (out []string) {
	for _, c := range e.GitHub.Commits(e.Repo()) {
		for _, path := range c.Written {
			if kept(path) {
				out = append(out, "write "+path)
			}
		}
		for _, path := range c.TakenOut {
			if kept(path) {
				out = append(out, "delete "+path)
			}
		}
	}
	return out
}

// NewestMembers reads the newest report through report.Read, as the kit's redundancy guard does.
func (e *Env) NewestMembers() []report.Member {
	e.T.Helper()
	read := report.Read{Body: e.Reports[len(e.Reports)-1].Body}
	etcdMembers, err := read.EtcdMembers()
	require.NoError(e.T, err)
	openBao, _, err := read.OpenBaoMembers()
	require.NoError(e.T, err)
	return append(etcdMembers, openBao...)
}

// trackedNodes is the control-plane nodes and etcd members a report of a cluster TrackMembers plays reads.
func (e *Env) trackedNodes(add func(name, zone string, ready bool)) (etcdMembers []map[string]any) {
	running := map[string]bool{}
	for _, node := range e.ByRole(controlplane.RoleNode) {
		running[node.Name] = node.Status == controlplane.ServerRunning
	}
	for _, name := range slices.Sorted(maps.Keys(e.members.objects)) {
		add(name, e.members.zones[name], running[name])
	}
	for _, name := range slices.Sorted(maps.Keys(e.members.etcd)) {
		etcdMembers = append(etcdMembers, map[string]any{"id": e.members.holders[name].MemberID(), "hostname": name, "healthy": running[name] && name != e.EtcdDown})
	}
	return etcdMembers
}

// holdDrains starts the clock of each held drain Job Argo CD newly holds.
func (e *Env) holdDrains(files map[string][]byte) {
	for path, content := range files {
		job := strings.TrimSuffix(strings.TrimPrefix(path, etcd.RemovalDir), ".yaml")
		key, drains := strings.CutPrefix(job, drainJobPrefix)
		if !pools.IsRemovalPath(path) || !drains || content == nil || !slices.Contains(e.HeldDrains, key) {
			continue
		}
		if _, began := e.drains[job]; !began {
			attempts, timeout := DrainLimits(e.T, content)
			if e.drains == nil {
				e.drains = map[string]heldDrain{}
			}
			e.drains[job] = heldDrain{began: e.Now, attempts: attempts, timeout: timeout}
		}
	}
}

// DrainFailures counts the attempts of the held drain Job named job that have failed by now.
func (e *Env) DrainFailures(job string) int {
	d, held := e.drains[job]
	if !held {
		return 0
	}
	return min(d.attempts, int(e.Now.Sub(d.began)/d.timeout))
}

// drainHealth is the health Argo CD reads of the held drain Job named job: progressing while an attempt remains.
func (e *Env) drainHealth(job string) (string, bool) {
	d, held := e.drains[job]
	if !held {
		return "", false
	}
	if e.DrainFailures(job) == d.attempts {
		return report.JobFailed, true
	}
	return "Progressing", true
}

// failedDrainPods is a failed pod for each held drain Job an attempt of which has failed.
func (e *Env) failedDrainPods(node string) (pods []map[string]any) {
	for _, job := range slices.Sorted(maps.Keys(e.drains)) {
		if e.DrainFailures(job) > 0 {
			pods = append(pods, map[string]any{"namespace": nodeconfig.TalosAPINamespace, "name": job + "-x7k2q", "node": node, "phase": "Failed",
				"containers": []any{map[string]any{"name": "drain", "message": DrainHeldLine}}})
		}
	}
	return pods
}

// RemovedStanding is each server that stood while a Job removed its etcd member and Node object.
func (e *Env) RemovedStanding() []int64 { return slices.Clone(e.members.removedStanding) }

// FewestServing is the fewest etcd members any report read healthy.
func (e *Env) FewestServing() int { return e.fewestServing }

// RemovedWhileRunning reports whether a removal Job deleted a Cloud worker's Node object while its server ran.
func (e *Env) RemovedWhileRunning() bool { return e.removedRunning }
