package main

// A run may replace one named Cloud worker, and keeps in its state what it asked for until a run has reported it, so a
// run that is killed and started again carries the same replacement on.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

const (
	replacementStateFile = "worker-replacement.json"
	// drainJobPrefix followed by a worker's key is the name the kit gives the Job that drains it.
	drainJobPrefix = "mitstack-drain-"
)

var workerName = regexp.MustCompile(`^` + robotcluster.MemberName("") + `[a-z0-9]+-[0-9]+$`)

// workerReplacement is the one replacement a run asked the kit for.
type workerReplacement struct {
	Worker string `json:"worker"`
	// Node is the name of the worker's node, which its successor takes.
	Node  string    `json:"node"`
	Old   int64     `json:"old"`
	Asked time.Time `json:"asked"`
	// Starts is how many runs have worked on it.
	Starts int `json:"starts"`
	// Recorded is set once the network held the kit's own record of it, from when on no call names the worker again.
	Recorded   bool      `json:"recorded"`
	DrainBegan time.Time `json:"drainBegan"`
	DrainEnded time.Time `json:"drainEnded"`
	// Nodes are the kubelets that wrote to a Node object of that name, the old worker's first.
	Nodes []kubeletSeen `json:"nodes"`
}

// replacing is the run's hold on a replacement, whose drain is read beside the calls to the kit.
type replacing struct {
	mu sync.Mutex
	workerReplacement
	// underWay is set when the run found the replacement begun already.
	underWay bool
	reported bool
	// said are the pods of the removal Job whose log the run printed.
	said         map[string]bool
	endFollowing func()
}

func checkReplaceFlag(in inputs) []string {
	switch {
	case in.replace == "":
		return nil
	case !workerName.MatchString(in.replace):
		return []string{"-replace takes one Cloud worker, such as " + robotcluster.MemberName("nbg1-1")}
	case !in.updateReadings:
		return []string{"-replace is read by the update readings, so it takes -update-readings beside it"}
	}
	return nil
}

func (z *zoneOutage) replacementFile() string { return filepath.Join(z.dir, replacementStateFile) }

// workerServer is a worker's server, whose name is its node's.
type workerServer struct {
	id   int64
	node string
}

// cloudWorkers are the cluster's Cloud workers' servers by the name an upgrade knows each worker by.
func (z *zoneOutage) cloudWorkers(ctx context.Context) (map[string]workerServer, error) {
	selector := clusterSelector(z.in) + "," + controlplane.KeyRole + "=" + string(pools.RoleCloudWorker)
	servers, err := z.hc.Server.AllWithOpts(ctx, hcloud.ServerListOpts{ListOpts: hcloud.ListOpts{LabelSelector: selector}})
	if err != nil {
		return nil, fmt.Errorf("reading the cluster's Cloud workers: %w", err)
	}
	workers := map[string]workerServer{}
	for _, s := range servers {
		if z.in.label.ownsHetznerResource(s.Labels) {
			workers[robotcluster.MemberName(s.Labels[pools.KeyMember])] = workerServer{id: s.ID, node: s.Name}
		}
	}
	return workers, nil
}

func (z *zoneOutage) replacementRecorded(ctx context.Context) (bool, error) {
	networks, err := z.hc.Network.AllWithOpts(ctx, hcloud.NetworkListOpts{ListOpts: hcloud.ListOpts{LabelSelector: clusterSelector(z.in)}})
	if err != nil {
		return false, fmt.Errorf("reading which replacements the cluster's network records: %w", err)
	}
	record := controlplane.KeyWorkerReplace + strings.TrimPrefix(z.in.replace, robotcluster.MemberName(""))
	return slices.ContainsFunc(networks, func(n *hcloud.Network) bool { return n.Labels[record] != "" }), nil
}

// openReplacement takes up the replacement an earlier run left, or prepares a new one, and refuses what no run can
// replace.
func (z *zoneOutage) openReplacement(ctx context.Context, built builtCommits) error {
	if z.in.replace == "" {
		return nil
	}
	if built.Stands != z.in.commit {
		return cannotRead("-replace is read on its own, so it takes a cluster that already stands at " + z.in.commit)
	}
	left, err := readJSON[workerReplacement](z.replacementFile())
	if err != nil {
		return err
	}
	if left.Worker != "" && left.Worker != z.in.replace {
		return cannotRead(fmt.Sprintf("an earlier run's replacement of %s is unfinished, so run it with -replace %s first", left.Worker, left.Worker))
	}
	workers, err := z.cloudWorkers(ctx)
	if err != nil {
		return err
	}
	recorded, err := z.replacementRecorded(ctx)
	if err != nil {
		return err
	}
	server, held := workers[z.in.replace]
	switch {
	case left.Worker == "" && !held:
		return cannotRead(fmt.Sprintf("the cluster has no %s; it has %s", z.in.replace, strings.Join(slices.Sorted(maps.Keys(workers)), ", ")))
	case left.Worker == "":
		left = workerReplacement{Worker: z.in.replace, Node: server.node, Old: server.id}
	case left.Recorded && !recorded && server.id == left.Old:
		return errors.Join(cannotRead(fmt.Sprintf("the kit withdrew the replacement of %s, which still runs on server %d; start the run again to ask for a new one",
			left.Worker, left.Old)), os.Remove(z.replacementFile()))
	}
	left.Starts++
	z.replacing = &replacing{workerReplacement: left, underWay: recorded || server.id != left.Old, said: map[string]bool{}, endFollowing: func() {}}
	return nil
}

// replace names the worker for the kit's next call, and names none once the kit has recorded the replacement, since the
// kit carries that on itself and refuses the name of a worker whose server is gone.
func (z *zoneOutage) replace(ctx context.Context) ([]string, error) {
	if z == nil || z.replacing == nil {
		return nil, nil
	}
	r := z.replacing
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.Recorded {
		return nil, nil
	}
	workers, err := z.cloudWorkers(ctx)
	if err != nil {
		return nil, err
	}
	recorded, err := z.replacementRecorded(ctx)
	if err != nil {
		return nil, err
	}
	r.Recorded = recorded || workers[r.Worker].id != r.Old
	if r.Asked.IsZero() {
		r.Asked = time.Now().UTC()
	}
	if err := writeJSON(z.replacementFile(), r.workerReplacement); err != nil || r.Recorded {
		return nil, err
	}
	return []string{r.Worker}, nil
}

// followReplacement notes when the Job that drains the worker began and ended, what the removal Job said and which
// kubelet wrote to the Node object, since the kit takes both Jobs out afterwards and a kubelet writes over its heartbeat.
func (z *zoneOutage) followReplacement(ctx context.Context) {
	z.readNodeNow(ctx)
	ctx, cancel := context.WithCancel(ctx)
	var following sync.WaitGroup
	z.replacing.endFollowing = func() {
		cancel()
		following.Wait()
	}
	following.Go(func() {
		_ = z.follow(ctx, "/apis/batch/v1/namespaces/"+nodeconfig.TalosAPINamespace+"/jobs"+named(drainJobPrefix+z.replacing.key()), z.readDrain)
	})
	following.Go(func() { _ = z.follow(ctx, "/api/v1/nodes"+named(z.replacing.Node), z.readNode) })
	following.Go(func() { z.followRemovals(ctx) })
}

// keepReplacement writes down what the run saw, once it has asked for the replacement; r.mu is held.
func (z *zoneOutage) keepReplacement() {
	if z.replacing.Asked.IsZero() {
		return
	}
	if err := writeJSON(z.replacementFile(), z.replacing.workerReplacement); err != nil {
		z.results.reading("keeping what the run saw of the replacement: %v", err)
	}
}

func (z *zoneOutage) readDrain(job kubeObject) bool {
	r := z.replacing
	r.mu.Lock()
	defer r.mu.Unlock()
	// Kubernetes gives whole seconds, and an earlier replacement's Job may still be there.
	if r.Asked.IsZero() || job.Status.StartTime.Before(r.Asked.Truncate(time.Second)) {
		return false
	}
	if r.DrainBegan.IsZero() {
		r.DrainBegan = job.Status.StartTime
		z.results.reading("the drain of %s began at %s; the same command carries the replacement on if this run is stopped", r.Worker, utc(r.DrainBegan))
	}
	if !job.Status.CompletionTime.IsZero() {
		r.DrainEnded = job.Status.CompletionTime
		z.results.reading("the drain of %s ended at %s", r.Worker, utc(r.DrainEnded))
	}
	z.keepReplacement()
	return !r.DrainEnded.IsZero()
}

func (z *zoneOutage) stopFollowing() {
	if z.replacing != nil {
		z.replacing.endFollowing()
	}
}

// replaced reports the replacement on a cluster that stands, and then whether every part is back in each location.
func (z *zoneOutage) replaced(ctx context.Context, a *access, stood bool) {
	if z == nil || z.replacing == nil {
		return
	}
	r := z.replacing
	what := "the replacement of " + r.Worker
	if !stood {
		z.results.notTaken(what, "the cluster did not come to stand, and the same command carries it on")
		return
	}
	workers, err := z.cloudWorkers(ctx)
	if err != nil {
		z.results.notTaken(what, err.Error())
		return
	}
	server := workers[r.Worker].id
	switch server {
	case 0:
		z.results.failed("%s runs on no server, and ran on server %d", r.Worker, r.Old)
	case r.Old:
		z.results.failed("%s still runs on server %d", r.Worker, r.Old)
	default:
		z.results.reading("%s runs on server %d in place of server %d", r.Worker, server, r.Old)
	}
	switch {
	case r.DrainBegan.IsZero():
		z.results.reading("no run saw a drain of %s", r.Worker)
	case r.DrainEnded.IsZero():
		z.results.reading("the drain of %s began at %s, and no run saw its end", r.Worker, utc(r.DrainBegan))
	default:
		z.results.reading("the drain of %s took %s", r.Worker, seconds(r.DrainEnded.Sub(r.DrainBegan)))
	}
	over := ""
	if r.Starts > 1 {
		over = fmt.Sprintf(", over %d starts of this run and the time between them", r.Starts)
	}
	z.results.reading("the whole replacement of %s took %s, from %s to %s%s", r.Worker, seconds(z.updateEnded.Sub(r.Asked)), utc(r.Asked), utc(z.updateEnded), over)
	z.a = z.fresh(a)
	defer func() { z.a = nil }()
	if server != 0 && server != r.Old {
		z.readSuccessor(ctx)
	}
	z.awaitSettled(ctx)
	z.readSpread(ctx, "after the replacement", true)
	r.reported = true
}

// closeReplacement forgets a reported replacement. A run stopped before its end keeps it, so the next start reports it
// again and asks for no second one.
func (z *zoneOutage) closeReplacement(ctx context.Context) error {
	if z.replacing == nil || !z.replacing.reported || ctx.Err() != nil {
		return nil
	}
	return os.Remove(z.replacementFile())
}
