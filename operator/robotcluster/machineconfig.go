package robotcluster

// A release's machine configuration and the kit's Talos reach each running node through one zone's rollout Job at a
// time, which main holds, since the platform never dials into a cluster.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

type nodeRollout struct {
	// problem names the nodes behind the release, or why the newest report cannot tell which are.
	problem string
	head    string
	changes map[string]*string
	// rerun takes out a Job that completed without reaching a node behind the release, since Argo CD runs a Job only
	// as it creates it.
	rerun bool
	// held is the zone whose rollout main keeps, so the next zone waits on it, and empty while main keeps none.
	held string
	// done reads every node on the release's machine configuration, the pinned Kubernetes and the pinned Talos.
	done bool
}

// settled is whether every node runs the release and main holds no rollout to take out.
func (r nodeRollout) settled() bool {
	return r.done && len(r.changes) == 0
}

// heldWith leads why the release does not read back with the rollout's reading while main keeps a zone's rollout, since
// only that reading names the zone the next one waits on, by its Job or by its gate.
func (r nodeRollout) heldWith(problem string) string {
	if r.held == "" {
		return problem
	}
	return r.problem + "; " + problem
}

// rollNodes commits the rollout once main holds the release's component set and the cluster otherwise stands, since
// the Job changes one node at a time and must not run beside a step that replaces one, and answers whether the
// rollout has settled.
func (c convergence) rollNodes(ctx context.Context, due carriage, network controlplane.Network) (bool, error) {
	r, err := c.rolloutDue(ctx, due, network)
	if err != nil || len(r.changes) == 0 {
		return r.settled(), refusal(err)
	}
	message := "Take out a machine configuration rollout no node waits on"
	if r.rerun {
		message = "Take out a machine configuration rollout whose Job completed without reaching a node, so it runs again"
	}
	for _, content := range r.changes {
		if content != nil {
			message = "Give each node the release's machine configuration"
		}
	}
	gh := c.req.gh
	if _, err := gh.Client.CommitChanges(ctx, gh.Repo.FullName(), r.head, message+"\n\n"+observe.GitHubSubscriptionTrailer(gh.SubscriptionID()), r.changes); err != nil {
		return false, fmt.Errorf("committing the machine configuration rollout to %s: %w", gh.Repo.FullName(), err)
	}
	return false, nil
}

// rolloutDue is the rollout a subscribe sent now would commit.
func (c convergence) rolloutDue(ctx context.Context, due carriage, network controlplane.Network) (nodeRollout, error) {
	if c.plane.GatewayCA == nil || len(due.changes) > 0 || due.release.ToolsImage == "" {
		return nodeRollout{}, nil
	}
	if held, err := pools.HoldsRollout(ctx, c.plane, c.state); err != nil || held {
		return nodeRollout{}, err
	}
	if !c.req.params.cloudOnly && workerProgress(network) != WorkerWritten {
		return nodeRollout{}, nil
	}
	if len(c.plane.RolloutBlockers(ctx, c.state)) > 0 {
		return nodeRollout{}, nil
	}
	return readRollout(ctx, c.plane, c.state, c.req.gh, due.release, c.robotWorker())
}

func (c convergence) robotWorker() string {
	if c.req.params.cloudOnly {
		return ""
	}
	return c.plane.Name("worker")
}

// readRollout hands the release to one zone at a time: it keeps the rollout of the zone main holds until each node of
// that zone runs the release's configuration, the pinned Kubernetes and the pinned Talos, then commits the next zone's
// once the gate after the zone passes. It judges OpenBao only on a cluster whose carried release runs it.
func readRollout(ctx context.Context, p controlplane.Plane, st controlplane.State, gh *githubAccess, carried rollout.Release, worker string) (nodeRollout, error) {
	release, err := noderollout.Release(carried.ToolsImage)
	if err != nil {
		return nodeRollout{}, err
	}
	since := newestServer(st)
	names := clusterNodes(st, worker)
	read, problem, err := rolloutReport(ctx, p, since, names)
	if err != nil || problem != "" {
		return nodeRollout{problem: problem}, err
	}
	kept, err := read.WithoutNodes(func(name string) bool { return leftBehind(p, st, name) })
	if err != nil {
		return nodeRollout{}, err
	}
	read = &kept
	zones, problem, err := readZones(*read, names, release)
	if err != nil || problem != "" {
		return nodeRollout{problem: problem}, err
	}
	head, err := gh.Client.HeadCommit(ctx, gh.Repo.FullName())
	if err != nil {
		return nodeRollout{}, err
	}
	if head == "" {
		return nodeRollout{}, fmt.Errorf("the cluster repository %s has no main to commit the machine configuration rollout to", gh.Repo.FullName())
	}
	held, err := gh.heldBlobs(ctx, head)
	if err != nil {
		return nodeRollout{}, err
	}
	zone := zones.held(release, held)
	r := nodeRollout{head: head, changes: map[string]*string{}, held: zone}
	for other := range held {
		if noderollout.IsPath(other) && (zone == "" || other != noderollout.Path(release, zone)) {
			r.changes[other] = nil
		}
	}
	if zone != "" && len(zones.behind[zone]) == 0 {
		failed, err := gh.zoneGate(ctx, *read, carried, noderollout.Path(release, zone))
		if err != nil {
			return nodeRollout{}, err
		}
		if failed != "" {
			return nodeRollout{held: zone, problem: fmt.Sprintf("every node of zone %s runs the release's machine configuration, Kubernetes %s and Talos %s, and the next zone waits for the gate after it: %s",
				zone, zones.kubernetes, zones.talos, failed)}, nil
		}
		r.changes[noderollout.Path(release, zone)] = nil
		zone, r.held = "", ""
	}
	if zone == "" {
		zone = zones.next()
	}
	if zone == "" {
		r.done = true
		return r, nil
	}
	path, name := noderollout.Path(release, zone), noderollout.JobName(release, zone)
	_, holds := held[path]
	r.problem = fmt.Sprintf("the newest node report reads %s on a machine configuration other than the release's, a Kubernetes release other than %s or a Talos release other than %s, which %s gives each node of zone %s before the next zone",
		strings.Join(zones.allBehind(), ", "), zones.kubernetes, zones.talos, name, zone)
	jobs, readable, err := read.AppliedJobs(controlplane.RemovalApplication)
	if err != nil {
		return nodeRollout{}, err
	}
	// The Job lists its zone's nodes once, as it starts, so one that completed has given its release to every one then.
	ran, applied := jobs[name]
	switch {
	case holds && readable && applied && ran.Health == report.JobCompleted:
		// A rerun records what serves as it starts, so what the first run took down would drop out of the gate.
		failed, err := gh.zoneGate(ctx, *read, carried, path)
		if err != nil {
			return nodeRollout{}, err
		}
		if failed != "" {
			r.problem += ", and its Job completed without reaching them, and runs again once the gate against what it recorded passes: " + failed
			return r, nil
		}
		r.changes[path], r.rerun = nil, true
		r.problem += ", and its Job completed without reaching them, so it is taken out to run again"
		return r, nil
	case holds && !readable:
		r.problem += ", and " + read.UnreadJobs(controlplane.RemovalApplication)
		return r, nil
	case holds && applied && ran.Health == report.JobFailed:
		failure, err := read.JobFailure(nodeconfig.TalosAPINamespace, name)
		if err != nil {
			return nodeRollout{}, err
		}
		r.problem += ", and its Job failed: " + cmp.Or(failure, ran.Message, "the node report gives no message of it")
		return r, nil
	case holds:
		return r, nil
	case applied:
		r.problem += ", and the rollout is committed again once Argo CD prunes the release's earlier Job"
		return r, nil
	}
	job, err := noderollout.Job(noderollout.Rollout{ToolsImage: carried.ToolsImage, Zone: zone, Nodes: len(zones.behind[zone]), Report: *read,
		StepStart: since, Guard: p.Guard, WithoutOpenBao: !carried.RunsOpenBao(), ForwardsLogs: p.ForwardsLogs(),
		IsolatesJobs: p.WorkerBuild().Profile.IsolatesJobs})
	if errors.Is(err, noderollout.ErrGateCannotPass) {
		r.problem += ", and " + err.Error()
		return r, nil
	}
	if err != nil {
		return nodeRollout{}, controlplane.BelowMinimum(err)
	}
	content := string(job)
	r.changes[path] = &content
	return r, nil
}

// rolloutReport is the newest report made since since, which must read Ready every node the cluster runs, since a
// report that predates a server or omits a node would read a node it never saw as none behind.
func rolloutReport(ctx context.Context, p controlplane.Plane, since time.Time, names []string) (*report.Read, string, error) {
	created := since.UTC().Format(time.RFC3339)
	read, err := p.ReadReport(ctx, since)
	if err != nil {
		return nil, "", err
	}
	if read == nil {
		return nil, "the cluster has sent no node report since its newest server was created at " + created + ", so which nodes run the release's machine configuration is unknown", nil
	}
	if read.At.Before(since) {
		return nil, fmt.Sprintf("the newest node report was made at %s, before the cluster's newest server was created at %s, so which nodes run the release's machine configuration is unknown",
			read.At.UTC().Format(time.RFC3339), created), nil
	}
	nodes, err := read.Nodes(names)
	if err != nil {
		return nil, "", err
	}
	for _, n := range nodes {
		switch {
		case n.Reading == nil:
			return nil, "the newest node report does not name node " + n.Name + ", so whether it runs the release's machine configuration is unknown", nil
		case !n.Reading.Serving:
			return nil, notReady(n.Name), nil
		}
	}
	return read, "", nil
}

// notReady names a node the newest report reads not Ready, which holds every zone's rollout.
func notReady(name string) string {
	return "the newest node report reads node " + name + " not Ready, so no node takes the release's machine configuration"
}

// clusterNodes names every node the cluster runs, the Robot worker included when it has one.
func clusterNodes(st controlplane.State, worker string) []string {
	var names []string
	for _, s := range append(st.Servers[controlplane.RoleNode], st.Servers[pools.RoleCloudWorker]...) {
		names = append(names, s.Name)
	}
	if worker != "" {
		names = append(names, worker)
	}
	return names
}

// newestServer stands in for the Update's start, which the platform does not pass a block: the last server an Update
// or a replacement builds.
func newestServer(st controlplane.State) time.Time {
	var newest time.Time
	for _, role := range []controlplane.Role{controlplane.RoleGateway, controlplane.RoleNode, pools.RoleCloudWorker} {
		if last := lastCreated(st.Servers[role]); last.After(newest) {
			newest = last
		}
	}
	return newest
}
