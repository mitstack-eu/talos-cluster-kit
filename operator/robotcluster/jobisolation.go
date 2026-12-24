package robotcluster

import (
	"context"
	"slices"
	"strings"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/noderollout"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// crunExtension is the name Talos labels a node with for the extension tools/crun.env pins.
const crunExtension = "crun"

// IsolatesJobs is whether every worker runs each CI job in a user namespace of its own, and why not, or a Wait while no fresh report reads every worker.
func (k *Cluster) IsolatesJobs(ctx context.Context, d contract.Desired) (isolates bool, why string, err error) {
	// No report reads the two isolation documents, so the block must refuse to change the switch on a running cluster.
	runners, err := k.runnersFor(d)
	if err != nil {
		return false, "", err
	}
	if runners == nil || !runners.IsolateJobs {
		return false, "the cluster isolates no job, since its runners' isolation switch is off", nil
	}
	workers, release, err := k.reportedWorkers(ctx, d)
	if err != nil {
		return false, "", err
	}
	var lacks []string
	for _, w := range workers {
		if lack := isolationLack(w, release); lack != "" {
			lacks = append(lacks, "the worker "+w.Name+" "+lack)
		}
	}
	return len(lacks) == 0, strings.Join(lacks, "; "), nil
}

// isolationLack is what keeps worker w of an isolating cluster from isolating a job, or "" when nothing does.
func isolationLack(w report.NodeVersion, release string) string {
	switch {
	case !slices.Contains(w.Extensions, crunExtension):
		return "carries no crun extension"
	case w.MachineConfig != release:
		return "runs another release's machine configuration"
	case slices.Contains(w.Taints, nodeconfig.JobIsolationHold):
		return "is held back from CI jobs until a rollout proves it isolates one"
	}
	return ""
}

// reportedWorkers is each worker the newest full report lists, a Cloud worker fresh from the release's image naming
// the release, and the release each is judged by.
func (k *Cluster) reportedWorkers(ctx context.Context, d contract.Desired) ([]report.NodeVersion, string, error) {
	newest, _, unread := k.freshFullReport(ctx, d)
	if unread != "" {
		return nil, "", handler.Wait("%s, so whether each worker isolates its CI jobs is unknown", unread)
	}
	release, err := noderollout.Release(k.cfg.ToolsImage())
	if err != nil {
		return nil, "", err
	}
	p, err := k.PlaneFor(nil, d)
	if err != nil {
		return nil, "", err
	}
	// The telemetry is part of the worker configuration the release renders, which names a fresh Cloud worker's.
	read, err := withTelemetry(p, d).WithWorkersOnRelease(readOf(*newest), release)
	if err != nil {
		return nil, "", err
	}
	nodes, err := read.NodeVersions()
	if err != nil {
		return nil, "", err
	}
	if len(nodes) == 0 {
		return nil, "", handler.Wait("the newest node report lists no node, so whether each worker isolates its CI jobs is unknown")
	}
	workers := slices.DeleteFunc(nodes, func(n report.NodeVersion) bool { return n.ControlPlane })
	for _, w := range workers {
		if w.Extensions == nil {
			return nil, "", handler.Wait("the newest node report reads no Talos extensions of %s, so whether it isolates its CI jobs is unknown", w.Name)
		}
	}
	return workers, release, nil
}
