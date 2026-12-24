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

// IsolatesJobs is whether every worker runs each CI job in a user namespace of its own, false naming each worker known
// to lack crun, or a Wait while a worker is unread or not yet proven.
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
	var lacks, unproven []string
	for _, w := range workers {
		switch {
		case w.Extensions == nil:
			unproven = append(unproven, "the newest node report reads no Talos extensions of "+w.Name)
		case w.MachineConfig == "":
			// Talos labels a node with its extensions in the update that names its machine configuration.
			unproven = append(unproven, "the worker "+w.Name+" names no machine configuration yet")
		case !slices.Contains(w.Extensions, crunExtension):
			lacks = append(lacks, "the worker "+w.Name+" carries no crun extension")
		case w.MachineConfig != release:
			unproven = append(unproven, "the worker "+w.Name+" runs another release's machine configuration")
		case slices.Contains(w.Taints, nodeconfig.JobIsolationHold):
			unproven = append(unproven, "the worker "+w.Name+" is held back from CI jobs until a rollout proves it isolates one")
		}
	}
	if len(lacks) == 0 && len(unproven) > 0 {
		return false, "", handler.Wait("%s, so whether the cluster isolates its CI jobs is unknown", strings.Join(unproven, "; "))
	}
	return len(lacks) == 0, strings.Join(lacks, "; "), nil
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
	return slices.DeleteFunc(nodes, func(n report.NodeVersion) bool { return n.ControlPlane }), release, nil
}
