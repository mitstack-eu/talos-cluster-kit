package robotcluster

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

func requestedServerTypes(d contract.Desired) ([]string, error) {
	return readServerTypes(cmp.Or(d.Params["serverType"], controlplane.DefaultServerType))
}

// namedNodes are the locations of the control-plane nodes a request names in replace, which the platform sends on the
// upgrade's own call alone, where the kit records them.
func namedNodes(replace []string) (locs []string) {
	for _, loc := range controlplane.Locations {
		if slices.Contains(replace, Located(ResourceNode, loc)) {
			locs = append(locs, loc)
		}
	}
	return locs
}

// PlanReplacements names what the upgrade replaces, the requested nodes and Cloud workers the cluster runs and each
// gateway built from an earlier list, and refuses as the upgrade does, so the platform's dry run shows the same names
// and refusals; it names none for a request the upgrade refuses before it reads the cluster.
func (k *Cluster) PlanReplacements(ctx context.Context, d contract.Desired) ([]string, error) {
	size, err := operator.ControlPlaneSize(d)
	if err != nil {
		return nil, err
	}
	if err := k.refuseUndeclaredSize(size); err != nil {
		return nil, err
	}
	if err := refuseRouteKeeper(d, size); err != nil {
		return nil, err
	}
	if _, err := k.readSigners(d); err != nil {
		return nil, err
	}
	if k.cloudOnly(d) {
		if _, err := k.readPool(d); err != nil {
			return nil, err
		}
	} else if d.Params[ParamRobotServer] != "" {
		if _, err := k.robotLogin(d); err != nil {
			return nil, err
		}
	}
	locs, keys := namedNodes(d.Replace), namedWorkers(d.Replace)
	_, err = requestedServerTypes(d)
	p, _, ok := k.hetznerReader(d)
	if err != nil || !ok {
		return nil, nil
	}
	st, err := p.Read(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading the cluster to judge the control-plane size and the replacements an upgrade asks for: %w", err)
	}
	if err := refusal(p.SizeRefusal(st)); err != nil {
		return nil, err
	}
	if err := refusePredatingZones(st); err != nil {
		return nil, err
	}
	names, err := k.staleGateways(ctx, p, d, st)
	if err != nil {
		return nil, err
	}
	for _, loc := range locs {
		if _, runs := st.NodeIn(loc); runs {
			names = append(names, Located(ResourceNode, loc))
		}
	}
	return append(names, heldWorkers(st, keys)...), nil
}

// staleGateways names each gateway built from an earlier list than the one the upgrade's plane builds from, so the
// plane takes every input of that list the upgrade's does, and reads the node reports the upgrade's refusal reads.
func (k *Cluster) staleGateways(ctx context.Context, reader controlplane.Plane, d contract.Desired, st controlplane.State) ([]string, error) {
	p, err := k.PlaneFor(reader.API, d)
	if err != nil || len(st.Servers[controlplane.RoleGateway]) == 0 {
		return nil, err
	}
	p, err = k.judgingGateways(ctx, p, d, st, k.reportsOf(d))
	if err != nil {
		return nil, err
	}
	locs, err := p.StaleGateways(ctx, st)
	if refused := (*controlplane.Refusal)(nil); errors.As(err, &refused) {
		return nil, refusal(err)
	}
	if err != nil {
		return nil, fmt.Errorf("judging which gateways the upgrade replaces: %w", err)
	}
	var names []string
	for _, loc := range locs {
		names = append(names, Located(ResourceGateway, loc))
	}
	return names, nil
}

// removals lets the plane write a member removal, and the Cloud pool the Jobs of a worker it replaces or removes, to
// the cluster repository.
func (g *githubAccess) removals() *controlplane.Removals {
	r := &removalFiles{g: g}
	return &controlplane.Removals{Held: r.held, Commit: r.commit}
}

// removalFiles commits on the head held read the removals at, or on its own commit since, so GitHub refuses the commit
// when another instance's landed after that read.
type removalFiles struct {
	g    *githubAccess
	head string
}

func isRemovalPath(path string) bool {
	return etcd.IsRemovalPath(path) || pools.IsRemovalPath(path) || components.IsRouteKeeperLeavesPath(path)
}

// removalMessages are the commit messages that write and take out the file at path, by the kind of removal it serves.
func removalMessages(path string) (write, takeOut string) {
	switch {
	case components.IsRouteKeeperLeavesPath(path):
		return "Keep the route keepers off a gateway to be replaced", "Let the route keepers use a gateway's address again"
	case pools.IsRemovalPath(path):
		return "Drain a Cloud worker the pool replaces or removes, or remove its Node object", "Take out the drain or Node object removal of a Cloud worker"
	}
	return "Remove a replaced node's etcd member and Node object", "Take out the removal of a replaced node's etcd member"
}

func (r *removalFiles) held(ctx context.Context) ([]string, error) {
	head, err := r.g.Client.HeadCommit(ctx, r.g.Repo.FullName())
	if err != nil {
		return nil, err
	}
	r.head = head
	if head == "" {
		return nil, nil
	}
	held, err := r.g.heldBlobs(ctx, head)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(slices.Sorted(maps.Keys(held)), func(path string) bool { return !isRemovalPath(path) }), nil
}

func (r *removalFiles) commit(ctx context.Context, path string, content []byte) error {
	if r.head == "" {
		return fmt.Errorf("no main of the cluster repository %s was read to commit %s to", r.g.Repo.FullName(), path)
	}
	write, takeOut := removalMessages(path)
	changes, message := map[string]*string{path: nil}, takeOut
	if content != nil {
		written := string(content)
		changes[path], message = &written, write
	}
	landed, err := r.g.land(ctx, r.head, message, changes)
	if err != nil {
		return fmt.Errorf("committing %s to %s: %w", path, r.g.Repo.FullName(), err)
	}
	r.head = landed
	return nil
}
