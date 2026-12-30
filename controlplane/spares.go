package controlplane

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
)

// snapshotFailed is the status Hetzner leaves an image in whose making failed.
const snapshotFailed = "unavailable"

// WithoutSpares leaves out each network, load balancer or snapshot that a second call made at the same moment, with a
// step that deletes each, since Hetzner promises one resource a name for servers and firewalls alone. A block takes the
// first step before any other, and both calls keep the same one.
func (st State) WithoutSpares(api API) (State, []Step) {
	var steps []Step
	spare := func(what string, ids []int64, remove func(context.Context, int64) error) {
		for _, id := range ids {
			steps = append(steps, Step{fmt.Sprintf("delete the %s %d, made beside the one the cluster keeps", what, id), func(ctx context.Context) error {
				return remove(ctx, id)
			}})
		}
	}

	networks, spares := splitSpares(st.Networks, twins[Network]{
		id:    func(n Network) int64 { return n.ID },
		used:  func(n Network) bool { return n.InUse || len(n.VSwitchSubnets) > 0 },
		alike: func(a, b Network) bool { return a.Name == b.Name },
	})
	st.Networks = networks
	spare("network", spares, api.DeleteNetwork)

	st.LoadBalancers = maps.Clone(st.LoadBalancers)
	for _, r := range slices.Sorted(maps.Keys(st.LoadBalancers)) {
		var kept []LoadBalancer
		for _, group := range groupBy(st.LoadBalancers[r], func(lb LoadBalancer) string { return lb.Location }) {
			one, spares := splitSpares(group, twins[LoadBalancer]{
				id: LoadBalancerID,
				used: func(lb LoadBalancer) bool {
					return len(lb.PrivateIPs)+len(lb.Services)+len(lb.TargetSelectors)+len(lb.TargetIPs) > 0
				},
				alike: func(a, b LoadBalancer) bool { return a.Name == b.Name },
			})
			kept = append(kept, one...)
			spare(string(r)+" load balancer", spares, api.DeleteLoadBalancer)
		}
		st.LoadBalancers[r] = kept
	}

	booted := st.bootedImages()
	st.Snapshots, spares = splitSnapshots(st.Snapshots, booted)
	spare("snapshot", spares, api.DeleteSnapshot)
	var images []Snapshot
	for _, group := range groupBy(st.WorkerSnapshots, func(s Snapshot) string { return s.Labels[KeyWorkerConfig] }) {
		one, spares := splitSnapshots(group, booted)
		images = append(images, one...)
		spare("worker image", spares, api.DeleteSnapshot)
	}
	st.WorkerSnapshots = images
	return st, steps
}

// splitSnapshots gives no spare until the kept snapshot is available, since either may hold the cluster's only keys.
func splitSnapshots(snapshots []Snapshot, booted map[int64]bool) (kept []Snapshot, spares []int64) {
	kept, spares = splitSpares(snapshots, twins[Snapshot]{
		id:     func(s Snapshot) int64 { return s.ID },
		used:   func(s Snapshot) bool { return booted[s.ID] },
		failed: func(s Snapshot) bool { return s.Status == snapshotFailed },
		alike:  func(a, b Snapshot) bool { return a.MadeFrom != 0 && a.MadeFrom == b.MadeFrom },
	})
	if len(spares) > 0 && kept[0].Status != SnapshotAvailable {
		return kept, nil
	}
	return kept, spares
}

// bootedImages holds each image a server of the cluster or of the project booted from.
func (st State) bootedImages() map[int64]bool {
	booted := map[int64]bool{}
	for _, servers := range st.Servers {
		for _, s := range servers {
			booted[s.ImageID] = true
		}
	}
	for _, s := range st.Project {
		booted[s.ImageID] = true
	}
	return booted
}

// twins tells how two resources of one kind are known as one made twice, and which of them the cluster uses; failed,
// when set, is one the cluster can never use.
type twins[T any] struct {
	id           func(T) int64
	used, failed func(T) bool
	alike        func(a, b T) bool
}

// splitSpares keeps the used item, or the oldest that did not fail while none is used, so every call keeps the same one,
// and splits off nothing when two are used or two are not alike, which only a person can judge.
func splitSpares[T any](items []T, t twins[T]) (kept []T, spares []int64) {
	if len(items) < 2 {
		return items, nil
	}
	oldestFirst := slices.SortedFunc(slices.Values(items), func(a, b T) int { return cmp.Compare(t.id(a), t.id(b)) })
	at := slices.IndexFunc(oldestFirst, t.used)
	if at < 0 && t.failed != nil {
		at = slices.IndexFunc(oldestFirst, func(item T) bool { return !t.failed(item) })
	}
	keep := oldestFirst[max(0, at)]
	for _, item := range oldestFirst {
		if t.id(item) == t.id(keep) {
			continue
		}
		if t.used(item) || !t.alike(item, keep) {
			return items, nil
		}
		spares = append(spares, t.id(item))
	}
	return []T{keep}, spares
}

// groupBy splits items by key, each group in the order the first of its items came.
func groupBy[T any](items []T, key func(T) string) [][]T {
	var groups [][]T
	at := map[string]int{}
	for _, item := range items {
		i, seen := at[key(item)]
		if !seen {
			i, at[key(item)] = len(groups), len(groups)
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], item)
	}
	return groups
}
