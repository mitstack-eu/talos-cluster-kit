package controlplane

// The autoscaler holds a token that orders and deletes any server of its project, so it runs only in a project that
// holds the cluster alone, and the cluster's removal stops it before it deletes the servers it ordered.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// RefusalProjectShared refuses the autoscaler while its project holds a server that does not carry the cluster's labels.
const RefusalProjectShared = "project-shared"

// ProjectListing lists every server of the project the plane's token reaches, the cluster's and any other.
func (p Plane) ProjectListing(ctx context.Context) ([]Server, error) {
	servers, err := p.API.ListServers(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("listing every server of the project: %w", err)
	}
	return servers, nil
}

// GuardProject refuses while listing holds a server that does not carry the cluster's block and subscription labels,
// and names each such server by its name and labels.
func (p Plane) GuardProject(listing []Server) error {
	var foreign []Server
	for _, s := range listing {
		if s.Labels[KeyBlock] != p.Block || s.Labels[KeySubscription] != p.Subscription {
			foreign = append(foreign, s)
		}
	}
	if len(foreign) == 0 {
		return nil
	}
	return refuse(RefusalProjectShared,
		"the project holds %d servers that are not this cluster's, and the autoscaler's token could delete any of them, "+
			"so it stays off until the cluster has a project of its own or they leave this one:\n%s",
		len(foreign), FormatListing(foreign))
}

// FormatListing names each server on its own line, in name order, with its labels as key=value in key order.
func FormatListing(servers []Server) string {
	sorted := slices.SortedFunc(slices.Values(servers), func(a, b Server) int { return strings.Compare(a.Name, b.Name) })
	var out strings.Builder
	for _, s := range sorted {
		if len(s.Labels) == 0 {
			fmt.Fprintf(&out, "%s (no labels)\n", s.Name)
			continue
		}
		pairs := make([]string, 0, len(s.Labels))
		for _, k := range slices.Sorted(maps.Keys(s.Labels)) {
			pairs = append(pairs, k+"="+s.Labels[k])
		}
		fmt.Fprintf(&out, "%s %s\n", s.Name, strings.Join(pairs, ","))
	}
	return out.String()
}

// stopAutoscaler deletes the control-plane nodes the autoscaler runs on, then every server that carries the cluster's
// labels, so no server the autoscaler orders while the removal runs outlives it.
func (p Plane) stopAutoscaler(ctx context.Context) error {
	for _, sel := range []string{p.RoleSelector(RoleNode), p.Selector()} {
		servers, err := p.API.ListServers(ctx, sel)
		if err != nil {
			return fmt.Errorf("listing the cluster's servers to stop its autoscaler: %w", err)
		}
		for _, s := range servers {
			if err := p.API.DeleteServer(ctx, s.ID); err != nil {
				return fmt.Errorf("deleting the cluster server %d: %w", s.ID, err)
			}
		}
	}
	return nil
}
