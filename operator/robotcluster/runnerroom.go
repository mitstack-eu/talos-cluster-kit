package robotcluster

import (
	"context"
	"fmt"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

// fillRoom sets on p's autoscaler the processors its ceiling is kept with, and on its runners the room of their servers,
// so every plane of p's request renders both alike.
func fillRoom(ctx context.Context, p controlplane.Plane, d contract.Desired, st controlplane.State, reports *GatewayReports) error {
	if err := fillProcessors(ctx, p, st, reports); err != nil {
		return err
	}
	return fillRunnerRoom(ctx, p, d, st, reports)
}

// fillProcessors sets on p's autoscaler, when its pool has a processor ceiling, the processors of each type Hetzner
// publishes and of the nodes beside the pool: each control-plane node by its type and the dedicated server's worker by
// the newest full node report. A worker no report has read adds none, so the pool gets less room meanwhile, never more.
func fillProcessors(ctx context.Context, p controlplane.Plane, st controlplane.State, reports *GatewayReports) error {
	if p.Autoscaler == nil || p.Autoscaler.MaxProcessors == 0 {
		return nil
	}
	published, err := p.API.ServerTypes(ctx)
	if err != nil {
		return fmt.Errorf("reading the processors of the server types Hetzner publishes: %w", err)
	}
	processors := make(map[string]int, len(published))
	for _, t := range published {
		processors[t.Name] = t.Cores
	}
	other := 0
	for _, loc := range p.NodeLocations() {
		node := controlplane.Server{ServerType: p.ServerTypes[0]}
		if standing := controlplane.ServersIn(st.Servers[controlplane.RoleNode], loc); len(standing) > 0 {
			node = standing[0]
		}
		other += serverProcessors(processors, node)
	}
	if len(p.WorkerAddresses) > 0 {
		newest, err := reports.newest(ctx, true, time.Time{})
		if err != nil {
			return fmt.Errorf("the dedicated worker's processors: %w", err)
		}
		if newest != nil {
			reported, err := newest.Processors()
			if err != nil {
				return err
			}
			other += reported[p.Name("worker")]
		}
	}
	p.Autoscaler.TypeProcessors, p.Autoscaler.OtherProcessors = processors, other
	return nil
}

// serverProcessors is what published gives s's type, or what s itself has once Hetzner publishes that type no more.
func serverProcessors(published map[string]int, s controlplane.Server) int {
	if processors, ok := published[s.ServerType]; ok {
		return processors
	}
	return s.Processors
}

// fillRunnerRoom sets on the runner inputs every plane of p's request shares the room of the Cloud pool d names, each
// type as the newest full node report measures the Cloud workers st holds, or else by its published size, beside the
// room that report reads on the dedicated server's worker.
func fillRunnerRoom(ctx context.Context, p controlplane.Plane, d contract.Desired, st controlplane.State, reports *GatewayReports) error {
	if p.Runners == nil {
		return nil
	}
	pool, err := readCloudPool(d)
	if err != nil {
		return err
	}
	newest, err := reports.newest(ctx, true, time.Time{})
	if err != nil {
		return fmt.Errorf("the runners' room: %w", err)
	}
	placed := pools.Pools{Cloud: pool}
	if len(p.WorkerAddresses) > 0 {
		placed.Dedicated = []pools.Dedicated{{Node: p.Name("worker")}}
	}
	room, err := pools.RunnerRoom(ctx, p, placed, st.Servers[pools.RoleCloudWorker], newest)
	if err != nil {
		return fmt.Errorf("the runners' room: %w", err)
	}
	p.Runners.Room = room
	return nil
}
