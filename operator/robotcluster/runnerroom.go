package robotcluster

import (
	"context"
	"fmt"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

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
