package robotcluster

import (
	"context"
	"fmt"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// fillRunnerRoom replaces the room Config.Runners names with the room of the Cloud pool d names, each type as the
// newest node report that read everything measures the Cloud workers st holds, or else by its published size. It sets
// the room on the runner inputs p shares with every plane of its request, so each renders the same maxima.
func fillRunnerRoom(ctx context.Context, p controlplane.Plane, d contract.Desired, st controlplane.State, reports *GatewayReports) error {
	if p.Runners == nil {
		return nil
	}
	pool, err := readCloudPool(d)
	if err != nil {
		return err
	}
	newest, err := reports.newestFull(ctx)
	if err != nil {
		return err
	}
	room, err := pools.RunnerRoom(ctx, p, pools.Pools{Cloud: pool}, st.Servers[pools.RoleCloudWorker], newest)
	if err != nil {
		return fmt.Errorf("the runners' room: %w", err)
	}
	p.Runners.Room = room
	return nil
}

// newestFull is the newest report that read everything, read at its madeAt, and nil while none has arrived.
func (g *GatewayReports) newestFull(ctx context.Context) (*report.Read, error) {
	g.loaded(ctx)
	if g.err != nil {
		return nil, fmt.Errorf("the node reports cannot be read: %w", g.err)
	}
	newest := operator.NewestReport(fullReports(g.reports), time.Time{})
	if newest == nil {
		return nil, nil
	}
	read := readOf(*newest)
	return &read, nil
}
