package cloudtest

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

// SnapshotsFailOnce refuses its first snapshot list, the last of the five lists a plane read makes.
type SnapshotsFailOnce struct {
	*Fake
	refused bool
}

func (f *SnapshotsFailOnce) ListSnapshots(ctx context.Context, sel string) ([]controlplane.Snapshot, error) {
	snapshots, err := f.Fake.ListSnapshots(ctx, sel)
	if !f.refused {
		f.refused = true
		return nil, errors.New("listing snapshots: rate limit exceeded (rate_limit_exceeded)")
	}
	return snapshots, err
}

// ServersHeldOnce closes Listed after its first server list and holds the answer until Release closes, so a test can write meanwhile.
type ServersHeldOnce struct {
	*Fake
	Listed, Release chan struct{}
	once            sync.Once
}

func (f *ServersHeldOnce) ListServers(ctx context.Context, sel string) ([]controlplane.Server, error) {
	servers, err := f.Fake.ListServers(ctx, sel)
	f.once.Do(func() {
		close(f.Listed)
		<-f.Release
	})
	return servers, err
}

// CreateHeld closes Entered at a server create and holds it until Release closes, as Hetzner holds one until its action
// ends, with the server already made when MadeFirst is set.
type CreateHeld struct {
	controlplane.API
	MadeFirst        bool
	Entered, Release chan struct{}
}

func (c *CreateHeld) CreateServers(ctx context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	if !c.MadeFirst {
		close(c.Entered)
		<-c.Release
		return c.API.CreateServers(ctx, specs...)
	}
	servers, err := c.API.CreateServers(ctx, specs...)
	close(c.Entered)
	<-c.Release
	return servers, err
}

// Autoscaling orders one Cloud worker after each server list while Plane's control-plane server runs, as the autoscaler
// on it would while pods wait, and records in Deleted the role of each server it deletes, in order.
type Autoscaling struct {
	*Fake
	Plane   *controlplane.Plane
	Deleted []string
}

func (c *Autoscaling) ListServers(ctx context.Context, sel string) ([]controlplane.Server, error) {
	servers, err := c.Fake.ListServers(ctx, sel)
	if err != nil {
		return nil, err
	}
	nodes, err := c.Fake.ListServers(ctx, c.Plane.RoleSelector(controlplane.RoleNode))
	if err != nil {
		return nil, err
	}
	if len(nodes) > 0 {
		id := c.NextID()
		c.Servers[id] = &controlplane.Server{ID: id, Name: "shop-sub-0123-burst-cpx32-fsn1-" + strconv.Itoa(len(c.Servers)), Location: "fsn1",
			Status: controlplane.ServerRunning, Labels: c.Plane.Labels(controlplane.RoleCloudWorker)}
	}
	return servers, nil
}

func (c *Autoscaling) DeleteServer(ctx context.Context, id int64) error {
	if s, ok := c.Servers[id]; ok {
		c.Deleted = append(c.Deleted, s.Labels[controlplane.KeyRole])
	}
	return c.Fake.DeleteServer(ctx, id)
}

// Deletions records in Deleted each network, load balancer and snapshot it is asked to delete.
type Deletions struct {
	*Fake
	Deleted []string
}

func (d *Deletions) DeleteNetwork(_ context.Context, id int64) error {
	d.Deleted = append(d.Deleted, fmt.Sprintf("network %d", id))
	return nil
}

func (d *Deletions) DeleteLoadBalancer(_ context.Context, id int64) error {
	d.Deleted = append(d.Deleted, fmt.Sprintf("load balancer %d", id))
	return nil
}

func (d *Deletions) DeleteSnapshot(_ context.Context, id int64) error {
	d.Deleted = append(d.Deleted, fmt.Sprintf("snapshot %d", id))
	return nil
}
