package robotcluster

// A Cloud pool whose autoscaler is on is scaled inside its cluster: the autoscaler orders and deletes its servers, so the
// operator only proves the project holds the cluster alone, seals the connection's token to the certificate the cluster
// reports, retires a worker on an earlier image one at a time, and reads the pool's size from the node report.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/scaling"
)

// keyNodeGroup is the label the autoscaler gives each server it orders, naming its group.
const keyNodeGroup = "hcloud/node-group"

// autoscalerPool is the pool the autoscaler keeps for d, nil unless the operator runs it and d's pool may hold a worker.
func (k *Cluster) autoscalerPool(d contract.Desired) *components.AutoscalerPool {
	if !k.cfg.Autoscaler {
		return nil
	}
	pool, err := readCloudPool(d)
	if err != nil || pool.Max < 1 {
		return nil
	}
	return &components.AutoscalerPool{Min: pool.Min, Max: pool.Max, ServerTypes: pool.ServerTypes, Locations: pool.Locations,
		IdleMinutes: max(1, int(pool.IdleWindow/time.Minute))}
}

// projectRefusal refuses before any change while the project holds a server that is not the cluster's, since the
// autoscaler's token could delete it.
func (c convergence) projectRefusal(ctx context.Context) error {
	if c.plane.Autoscaler == nil {
		return nil
	}
	listing, err := c.plane.ProjectListing(ctx)
	if err != nil {
		return err
	}
	return refusal(c.plane.GuardProject(listing))
}

// autoscalerTypeRefusal refuses before any change a pool type whose disk cannot hold the worker image, as Hetzner would
// refuse every server the autoscaler ordered of it; an image still being built is judged once it stands.
func (c convergence) autoscalerTypeRefusal(ctx context.Context) error {
	image, ok := c.state.WorkerSnapshot()
	if !ok || image.Status != controlplane.SnapshotAvailable {
		return nil
	}
	orderable := &controlplane.OrderableTypes{API: c.plane.API}
	var small []string
	for _, name := range c.plane.Autoscaler.ServerTypes {
		for _, loc := range c.plane.Autoscaler.Locations {
			offered, err := orderable.Offered(ctx, loc)
			if err != nil {
				return err
			}
			if t, sold := controlplane.TypeNamed(offered, name); sold {
				if t.DiskGB < image.DiskGB {
					small = append(small, fmt.Sprintf("%s has %s %g GB disk", name, article(t.DiskGB), t.DiskGB))
				}
				break
			}
		}
	}
	if len(small) == 0 {
		return nil
	}
	return handler.Refuse("server-type-too-small",
		"the autoscaler's server type %s, smaller than the worker image's %g GB, so Hetzner would boot no server of it and nothing was changed; list only types whose disk holds %g GB",
		strings.Join(small, " and "), image.DiskGB, image.DiskGB)
}

// article is the indefinite article before the spoken number n.
func article(n float64) string {
	if strings.HasPrefix(fmt.Sprint(n), "8") {
		return "an"
	}
	return "a"
}

// retireStep records the retirement of the first Cloud worker, by name, that the autoscaler does not keep: one on an
// earlier worker image, or one outside its groups, as a pool member from before the autoscaler is. It waits while a
// worker's change is under way, so the workers go one at a time.
func (c convergence) retireStep() (controlplane.Step, bool, error) {
	image, hasImage := c.state.WorkerSnapshot()
	if !c.clusterBuilt() || !hasImage || image.Status != controlplane.SnapshotAvailable || pools.ChangeUnderWay(c.state) {
		return controlplane.Step{}, false, nil
	}
	workers := slices.SortedFunc(slices.Values(c.state.Servers[pools.RoleCloudWorker]), func(a, b controlplane.Server) int {
		return strings.Compare(a.Name, b.Name)
	})
	for _, w := range workers {
		why := ""
		switch {
		case w.Status != controlplane.ServerRunning:
			continue
		case w.Labels[keyNodeGroup] == "":
			why = "it runs in none of the autoscaler's groups"
		case w.ImageID != image.ID:
			why = fmt.Sprintf("it booted image %d, and the worker image is now %d", w.ImageID, image.ID)
		default:
			continue
		}
		s, err := pools.RetireWorker(c.plane, c.state, w, why)
		return s, err == nil, refusal(err)
	}
	return controlplane.Step{}, false, nil
}

// heldWithAutoscalerToken is held with the autoscaler's token among its components, as withAutoscalerToken adds it,
// and held itself while the cluster runs no autoscaler or the token waits on a certificate.
func heldWithAutoscalerToken(ctx context.Context, p controlplane.Plane, held *heldRelease, token string, reports *GatewayReports, gh *githubAccess) (*heldRelease, string, error) {
	if p.Autoscaler == nil {
		return held, "", nil
	}
	release, wait, err := withAutoscalerToken(ctx, p, held.release, token, reports, gh)
	if err != nil || wait != "" {
		return held, wait, err
	}
	return &heldRelease{release: release, repository: held.repository, k: held.k}, "", nil
}

// withAutoscalerToken adds the connection's token to release, sealed to the certificate the newest report of the
// cluster's own subscription carries, and keeps the SealedSecret main holds while it was sealed to that certificate for
// that token, since each sealing differs. With no certificate reported it keeps what main holds, and names the wait
// when main holds none.
func withAutoscalerToken(ctx context.Context, p controlplane.Plane, release rollout.Release, token string, reports *GatewayReports, gh *githubAccess) (rollout.Release, string, error) {
	if p.Autoscaler == nil {
		return release, "", nil
	}
	path := rollout.ComponentFile(components.AutoscalerTokenComponent)
	file, _, err := gh.readFile(ctx, path)
	if err != nil {
		return rollout.Release{}, "", err
	}
	held := components.HeldAutoscalerToken([]byte(file))
	cert, err := ownCertificate(ctx, reports, p.Subscription)
	if err != nil {
		return rollout.Release{}, "", err
	}
	sealed := held
	switch {
	case cert == nil && held == nil:
		return release, "the autoscaler waits for a node report of its own cluster to carry the Sealed Secrets certificate, " +
			"to which the Hetzner connection's token is sealed", nil
	case cert != nil && (held == nil || components.SealedFor(held) != components.SealedForOf(cert, token)):
		if sealed, err = components.SealAutoscalerToken(cert, token); err != nil {
			return rollout.Release{}, "", fmt.Errorf("sealing the Hetzner connection's token for the autoscaler: %w", err)
		}
	}
	release.Components = append(slices.Clone(release.Components),
		components.Manifest{Name: components.AutoscalerTokenComponent, Path: path, Bytes: sealed})
	return release, "", nil
}

// ownCertificate is the Sealed Secrets certificate of the newest report of subscription's cluster that carries one, and
// nil when none does; a report naming another subscription is passed over, since its certificate is no key of this one.
func ownCertificate(ctx context.Context, reports *GatewayReports, subscription string) ([]byte, error) {
	reads, err := reports.readAll(ctx)
	if err != nil {
		return nil, err
	}
	slices.SortStableFunc(reads, func(a, b report.Read) int { return b.At.Compare(a.At) })
	for _, read := range reads {
		if cert, err := read.SealingCertificate(subscription); err == nil && cert != nil {
			return cert, nil
		}
	}
	return nil, nil
}

// autoscaledWorkers are the nodes read names in the autoscaler's groups, which it ordered.
func autoscaledWorkers(p controlplane.Plane, read report.Read) (int, error) {
	listed, err := read.ListedNodes()
	if err != nil {
		return 0, err
	}
	prefix := p.AutoscalerPrefix()
	count := 0
	for _, n := range listed {
		if strings.HasPrefix(n.Name, prefix+"-steady-") || strings.HasPrefix(n.Name, prefix+"-burst-") {
			count++
		}
	}
	return count, nil
}

// autoscalerSize says how many Cloud workers the newest node report reads the autoscaler running, empty while there is
// no report.
func autoscalerSize(ctx context.Context, p controlplane.Plane, reports *GatewayReports) (string, error) {
	newest, err := reports.ReadReport(ctx, time.Time{})
	if err != nil || newest == nil {
		return "", err
	}
	count, err := autoscaledWorkers(p, *newest)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("the autoscaler runs %d Cloud workers, between %d and %d, by the node report read at %s",
		count, p.Autoscaler.Min, p.Autoscaler.Max, newest.At.UTC().Format(time.RFC3339)), nil
}

// autoscalerHold names the health cause of a pool the autoscaler holds at its maximum while the newest node report
// reads pods the scheduler finds no node for.
func autoscalerHold(ctx context.Context, p controlplane.Plane, reports *GatewayReports) (cause, detail string, err error) {
	newest, err := reports.ReadReport(ctx, time.Time{})
	if err != nil || newest == nil {
		return "", "", err
	}
	count, err := autoscaledWorkers(p, *newest)
	if err != nil || count < p.Autoscaler.Max {
		return "", "", err
	}
	waiting, err := newest.Unschedulable()
	if err != nil || len(waiting) == 0 {
		return "", "", err
	}
	names := make([]string, 0, len(waiting))
	for _, w := range waiting {
		names = append(names, w.Name)
	}
	return scaling.CauseAtMaximum, fmt.Sprintf("the node report read at %s reads the autoscaler at its maximum of %d Cloud workers while %d pods wait for a node: %s",
		newest.At.UTC().Format(time.RFC3339), p.Autoscaler.Max, len(names), strings.Join(names, ", ")), nil
}
