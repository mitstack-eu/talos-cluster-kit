package robotcluster

// A Cloud pool whose autoscaler is on is scaled inside its cluster, so the operator only guards the project, refuses
// node groups that hold no runner job, seals the token to the cluster's certificate, and reads size and refusals.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/scaling"
)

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

// projectRefusal refuses while the project holds a server not the cluster's, since the autoscaler's token could delete it.
func (c convergence) projectRefusal() error {
	if c.plane.Autoscaler == nil {
		return nil
	}
	return refusal(c.plane.GuardProject(withoutHelpers(c.plane, c.state.Project)))
}

// withoutHelpers is listing without the cluster's own helpers, which carry no subscription label, yet belong to it.
func withoutHelpers(p controlplane.Plane, listing []controlplane.Server) []controlplane.Server {
	return slices.DeleteFunc(slices.Clone(listing), func(s controlplane.Server) bool {
		return s.Labels[controlplane.KeyBlock] == p.Block && s.Labels[KeyHelperOf] == p.Subscription
	})
}

// sharedProjectNote counts the other servers the route keeper's token reaches; under the autoscaler projectRefusal judges them.
func sharedProjectNote(p controlplane.Plane, st controlplane.State) string {
	if p.Autoscaler != nil {
		return ""
	}
	switch others := len(p.Foreign(withoutHelpers(p, st.Project))); others {
	case 0:
		return ""
	case 1:
		return "its route keeper's token also reaches 1 other server in its Hetzner project"
	default:
		return fmt.Sprintf("its route keeper's token also reaches %d other servers in its Hetzner project", others)
	}
}

// autoscalerTypeRefusal refuses a pool type whose disk cannot hold the worker image, which is judged once it is built.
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

// runnerFitRefusal refuses a pool that leaves a job size no server, since the autoscaler would order none for its jobs.
func (c convergence) runnerFitRefusal(ctx context.Context) error {
	if c.plane.Runners == nil {
		return nil
	}
	fresh, err := pools.RunnerRoom(ctx, c.plane, pools.Pools{Cloud: c.req.params.cloud}, nil, nil)
	if err != nil {
		return fmt.Errorf("a fresh server's room for the runners: %w", err)
	}
	misfits := fresh.Misfits(c.plane.Runners.Room.Rendered())
	if len(misfits) == 0 {
		return nil
	}
	return handler.Refuse("runner-room-misfit", "%s, and nothing was changed; list in cloudPoolServerTypes only types that hold a job of each size",
		strings.Join(misfits, "; "))
}

func article(n float64) string {
	if strings.HasPrefix(fmt.Sprint(n), "8") {
		return "an"
	}
	return "a"
}

// heldWithAutoscalerToken is held with the autoscaler's token, or held itself while no token is sealed.
func heldWithAutoscalerToken(ctx context.Context, p controlplane.Plane, held *heldRelease, token string, reports *GatewayReports, gh *githubAccess) (*heldRelease, string, error) {
	if !p.SealsCloudToken() {
		return held, "", nil
	}
	release, resealed, wait, err := withAutoscalerToken(ctx, p, held.release, token, reports, gh)
	if err != nil || wait != "" {
		return held, wait, err
	}
	return &heldRelease{release: release, repository: held.repository, k: held.k, resealed: resealed}, "", nil
}

// withAutoscalerToken adds the token to release, sealed to the certificate of the newest own report, and keeps the
// SealedSecret main holds while it still matches; resealed says why the token is sealed anew.
func withAutoscalerToken(ctx context.Context, p controlplane.Plane, release rollout.Release, token string, reports *GatewayReports, gh *githubAccess) (_ rollout.Release, resealed, wait string, _ error) {
	if !p.SealsCloudToken() {
		return release, "", "", nil
	}
	path := rollout.ComponentFile(components.AutoscalerTokenComponent)
	file, _, err := gh.readFile(ctx, path)
	if err != nil {
		return rollout.Release{}, "", "", err
	}
	held := components.HeldAutoscalerToken([]byte(file))
	cert, unread, err := ownCertificate(ctx, reports, p.Subscription)
	if err != nil {
		return rollout.Release{}, "", "", err
	}
	sealed := held
	switch {
	case cert == nil && held == nil:
		waiting := "the cluster waits for a node report of its own to carry the Sealed Secrets certificate, " +
			"to which the Hetzner connection's token is sealed"
		if unread != "" {
			waiting += "; its newest report that gives a reason says " + unread
		}
		return release, "", waiting, nil
	case cert != nil && (held == nil || components.SealedFor(held) != components.SealedForOf(cert, token) || !components.MarksItsSecret(held)):
		if sealed, err = components.SealAutoscalerToken(cert, token); err != nil {
			return rollout.Release{}, "", "", fmt.Errorf("sealing the Hetzner connection's token for the autoscaler: %w", err)
		}
		resealed = resealReason(held, components.SealedFor(sealed))
	}
	release.Components = append(slices.Clone(release.Components),
		components.Manifest{Name: components.AutoscalerTokenComponent, Path: path, Bytes: sealed})
	if err := startAutoscalerFor(release.Components, sealed); err != nil {
		return rollout.Release{}, "", "", err
	}
	return release, resealed, "", nil
}

// startAutoscalerFor marks the autoscaler with the mark sealed gives its Secret, so a new token restarts its pod.
func startAutoscalerFor(manifests []components.Manifest, sealed []byte) error {
	i := slices.IndexFunc(manifests, func(m components.Manifest) bool { return m.Name == components.AutoscalerName })
	if i < 0 || !components.MarksItsSecret(sealed) {
		return nil
	}
	started, err := components.AutoscalerStartedFor(manifests[i].Bytes, components.SealedFor(sealed))
	if err != nil {
		return fmt.Errorf("marking the autoscaler's pod with the token it reads: %w", err)
	}
	manifests[i].Bytes = started
	return nil
}

// resealReason reads a differing mark as another token, since the cluster's Sealed Secrets key is never renewed.
func resealReason(held []byte, mark string) string {
	switch {
	case held == nil:
		return "main holds no sealed Hetzner key yet"
	case components.SealedFor(held) != "" && components.SealedFor(held) != mark:
		return "the Hetzner key changed"
	}
	return ""
}

// ownCertificate is the certificate of the newest report of subscription's cluster that carries one, else the newest
// reason given for none; a report of another subscription is passed over, since its certificate is no key of this one.
func ownCertificate(ctx context.Context, reports *GatewayReports, subscription string) (cert []byte, unread string, err error) {
	reads, err := reports.readAll(ctx)
	if err != nil {
		return nil, "", err
	}
	slices.SortStableFunc(reads, func(a, b report.Read) int { return b.At.Compare(a.At) })
	for _, read := range reads {
		if cert, err := read.SealingCertificate(subscription); err == nil && cert != nil {
			return cert, "", nil
		}
		if unread == "" {
			unread = read.SealingCertificateUnread(subscription)
		}
	}
	return nil, unread, nil
}

// autoscalerNode is whether name starts as the autoscaler names a server it orders, with its group's name.
func autoscalerNode(p controlplane.Plane, name string) bool {
	prefix := p.AutoscalerPrefix()
	return strings.HasPrefix(name, prefix+"-steady-") || strings.HasPrefix(name, prefix+"-burst-")
}

// leftBehind is whether an autoscaler's node has lost its server; the retirer in the cluster deletes its Node object.
func leftBehind(p controlplane.Plane, st controlplane.State, name string) bool {
	return p.Autoscaler != nil && autoscalerNode(p, name) &&
		!slices.ContainsFunc(st.Servers[pools.RoleCloudWorker], func(s controlplane.Server) bool { return s.Name == name })
}

// autoscaledWorkers are the nodes read names that are Cloud workers of the autoscaler's groups with a server.
func autoscaledWorkers(p controlplane.Plane, st controlplane.State, read report.Read) (int, error) {
	listed, err := read.ListedNodes()
	if err != nil {
		return 0, err
	}
	count := 0
	for _, n := range listed {
		if autoscalerNode(p, n.Name) && !leftBehind(p, st, n.Name) {
			count++
		}
	}
	return count, nil
}

// autoscalerSize says how many Cloud workers the autoscaler runs, empty while there is no node report.
func autoscalerSize(ctx context.Context, p controlplane.Plane, st controlplane.State, reports *GatewayReports) (string, error) {
	newest, err := reports.ReadReport(ctx, time.Time{})
	if err != nil || newest == nil {
		return "", err
	}
	count, err := autoscaledWorkers(p, st, *newest)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("the autoscaler runs %d Cloud workers, between %d and %d, by the node report read at %s",
		count, p.Autoscaler.Min, p.Autoscaler.Max, newest.At.UTC().Format(time.RFC3339)), nil
}

// maxRefusalMessage bounds the autoscaler's message a health detail quotes.
const maxRefusalMessage = 512

func cutBetweenCharacters(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// autoscalerConditions names a refused server order, which reads the cluster down, and a pool at its maximum while pods wait.
func autoscalerConditions(ctx context.Context, p controlplane.Plane, st controlplane.State, reports *GatewayReports) ([]condition, error) {
	newest, err := reports.ReadReport(ctx, time.Time{})
	if err != nil || newest == nil {
		return nil, err
	}
	refusals, err := newest.ScaleUpRefusals()
	if err != nil {
		return nil, err
	}
	var found []condition
	if len(refusals) > 0 {
		r := refusals[0]
		detail := fmt.Sprintf("Hetzner refused the autoscaler's order for the node group %s with %s, by the node report read at %s: %s",
			r.Group, r.Code, newest.At.UTC().Format(time.RFC3339), cutBetweenCharacters(r.Message, maxRefusalMessage))
		for _, other := range refusals[1:] {
			detail += fmt.Sprintf("; and for the node group %s with %s", other.Group, other.Code)
		}
		found = append(found, condition{cause: scaling.RefusedOrderCause(r.Code), detail: detail, down: true})
	}
	count, err := autoscaledWorkers(p, st, *newest)
	if err != nil || count < p.Autoscaler.Max {
		return found, err
	}
	waiting, err := newest.Unschedulable()
	if err != nil || len(waiting) == 0 {
		return found, err
	}
	names := make([]string, 0, len(waiting))
	for _, w := range waiting {
		names = append(names, w.Name)
	}
	return append(found, condition{cause: scaling.CauseAtMaximum, detail: fmt.Sprintf("the node report read at %s reads the autoscaler at its maximum of %d Cloud workers while %d pods wait for a node: %s",
		newest.At.UTC().Format(time.RFC3339), p.Autoscaler.Max, len(names), strings.Join(names, ", "))}), nil
}
