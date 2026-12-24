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
		IdleMinutes: max(1, int(pool.IdleWindow/time.Minute)), MaxProcessors: pool.MaxProcessors}
}

// projectRefusal refuses before any change while the project holds a server that is not the cluster's, since the
// autoscaler's token could delete it.
func (c convergence) projectRefusal() error {
	if c.plane.Autoscaler == nil {
		return nil
	}
	// The cluster's own helpers carry no subscription label, yet belong to it.
	own := slices.DeleteFunc(slices.Clone(c.state.Project), func(s controlplane.Server) bool {
		return s.Labels[controlplane.KeyBlock] == c.req.k.cfg.Block && s.Labels[KeyHelperOf] == c.req.subID
	})
	return refusal(c.plane.GuardProject(own))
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

// processorCeilingRefusal refuses before any change a processor ceiling below one server of a listed type, or below the
// pool's minimum of it with, for a type too small for a job size, the server that size needs, since the autoscaler
// would never order what is over the ceiling, whatever waits.
func (c convergence) processorCeilingRefusal() error {
	pool := c.plane.Autoscaler
	if pool.MaxProcessors == 0 {
		return nil
	}
	fewest := max(pool.Min, 1)
	var over []string
	for _, name := range pool.ServerTypes {
		if processors := fewest * pool.TypeProcessors[name]; processors > pool.MaxProcessors {
			over = append(over, fmt.Sprintf("%d %s have %d processors", fewest, name, processors))
		}
	}
	if c.plane.Runners != nil {
		over = append(over, sizesOver(*pool, c.plane.Runners.Room)...)
	}
	if len(over) == 0 {
		return nil
	}
	return handler.Refuse("processor-ceiling-too-low",
		"%s, and %s is %d, so the pool could not keep its minimum on each type it lists and still run every job size, and nothing was changed; raise the ceiling, or list smaller types or only types that hold every size",
		strings.Join(over, " and "), pools.InputMaxProcessors, pool.MaxProcessors)
}

// sizesOver names each job size whose smallest server passes pool's processor ceiling beside the pool's minimum of the
// largest type that holds no job of it.
func sizesOver(pool components.AutoscalerPool, room components.RunnerRoom) (over []string) {
	for _, size := range room.Rendered() {
		var small, needed components.ServerRoom
		for _, t := range room.CloudPoolTypes {
			holds := size.JobPods(t) > 0
			if holds && (needed.Processors == 0 || t.Processors < needed.Processors) {
				needed = t
			}
			if !holds && t.Processors > small.Processors {
				small = t
			}
		}
		if pool.Min == 0 || small.Processors == 0 || needed.Processors == 0 {
			continue
		}
		if processors := pool.Min*small.Processors + needed.Processors; processors > pool.MaxProcessors {
			over = append(over, fmt.Sprintf("%d %s and the %s a %s job needs have %d processors", pool.Min, small.Name, needed.Name, size.Name, processors))
		}
	}
	return over
}

// runnerFitRefusal refuses before any change a pool whose node groups' types hold no job of a size whose scale set
// renders, or list a type that holds no small job, judged by a fresh server's room beside every DaemonSet the release
// runs on it, since the autoscaler orders no server for a job none of its servers would hold.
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

// article is the indefinite article before the spoken number n.
func article(n float64) string {
	if strings.HasPrefix(fmt.Sprint(n), "8") {
		return "an"
	}
	return "a"
}

// heldWithAutoscalerToken is held with the autoscaler's token among its components, as withAutoscalerToken adds it,
// and held itself while the cluster seals no token or the token waits on a certificate.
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

// withAutoscalerToken adds the connection's token to release, sealed to the certificate the newest own report carries,
// keeping the SealedSecret main holds while it still matches that certificate and token and marks its Secret, or with
// no certificate, naming the wait when main holds none; resealed says why the token is sealed anew.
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

// startAutoscalerFor marks the autoscaler and its token wait among manifests with the mark sealed gives its Secret,
// and leaves manifests as they are when they hold no autoscaler or the Secret gets no mark the token wait could see.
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

// resealReason says why a token sealed anew with mark replaces held, and nothing when held carries no mark or the same
// one, since the cluster's Sealed Secrets key is never renewed and a differing mark so names another token.
func resealReason(held []byte, mark string) string {
	switch {
	case held == nil:
		return "main holds no sealed Hetzner key for the autoscaler yet"
	case components.SealedFor(held) != "" && components.SealedFor(held) != mark:
		return "the Hetzner key changed"
	}
	return ""
}

// ownCertificate is the Sealed Secrets certificate of the newest report of subscription's cluster that carries one, or
// when none does, the reason the newest of them that gives one has for carrying none; a report naming another
// subscription is passed over, since its certificate is no key of this one.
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

// autoscalerNode is whether name is one the autoscaler gives a server it orders: its group's name, a hyphen and
// hexadecimal digits.
func autoscalerNode(p controlplane.Plane, name string) bool {
	prefix := p.AutoscalerPrefix()
	return strings.HasPrefix(name, prefix+"-steady-") || strings.HasPrefix(name, prefix+"-burst-")
}

// leftBehind is whether a node the report names is one the autoscaler ordered whose server is gone, which the retirer
// in the cluster deletes the Node object of.
func leftBehind(p controlplane.Plane, st controlplane.State, name string) bool {
	return p.Autoscaler != nil && autoscalerNode(p, name) &&
		!slices.ContainsFunc(st.Servers[pools.RoleCloudWorker], func(s controlplane.Server) bool { return s.Name == name })
}

// autoscaledWorkers are the servers of the nodes read names that are Cloud workers of the autoscaler's groups.
func autoscaledWorkers(p controlplane.Plane, st controlplane.State, read report.Read) ([]controlplane.Server, error) {
	listed, err := read.ListedNodes()
	if err != nil {
		return nil, err
	}
	var workers []controlplane.Server
	for _, s := range st.Servers[pools.RoleCloudWorker] {
		if autoscalerNode(p, s.Name) && slices.ContainsFunc(listed, func(n report.Member) bool { return n.Name == s.Name }) {
			workers = append(workers, s)
		}
	}
	return workers, nil
}

// autoscalerSize says how many Cloud workers the newest node report reads the autoscaler running, empty while there is
// no report.
func autoscalerSize(ctx context.Context, p controlplane.Plane, st controlplane.State, reports *GatewayReports) (string, error) {
	newest, err := reports.ReadReport(ctx, time.Time{})
	if err != nil || newest == nil {
		return "", err
	}
	workers, err := autoscaledWorkers(p, st, *newest)
	if err != nil {
		return "", err
	}
	within := ""
	if p.Autoscaler.MaxProcessors > 0 {
		within = fmt.Sprintf(" and within %d processors", p.Autoscaler.MaxProcessors)
	}
	return fmt.Sprintf("the autoscaler runs %d Cloud workers, between %d and %d%s, by the node report read at %s",
		len(workers), p.Autoscaler.Min, p.Autoscaler.Max, within, newest.At.UTC().Format(time.RFC3339)), nil
}

// maxRefusalMessage bounds the autoscaler's message a health detail quotes.
const maxRefusalMessage = 512

// cutBetweenCharacters is s cut to at most n bytes at the start of a character.
func cutBetweenCharacters(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// autoscalerHold names the health cause of a node group whose order Hetzner refused, by the error code it answered, or
// of a pool the autoscaler holds at its maximum of servers or of processors while the newest node report reads pods the
// scheduler finds no node for.
func autoscalerHold(ctx context.Context, p controlplane.Plane, st controlplane.State, reports *GatewayReports) (cause, detail string, err error) {
	newest, err := reports.ReadReport(ctx, time.Time{})
	if err != nil || newest == nil {
		return "", "", err
	}
	refusals, err := newest.ScaleUpRefusals()
	if err != nil {
		return "", "", err
	}
	if len(refusals) > 0 {
		r := refusals[0]
		detail := fmt.Sprintf("Hetzner refused the autoscaler's order for the node group %s with %s, by the node report read at %s: %s",
			r.Group, r.Code, newest.At.UTC().Format(time.RFC3339), cutBetweenCharacters(r.Message, maxRefusalMessage))
		for _, other := range refusals[1:] {
			detail += fmt.Sprintf("; and for the node group %s with %s", other.Group, other.Code)
		}
		return scaling.RefusedOrderCause(r.Code), detail, nil
	}
	workers, err := autoscaledWorkers(p, st, *newest)
	if err != nil {
		return "", "", err
	}
	cause, limit := fullPool(*p.Autoscaler, workers)
	if cause == "" {
		return "", "", nil
	}
	waiting, err := newest.Unschedulable()
	if err != nil || len(waiting) == 0 {
		return "", "", err
	}
	names := make([]string, 0, len(waiting))
	for _, w := range waiting {
		names = append(names, w.Name)
	}
	return cause, fmt.Sprintf("the node report read at %s reads the autoscaler at %s while %d pods wait for a node: %s",
		newest.At.UTC().Format(time.RFC3339), limit, len(names), strings.Join(names, ", ")), nil
}

// fullPool is the cause of a pool that takes no more server beside workers and the limit that holds it, both empty
// while it takes one more of the smallest type it lists.
func fullPool(pool components.AutoscalerPool, workers []controlplane.Server) (cause, limit string) {
	if len(workers) >= pool.Max {
		return scaling.CauseAtMaximum, fmt.Sprintf("its maximum of %d Cloud workers", pool.Max)
	}
	if pool.MaxProcessors == 0 {
		return "", ""
	}
	used, smallest := 0, pool.MaxProcessors
	for _, s := range workers {
		used += serverProcessors(pool.TypeProcessors, s)
	}
	for _, name := range pool.ServerTypes {
		if processors, published := pool.TypeProcessors[name]; published {
			smallest = min(smallest, processors)
		}
	}
	if used+smallest <= pool.MaxProcessors {
		return "", ""
	}
	return scaling.CauseAtProcessorCeiling, fmt.Sprintf("%d of the %d processors its ceiling allows", used, pool.MaxProcessors)
}
