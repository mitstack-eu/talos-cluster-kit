package robotcluster

// The gateway CA's key lives only in the block's own secret, so each request carries it back to sign a replacement.

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/helpers/redundancy"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// The keys of the block's own secrets that hold the gateway CA.
const (
	OwnGatewayCACert = "gatewayCaCert"
	OwnGatewayCAKey  = "gatewayCaKey"
)

func gatewayCA(d contract.Desired) *gateway.CA {
	cert, key := d.OwnSecrets[OwnGatewayCACert], d.OwnSecrets[OwnGatewayCAKey]
	if cert == "" || key == "" {
		return nil
	}
	return &gateway.CA{Cert: []byte(cert), Key: []byte(key)}
}

func ownSecrets(ca gateway.CA) map[string]string {
	return map[string]string{OwnGatewayCACert: string(ca.Cert), OwnGatewayCAKey: string(ca.Key)}
}

// WithGateways lets the plane sign with the kept CA, read node reports and replace gateways on upgrade alone.
func (k *Cluster) WithGateways(ctx context.Context, p controlplane.Plane, d contract.Desired) controlplane.Plane {
	return k.withReports(ctx, p, d, k.reportsOf(d))
}

// withReports is WithGateways reading the node reports through reports, which the caller reads too.
func (k *Cluster) withReports(ctx context.Context, p controlplane.Plane, d contract.Desired, reports *GatewayReports) controlplane.Plane {
	env, _ := events.EnvelopeFrom(ctx)
	p.GatewayCA, p.Upgrading = gatewayCA(d), env.Operation == OperationUpgrade
	p.ReadGateway, p.ReadReport = reports.ReadGateway, reports.ReadReport
	// A plane that reads no enrolment is never built again, which a hosting cluster must not be, since it alone holds
	// the platform's state.
	if !HostsPlatform(d) {
		p.ReadEnrolment = func(ctx context.Context) (bool, error) {
			at, err := k.cfg.EnrolledAt(ctx, d, d.SubscriptionID)
			return at != nil, err
		}
	}
	p.Guard = GuardRemoval
	p.Notify = func(ctx context.Context, detail string) { k.narrate(ctx, d, detail) }
	return p
}

// judgingGateways is withReports with the telemetry, hosting set and runners' room the release's gateway list is built
// from, so a plane that already holds d's runner and Harbor inputs tells a stale gateway as the upgrade does.
func (k *Cluster) judgingGateways(ctx context.Context, p controlplane.Plane, d contract.Desired, st controlplane.State, reports *GatewayReports) (controlplane.Plane, error) {
	p = withTelemetry(k.withReports(ctx, p, d, reports), d)
	if HostsPlatform(d) {
		// A hosting cluster's gateways mirror the hosting set's list; reading it installs nothing.
		p.Hosting = &controlplane.Hosting{}
	}
	return p, fillRunnerRoom(ctx, p, d, st, reports)
}

// GuardRemoval judges the kit's removal through block-kit's redundancy guard, which the kit's root module cannot import.
func GuardRemoval(set redundant.Set, member string, stepStart time.Time) error {
	minimum := map[redundant.Minimum]redundancy.Minimum{
		redundant.Majority: redundancy.Majority(), redundant.AllButOne: redundancy.AllButOne(), redundant.NoRedundancy: redundancy.NoRedundancy(),
	}[set.Minimum]
	judged := redundancy.Set{Name: set.Name, Minimum: minimum}
	for _, m := range set.Members {
		read := redundancy.Member{Name: m.Name}
		if m.Reading != nil {
			read.Reading = &redundancy.Reading{At: m.Reading.At, Serving: m.Reading.Serving}
		}
		judged.Members = append(judged.Members, read)
	}
	return judged.AllowRemoval(member, stepStart)
}

func (k *Cluster) narrate(ctx context.Context, d contract.Desired, detail string) {
	if err := k.cfg.EmitProgress(ctx, detail); err != nil {
		log.Printf("%s: subscription %s: %s, which the callback did not record: %v", k.cfg.Block, d.SubscriptionID, detail, err)
		return
	}
	log.Printf("%s: subscription %s: %s", k.cfg.Block, d.SubscriptionID, detail)
}

// GatewayReports reads the subscription's node reports and its gateways' newest readings once per call, however many
// gateways the call reads.
type GatewayReports struct {
	load    func(ctx context.Context) ([]observe.NodeReport, error)
	once    sync.Once
	reports []observe.NodeReport
	err     error

	// stated adds the gateways the cluster stated since the newest of the reports; nil adds none.
	stated       func(ctx context.Context, reports []observe.NodeReport) ([]observe.NodeReport, error)
	gatewaysOnce sync.Once
	gateways     []observe.NodeReport
	gatewaysErr  error
}

// NewGatewayReports reads the reports through load, on the first read alone.
func NewGatewayReports(load func(ctx context.Context) ([]observe.NodeReport, error)) *GatewayReports {
	return &GatewayReports{load: load}
}

func (k *Cluster) reportsOf(d contract.Desired) *GatewayReports {
	reports := NewGatewayReports(func(ctx context.Context) ([]observe.NodeReport, error) {
		return k.cfg.NodeReports(ctx, d, d.SubscriptionID)
	})
	reports.stated = func(ctx context.Context, reports []observe.NodeReport) ([]observe.NodeReport, error) {
		return k.withFact(ctx, d, reports, contract.FactGateways, "gateways")
	}
	return reports
}

func (g *GatewayReports) loaded(ctx context.Context) {
	g.once.Do(func() { g.reports, g.err = g.load(ctx) })
}

func (g *GatewayReports) gatewaysLoaded(ctx context.Context) {
	g.loaded(ctx)
	g.gatewaysOnce.Do(func() {
		if g.gateways, g.gatewaysErr = g.reports, g.err; g.err == nil && g.stated != nil {
			g.gateways, g.gatewaysErr = g.stated(ctx, g.reports)
		}
	})
}

// ReadReport answers with the newest report received after since, read at its madeAt, else when mitstack received it.
// A failed read of the reports fails the call, since no report would read as the cluster sending none.
func (g *GatewayReports) ReadReport(ctx context.Context, since time.Time) (*report.Read, error) {
	return g.newest(ctx, false, since)
}

// newest is the newest report received after since, or with fullOnly the newest that read everything, read at its
// madeAt, and nil while none has arrived.
func (g *GatewayReports) newest(ctx context.Context, fullOnly bool, since time.Time) (*report.Read, error) {
	g.loaded(ctx)
	if g.err != nil {
		return nil, fmt.Errorf("the node reports cannot be read: %w", g.err)
	}
	reports := g.reports
	if fullOnly {
		reports = fullReports(reports)
	}
	newest := operator.NewestReport(reports, since)
	if newest == nil {
		return nil, nil
	}
	read := readOf(*newest)
	return &read, nil
}

func (g *GatewayReports) readAll(ctx context.Context) ([]report.Read, error) {
	g.loaded(ctx)
	if g.err != nil {
		return nil, fmt.Errorf("the node reports cannot be read: %w", g.err)
	}
	reads := make([]report.Read, 0, len(g.reports))
	for _, r := range g.reports {
		reads = append(reads, readOf(r))
	}
	return reads, nil
}

func readOf(r observe.NodeReport) report.Read {
	read := report.Read{Body: r.Body, At: r.ReceivedAt}
	var body struct {
		MadeAt *time.Time `json:"madeAt"`
	}
	if json.Unmarshal(r.Body, &body) == nil && body.MadeAt != nil {
		read.At = body.MadeAt.UTC()
	}
	return read
}

// ReadGateway answers from the newest report received after since. A report that cannot be read, or names no gateway,
// reads nothing, so the route stays and an upgrade waits on it.
func (g *GatewayReports) ReadGateway(ctx context.Context, address string, since time.Time) (controlplane.GatewayReading, error) {
	g.gatewaysLoaded(ctx)
	if g.gatewaysErr != nil {
		return controlplane.GatewayReading{Detail: "the node reports cannot be read: " + g.gatewaysErr.Error()}, nil
	}
	newest := operator.NewestReport(g.gateways, since)
	if newest == nil {
		return controlplane.GatewayReading{Detail: "the cluster has sent no node report since " + since.UTC().Format(time.RFC3339)}, nil
	}
	at := newest.ReceivedAt.UTC().Format(time.RFC3339)
	addr, err := netip.ParseAddr(address)
	if err != nil {
		return controlplane.GatewayReading{}, fmt.Errorf("the gateway's address %q: %w", address, err)
	}
	served := g.servedSince(addr, since)
	switch read := report.GatewayOf(newest.Body, addr, since, newest.ReceivedAt); {
	case !read.Named && read.Reason != "":
		return controlplane.GatewayReading{ServedSince: served, Detail: fmt.Sprintf("the node report received at %s: %s", at, read.Reason)}, nil
	case !read.Named:
		return controlplane.GatewayReading{ServedSince: served, Detail: fmt.Sprintf("the node report received at %s names no gateway at %s", at, address)}, nil
	case read.Passed:
		return controlplane.GatewayReading{Read: true, Serving: true, At: read.At, ServedSince: served, Detail: "the node report received at " + at + " reads its mirror answering"}, nil
	default:
		return controlplane.GatewayReading{Read: true, At: read.At, FailedBefore: g.failedBefore(addr, since, read.ProbedAt), ServedSince: served,
			Detail: fmt.Sprintf("the node report received at %s reads its mirror not answering: %s", at, read.Reason)}, nil
	}
}

// servedSince is GatewayReading's ServedSince, which the kept reports reach back to only when one is from before since.
func (g *GatewayReports) servedSince(address netip.Addr, since time.Time) bool {
	reachesBack := false
	for _, r := range g.gateways {
		if !r.ReceivedAt.After(since) {
			reachesBack = true
		} else if read := report.GatewayOf(r.Body, address, since, r.ReceivedAt); read.Named && read.Passed {
			return true
		}
	}
	return !reachesBack
}

// failedBefore is when the outside probe took its newest reading of the gateway at address at least ReadingsApart before
// probed, when that one is after since and it and each one the probe took up to probed did not serve, else zero.
func (g *GatewayReports) failedBefore(address netip.Addr, since, probed time.Time) time.Time {
	newestFirst := slices.SortedFunc(slices.Values(g.gateways), func(a, b observe.NodeReport) int { return b.ReceivedAt.Compare(a.ReceivedAt) })
	for _, r := range newestFirst {
		if !r.ReceivedAt.After(since) {
			break
		}
		read := report.GatewayOf(r.Body, address, since, r.ReceivedAt)
		if !read.Named || read.ProbedAt.IsZero() || !read.ProbedAt.Before(probed) {
			continue
		}
		if read.Passed {
			return time.Time{}
		}
		if probed.Sub(read.ProbedAt) >= controlplane.ReadingsApart {
			return read.ProbedAt
		}
	}
	return time.Time{}
}
