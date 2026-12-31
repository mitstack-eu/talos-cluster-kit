package controlplane

// The caller may run on the cluster whose default route it changes and lose its own way to Hetzner with that route, so
// where route keepers run, which need none, they move the route off a gateway that is to be replaced but has not failed.

import (
	"context"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// KeyRouteLeaves on the network holds the address of the gateway a policy in the cluster repository keeps the route
// keepers off, and once that policy is committed also an underscore and when it was, in Unix seconds.
const KeyRouteLeaves = "mitstack.dev/route-leaves"

// ClassRouteNotMoved refuses the replacement of a gateway the route keepers did not move the default route off in time.
const ClassRouteNotMoved = "route-not-moved"

// handoverDeadline is how long the route keepers have to move the route: three minutes and a sync for Argo CD to apply
// the policy, three for a keeper to move the route even when another died doing so, and the rest for either to fail or
// restart once.
const handoverDeadline = 4 * report.Interval

// handover has the route keepers move the default route off a gateway to be replaced.
type handover struct {
	p       Plane
	network Network
}

// leaving is the address the route keepers are kept off and since when, zero until the policy is known to be committed,
// and false when none is recorded or the plane cannot write the cluster repository.
func (h handover) leaving() (netip.Addr, time.Time, bool, error) {
	label, ok := h.network.Labels[KeyRouteLeaves]
	if !ok || !h.p.Removals.writable() {
		return netip.Addr{}, time.Time{}, false, nil
	}
	address, since, committed := strings.Cut(label, "_")
	gateway, err := netip.ParseAddr(address)
	if err != nil {
		return netip.Addr{}, time.Time{}, false, fmt.Errorf("network %d's label %s: %w", h.network.ID, KeyRouteLeaves, err)
	}
	if !committed {
		return gateway, time.Time{}, true, nil
	}
	unix, err := strconv.ParseInt(since, 10, 64)
	if err != nil {
		return netip.Addr{}, time.Time{}, false, fmt.Errorf("network %d's label %s: %w", h.network.ID, KeyRouteLeaves, err)
	}
	return gateway, time.Unix(unix, 0).UTC(), true, nil
}

// possible reports whether the newest node report lists a route keeper, whether or not it runs: a caller behind the
// route that moved it itself while none runs would leave the cluster without one for good.
func (h handover) possible(ctx context.Context) (bool, error) {
	if !h.p.Removals.writable() || h.p.ReadReport == nil {
		return false, nil
	}
	read, err := h.p.ReadReport(ctx, time.Time{})
	if err != nil || read == nil {
		return false, err
	}
	pods, _, err := read.PodsOf("DaemonSet", components.AutoscalerNamespace, components.RouteKeeperName)
	return len(pods) > 0, err
}

// begin keeps the route keepers off old, has no step while they have yet to move the route, and refuses from the
// deadline on until they did.
func (h handover) begin(ctx context.Context, old Server) (Step, bool, error) {
	address, err := netip.ParseAddr(gatewayAddressOf(old))
	if err != nil {
		return Step{}, false, err
	}
	leaving, since, recorded, err := h.leaving()
	if err != nil {
		return Step{}, false, err
	}
	path := components.RouteKeeperLeavesPath(address)
	if recorded && leaving == address && !since.IsZero() {
		if h.p.now().Before(since.Add(handoverDeadline)) {
			return Step{}, false, nil
		}
		return Step{}, false, refuse(ClassRouteNotMoved,
			"%s keeps network %d's default route, since the cluster's route keepers did not move it within %s of %s, so nothing replaces that gateway until the route goes via another; check that Argo CD applied %s, that the %s pods in %s run, and what they log; that file stays in the cluster repository until a call that finds the route moved takes it out, and the keepers do not use that gateway while it does",
			gatewayName(old), h.network.ID, handoverDeadline, stampOf(since), path, components.RouteKeeperName, components.AutoscalerNamespace)
	}
	policy, err := components.RouteKeeperLeaves(address)
	if err != nil {
		return Step{}, false, err
	}
	return Step{"keep the cluster's route keepers off the gateway in " + old.Location + ", so they move the route off it", func(ctx context.Context) error {
		// The record goes first, since end takes out only a policy the network's label names.
		if err := h.record(ctx, address.String()); err != nil {
			return err
		}
		// Commit lands only on the main that Held read.
		held, err := h.holds(ctx, path)
		if err != nil {
			return err
		}
		if !held {
			if err := h.p.Removals.Commit(ctx, path, policy); err != nil {
				return fmt.Errorf("keeping the route keepers off %s: %w", gatewayName(old), err)
			}
		}
		if err := h.record(ctx, address.String()+"_"+strconv.FormatInt(h.p.now().Unix(), 10)); err != nil {
			return err
		}
		h.p.notify(ctx, "keeps the cluster's route keepers off %s, which is to be replaced, so they route the network via another", gatewayName(old))
		return nil
	}}, true, nil
}

// refuseUpgrade answers an upgrade with refused and has the next call give the keepers their whole time again, since a
// caller may take the refusal as final and send the upgrade again only later.
func (h handover) refuseUpgrade(refused *Refusal) Step {
	return Step{"refuse the upgrade, since the route keepers did not move the default route in time", func(ctx context.Context) error {
		if err := h.record(ctx, h.withoutTime()); err != nil {
			// Joined to the refusal, this failure would hide its class from the caller.
			h.p.notify(ctx, "gives the route keepers no new time yet, so the next call refuses too: %s", err)
		}
		return refuse(refused.Class, "%s; once the route goes via another gateway, send the upgrade again", refused.Message)
	}}
}

// withoutTime is the network's record without when its policy was committed, "" when it has none.
func (h handover) withoutTime() string {
	address, _, _ := strings.Cut(h.network.Labels[KeyRouteLeaves], "_")
	return address
}

// end gives a gateway's address back to the route keepers once the default route goes elsewhere or the gateway stays.
// While the route is missing it keeps the record, which routeStep goes by.
func (h handover) end(ctx context.Context, st State) (Step, bool, error) {
	leaving, _, ok, err := h.leaving()
	route, has := DefaultRouteOf(h.network)
	if err != nil || !ok || !has {
		return Step{}, false, err
	}
	if route.Gateway == leaving.String() {
		if goes, err := h.replaces(ctx, st, route.Gateway); err != nil || goes {
			return Step{}, false, err
		}
	}
	path := components.RouteKeeperLeavesPath(leaving)
	held, err := h.holds(ctx, path)
	if err != nil {
		return Step{}, false, err
	}
	return Step{"let the cluster's route keepers use " + leaving.String() + " again", func(ctx context.Context) error {
		if held {
			if err := h.p.Removals.Commit(ctx, path, nil); err != nil {
				return fmt.Errorf("letting the route keepers use %s again: %w", leaving, err)
			}
		}
		return h.record(ctx, "")
	}}, true, nil
}

// replaces reports whether an upgrade or a renewal still replaces the gateway at address.
func (h handover) replaces(ctx context.Context, st State, address string) (bool, error) {
	gw, ok := st.gatewayAt(address)
	if !ok {
		return false, nil
	}
	r, err := h.p.replacement(st, h.network)
	if err != nil {
		return false, err
	}
	going := r.stale
	if !r.active {
		if going, err = h.p.dueForRenewal(ctx, st, h.network); err != nil {
			return false, err
		}
	}
	return slices.ContainsFunc(going, func(s Server) bool { return s.ID == gw.ID }), nil
}

// problem names the gateway the route keepers have yet to move the route off, or an address they are still kept off
// though the route goes via another. From the deadline on the gateway is none, since it serves and begin refuses.
func (h handover) problem(via Server) (string, error) {
	leaving, since, ok, err := h.leaving()
	if err != nil || !ok {
		return "", err
	}
	if leaving.String() != gatewayAddressOf(via) {
		return fmt.Sprintf("the cluster's route keepers are still kept off %s, though network %d's default route goes to %s", leaving, h.network.ID, gatewayName(via)), nil
	}
	if !since.IsZero() && !h.p.now().Before(since.Add(handoverDeadline)) {
		return "", nil
	}
	return fmt.Sprintf("network %d waits for the cluster's route keepers to move the default route off %s, which is to be replaced; they do once Argo CD applied %s",
		h.network.ID, gatewayName(via), components.RouteKeeperLeavesPath(leaving)), nil
}

func (h handover) holds(ctx context.Context, path string) (bool, error) {
	held, err := h.p.Removals.Held(ctx)
	if err != nil {
		return false, fmt.Errorf("listing the files the cluster repository holds: %w", err)
	}
	return slices.Contains(held, path), nil
}

// record sets the network's label to value, and takes it off for an empty one.
func (h handover) record(ctx context.Context, value string) error {
	labels := maps.Clone(h.network.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[KeyRouteLeaves] = value
	if value == "" {
		delete(labels, KeyRouteLeaves)
	}
	if err := h.p.API.SetNetworkLabels(ctx, h.network.ID, labels); err != nil {
		return fmt.Errorf("recording on network %d which gateway the route keepers are kept off: %w", h.network.ID, err)
	}
	return nil
}
