package controlplane

// The ingress load balancers, one in each location, where one added beside the first of a running hosting cluster stays
// empty until Traefik is proven to trust it.

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// ingressAddresses fix where each location's ingress load balancer joins the network, the addresses Traefik trusts.
var ingressAddresses = ingressAddressByLocation()

func ingressAddressByLocation() map[string]string {
	addresses := components.IngressLoadBalancerAddresses
	if len(addresses) != len(Locations) {
		panic(fmt.Sprintf("Traefik's render trusts %d ingress load balancers, and a cluster has one in each of %d locations", len(addresses), len(Locations)))
	}
	byLocation := map[string]string{}
	for i, loc := range Locations {
		byLocation[loc] = addresses[i].String()
	}
	return byLocation
}

// ingressLocations are where the plane keeps an ingress load balancer: each of its locations, but only the first of a
// cluster with a single gateway or of one an earlier release built with one load balancer, until an upgrade begins.
func (p Plane) ingressLocations(st State, network Network) ([]string, error) {
	locations := p.NodeLocations()
	if !st.HasServers() {
		return locations, nil
	}
	if st.SingleGateway() {
		return []string{GatewayLocation}, nil
	}
	if slices.ContainsFunc(st.LoadBalancers[RoleIngress], func(lb LoadBalancer) bool { return lb.Location != GatewayLocation }) ||
		slices.ContainsFunc(st.Servers[RoleGateway], knowsEveryIngress) {
		return locations, nil
	}
	r, err := p.replacement(st, network)
	if err != nil {
		return nil, err
	}
	if !r.active {
		return []string{GatewayLocation}, nil
	}
	return locations, nil
}

// ingressLoadBalancers are the ones the plane keeps, each without a service or target while it is closed and Traefik's
// trust is unproven, with unread as why that proof could not be read.
func (p Plane) ingressLoadBalancers(ctx context.Context, st State, network Network) (wants []LoadBalancerSpec, unread, err error) {
	locations, err := p.ingressLocations(st, network)
	if err != nil {
		return nil, nil, err
	}
	trusted := true
	if slices.ContainsFunc(locations, func(loc string) bool { return p.ingressClosed(st, loc) }) {
		var gap string
		gap, unread = p.ingressTrustGap(ctx)
		trusted = gap == "" && unread == nil
	}
	for _, loc := range locations {
		want := p.ingressLoadBalancer(network.ID, loc)
		if !trusted && p.ingressClosed(st, loc) {
			want.Services, want.TargetSelector, want.TargetIPs = nil, "", nil
		}
		wants = append(wants, want)
	}
	return wants, unread, nil
}

// ingressStep is the first change the ingress load balancers need.
func (p Plane) ingressStep(st State, network Network, wants []LoadBalancerSpec) (Step, bool) {
	for _, want := range wants {
		if step, ok := p.loadBalancerStep(st, network, want, ingressAddresses[want.Location]); ok {
			return step, true
		}
	}
	return Step{}, false
}

// ingressAfterWorkers is whether a running cluster repairs its nodes and workers before it creates or finishes loc's
// ingress load balancer, since Hetzner can refuse one and no address is published before it is open.
func (p Plane) ingressAfterWorkers(st State, loc string) bool {
	if loc == GatewayLocation || len(st.Servers[RoleNode]) == 0 {
		return false
	}
	lb, _ := st.LoadBalancerIn(RoleIngress, loc)
	// While the first worker awaits its install no load balancer has a target, and there is no worker to repair.
	return !lb.servesWeb() || !lb.targetsAny() && !p.AwaitsWorker
}

func (lb LoadBalancer) servesWeb() bool { return lb.serves(httpPort) && lb.serves(httpsPort) }

func (lb LoadBalancer) targetsAny() bool { return len(lb.TargetSelectors)+len(lb.TargetIPs) > 0 }

// onceEveryIngressStands holds the replacement of gateways while an ingress load balancer they must know is missing.
func (p Plane) onceEveryIngressStands(next gatewayStep) gatewayStep {
	return func(ctx context.Context, st State, s site) (Step, bool, error) {
		locations, err := p.ingressLocations(st, s.network)
		if err != nil || slices.ContainsFunc(locations, func(loc string) bool {
			lb, _ := st.LoadBalancerIn(RoleIngress, loc)
			return lb.PrivateIPs[s.network.ID] == ""
		}) {
			return Step{}, false, err
		}
		return next(ctx, st, s)
	}
}

// ingressClosed is whether loc's ingress load balancer may send no visitor before Traefik is proven to trust it, since
// Traefik drops the PROXY header of a sender it does not trust.
func (p Plane) ingressClosed(st State, loc string) bool {
	// Traefik always trusted the first one, and a cluster with no server yet has no visitor to misname.
	if p.Hosting == nil || loc == GatewayLocation || !st.HasServers() {
		return false
	}
	lb, _ := st.LoadBalancerIn(RoleIngress, loc)
	return len(lb.Services) == 0
}

func (p Plane) ingressTrustGap(ctx context.Context) (string, error) {
	if p.IngressTrust == nil {
		return "nothing reads which senders Traefik trusts", nil
	}
	gap, err := p.IngressTrust(ctx)
	if err != nil {
		return "", fmt.Errorf("reading whether every Traefik trusts the ingress load balancers: %w", err)
	}
	return gap, nil
}

// IngressWait names the first ingress load balancer that takes no visitor yet and why, once the gateways take this
// release's list, and is empty before then, since only an Update brings the Traefik that trusts it.
func (p Plane) IngressWait(ctx context.Context, st State) (string, error) {
	awaits, err := p.GatewaysAwaitRelease(st)
	if err != nil || awaits {
		return "", err
	}
	for _, loc := range p.NodeLocations() {
		lb, ok := st.LoadBalancerIn(RoleIngress, loc)
		if !ok || !p.ingressClosed(st, loc) {
			continue
		}
		gap, err := p.ingressTrustGap(ctx)
		if err != nil || gap == "" {
			return "", err
		}
		return fmt.Sprintf("the ingress load balancer %d in %s takes no visitor until every Traefik trusts it: %s", lb.ID, loc, gap), nil
	}
	return "", nil
}

// ingressLoadBalancer serves ports 80 and 443 on its public address to the edge NodePorts, with PROXY protocol, of
// every node, or of every worker when apps run on workers, since the edge runs only where apps do.
func (p Plane) ingressLoadBalancer(networkID int64, loc string) LoadBalancerSpec {
	spec := LoadBalancerSpec{
		Name:            p.LocatedName(RoleIngress, loc),
		Type:            loadBalancerType,
		Location:        loc,
		Labels:          p.Labels(RoleIngress),
		NetworkID:       networkID,
		PublicInterface: true,
		Services: []Service{
			{ListenPort: httpPort, DestinationPort: httpNodePort, ProxyProtocol: true},
			{ListenPort: httpsPort, DestinationPort: httpsNodePort, ProxyProtocol: true},
		},
		TargetSelector: p.RoleSelector(RoleNode),
	}
	if p.AppsOnWorkers {
		spec.TargetSelector, spec.TargetIPs = "", slices.Clone(p.WorkerAddresses)
	}
	if p.IngressTargetsCloudPool {
		spec.TargetSelector = p.RoleSelector(RoleCloudWorker)
	}
	return spec
}

// ingressPublicAddresses are the hosts a gateway forwards port 80 to: every ingress load balancer that stands, an empty
// one too, so opening it replaces no gateway, and one Hetzner refused keeps no lost gateway from being built again.
func (p Plane) ingressPublicAddresses(st State, network Network) ([]netip.Addr, error) {
	locations, err := p.ingressLocations(st, network)
	if err != nil {
		return nil, err
	}
	var out []netip.Addr
	for _, loc := range locations {
		lb, ok := st.LoadBalancerIn(RoleIngress, loc)
		if !ok {
			continue
		}
		address, err := netip.ParseAddr(lb.AssignedPublicIPv4)
		if err != nil {
			return nil, fmt.Errorf("the ingress load balancer in %s has no public address: %w", loc, err)
		}
		out = append(out, address)
	}
	return out, nil
}

// openIngressLocations are the locations whose ingress load balancer takes visitors on both web ports and sends them to
// a target, the first always among them.
func (st State) openIngressLocations() []string {
	return slices.DeleteFunc(slices.Clone(Locations), func(loc string) bool {
		lb, _ := st.LoadBalancerIn(RoleIngress, loc)
		return loc != GatewayLocation && (!lb.servesWeb() || !lb.targetsAny())
	})
}

// IngressAddresses is the one source of the public addresses visitors reach the cluster at, each under its location: the
// first location's always, empty while the state holds none, and another's once its load balancer is open. One whose
// public interface is off keeps the address Hetzner returns for it, since visitors' DNS still names it.
func (st State) IngressAddresses() map[string]string {
	out := map[string]string{}
	for _, loc := range st.openIngressLocations() {
		lb, _ := st.LoadBalancerIn(RoleIngress, loc)
		out[loc] = lb.AssignedPublicIPv4
	}
	return out
}

// ingressReach says which load balancers reach the nodes and which servers the ingress load balancers target.
func (p Plane) ingressReach(st State) string {
	open := strings.Join(st.openIngressLocations(), ", ")
	var targets []string
	if p.IngressTargetsCloudPool {
		targets = append(targets, "the Cloud pool's workers")
	}
	if p.AppsOnWorkers && (len(p.WorkerAddresses) > 0 || !p.IngressTargetsCloudPool) {
		targets = append(targets, "the workers at "+strings.Join(p.WorkerAddresses, ", "))
	}
	closed := slices.DeleteFunc(slices.Clone(Locations), func(loc string) bool {
		_, ok := st.LoadBalancerIn(RoleIngress, loc)
		return !ok || !p.ingressClosed(st, loc)
	})
	waiting := ""
	if len(closed) > 0 {
		waiting = " while the ones in " + strings.Join(closed, ", ") + " take no visitor until an Update brings the Traefik that trusts them"
	}
	if len(targets) == 0 {
		return "an API load balancer in " + GatewayLocation + " and an ingress load balancer in " + open + " reach them" + waiting
	}
	return "an API load balancer in " + GatewayLocation + " reaches them, and its ingress load balancer in " + open + " " + strings.Join(targets, " and ") + waiting
}
