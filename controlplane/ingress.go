package controlplane

// The ingress load balancers: one in each location, each empty until every Traefik trusts it.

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
// cluster an earlier release built with one, until an Update replaces the gateways, which hold each one's address.
func (p Plane) ingressLocations(st State, network Network) ([]string, error) {
	locations := p.NodeLocations()
	if !st.HasServers() {
		return locations, nil
	}
	if st.SingleGateway() {
		return []string{GatewayLocation}, nil
	}
	if slices.ContainsFunc(st.LoadBalancers[RoleIngress], func(lb LoadBalancer) bool { return lb.Location != GatewayLocation }) {
		return locations, nil
	}
	r, err := p.replacement(st, network)
	if err != nil {
		return nil, err
	}
	if !r.active && len(r.stale) == len(locations) {
		return []string{GatewayLocation}, nil
	}
	return locations, nil
}

// ingressLoadBalancers are the ones the plane keeps, each without a service or target while it is closed and Traefik's
// trust is unproven.
func (p Plane) ingressLoadBalancers(ctx context.Context, st State, network Network) ([]LoadBalancerSpec, error) {
	locations, err := p.ingressLocations(st, network)
	if err != nil {
		return nil, err
	}
	gap := ""
	if slices.ContainsFunc(locations, func(loc string) bool { return p.ingressClosed(st, loc) }) {
		if gap, err = p.ingressTrustGap(ctx); err != nil {
			return nil, err
		}
	}
	var out []LoadBalancerSpec
	for _, loc := range locations {
		want := p.ingressLoadBalancer(network.ID, loc)
		if gap != "" && p.ingressClosed(st, loc) {
			want.Services, want.TargetSelector, want.TargetIPs = nil, "", nil
		}
		out = append(out, want)
	}
	return out, nil
}

// ingressClosed is whether loc's ingress load balancer may send no visitor before Traefik is proven to trust it, since
// Traefik drops the PROXY header of a sender it does not trust. The first one, which Traefik always trusted, one that
// serves, and one of a cluster with no server or no Traefik of the kit's wait on no proof.
func (p Plane) ingressClosed(st State, loc string) bool {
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

// ingressPublicAddresses are the hosts a gateway forwards port 80 to: every ingress load balancer the plane keeps, an
// empty one too, so opening it replaces no gateway.
func (p Plane) ingressPublicAddresses(st State, network Network) ([]netip.Addr, error) {
	locations, err := p.ingressLocations(st, network)
	if err != nil {
		return nil, err
	}
	var out []netip.Addr
	for _, loc := range locations {
		lb, _ := st.LoadBalancerIn(RoleIngress, loc)
		address, err := netip.ParseAddr(lb.PublicIPv4)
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
		open := lb.serves(httpPort) && lb.serves(httpsPort) && len(lb.TargetSelectors)+len(lb.TargetIPs) > 0
		return loc != GatewayLocation && !open
	})
}

// IngressAddresses is the one source of the public addresses visitors reach the cluster at, each under its location: the
// first location's always, empty while the state holds none, and another's once its load balancer is open.
func (st State) IngressAddresses() map[string]string {
	out := map[string]string{}
	for _, loc := range st.openIngressLocations() {
		lb, _ := st.LoadBalancerIn(RoleIngress, loc)
		out[loc] = lb.PublicIPv4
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
	if len(targets) == 0 {
		return "an API load balancer in " + GatewayLocation + " and an ingress load balancer in " + open + " reach them"
	}
	return "an API load balancer in " + GatewayLocation + " reaches them, and its ingress load balancer in " + open + " " + strings.Join(targets, " and ")
}
