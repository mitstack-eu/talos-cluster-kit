package controlplane

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// State is every Hetzner resource that carries a subscription's labels, sorted by role.
type State struct {
	// ListedAt is when the listing began, so a server that runs unlisted came up after it.
	ListedAt  time.Time
	Networks  []Network
	Firewalls []Firewall
	// WorkerFirewalls stand only while a call works alone: that call's claim, and the firewall of a dedicated server's helper.
	WorkerFirewalls []Firewall
	Servers         map[Role][]Server
	LoadBalancers   map[Role][]LoadBalancer
	// Snapshots are the cluster's own images, and WorkerSnapshots the worker images.
	Snapshots       []Snapshot
	WorkerSnapshots []Snapshot
	// Project is every server of the project, the cluster's and any other, listed only while the autoscaler is on.
	Project []Server
}

// Read lists every resource of the plane's subscription, once per request when its API is ReadOncePerRequest's own
// rather than a wrapper around it.
func (p Plane) Read(ctx context.Context) (State, error) {
	if once, ok := p.API.(*readOncePerRequest); ok {
		return once.read(ctx, p)
	}
	return p.list(ctx)
}

// ReadNetworks lists only the subscription's networks, so no other kind's failed list reaches its caller, and keeps that
// list for the request's Plane.Read unless a write overlapped it.
func (p Plane) ReadNetworks(ctx context.Context) ([]Network, error) {
	if once, ok := p.API.(*readOncePerRequest); ok {
		return once.networks(ctx, p)
	}
	return p.API.ListNetworks(ctx, p.Selector())
}

// listNetworks takes the network list the request kept, and otherwise lists without keeping, since
// Plane.Read keeps its lists only when every one of them answers and no write overlaps them.
func (p Plane) listNetworks(ctx context.Context) ([]Network, error) {
	if once, ok := p.API.(*readOncePerRequest); ok {
		if kept, ok := once.keptNetworks(ctx, p); ok {
			return kept, nil
		}
	}
	return p.API.ListNetworks(ctx, p.Selector())
}

// listServers lists the subscription's servers, picked on a cluster that holds its project's token from one listing of
// the whole project, which it keeps in st.
func (p Plane) listServers(ctx context.Context, st *State) ([]Server, error) {
	if !p.holdsProjectToken() {
		servers, err := p.API.ListServers(ctx, p.Selector())
		if err != nil {
			return nil, fmt.Errorf("listing the subscription's servers: %w", err)
		}
		return servers, nil
	}
	project, err := p.API.ListServers(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("listing every server of the project: %w", err)
	}
	st.Project = project
	return slices.DeleteFunc(slices.Clone(project), func(s Server) bool { return !p.carries(s) }), nil
}

func (p Plane) list(ctx context.Context) (State, error) {
	sel := p.Selector()
	st := State{ListedAt: p.now(), Servers: map[Role][]Server{}, LoadBalancers: map[Role][]LoadBalancer{}}
	servers, err := p.listServers(ctx, &st)
	if err != nil {
		return st, err
	}
	for _, s := range servers {
		st.Servers[Role(s.Labels[KeyRole])] = append(st.Servers[Role(s.Labels[KeyRole])], s)
	}
	lbs, err := p.API.ListLoadBalancers(ctx, sel)
	if err != nil {
		return st, fmt.Errorf("listing the subscription's load balancers: %w", err)
	}
	for _, lb := range lbs {
		st.LoadBalancers[Role(lb.Labels[KeyRole])] = append(st.LoadBalancers[Role(lb.Labels[KeyRole])], lb)
	}
	if st.Networks, err = p.listNetworks(ctx); err != nil {
		return st, fmt.Errorf("listing the subscription's networks: %w", err)
	}
	firewalls, err := p.API.ListFirewalls(ctx, sel)
	if err != nil {
		return st, fmt.Errorf("listing the subscription's firewalls: %w", err)
	}
	for _, fw := range firewalls {
		if role := Role(fw.Labels[KeyRole]); role == RoleHelper || role == RoleWorkerClaim || fw.Name == p.Name(RoleWorkerClaim) {
			st.WorkerFirewalls = append(st.WorkerFirewalls, fw)
		} else {
			st.Firewalls = append(st.Firewalls, fw)
		}
	}
	snapshots, err := p.API.ListSnapshots(ctx, sel)
	if err != nil {
		return st, fmt.Errorf("listing the subscription's snapshots: %w", err)
	}
	for _, snap := range snapshots {
		if Role(snap.Labels[KeyRole]) == RoleWorkerImage {
			st.WorkerSnapshots = append(st.WorkerSnapshots, snap)
		} else {
			st.Snapshots = append(st.Snapshots, snap)
		}
	}
	return st, nil
}

func (st State) Network() (Network, bool) { return onlyOne(st.Networks) }

func (st State) Firewall() (Firewall, bool) { return onlyOne(st.Firewalls) }

func (st State) Server(r Role) (Server, bool) { return onlyOne(st.Servers[r]) }

func (st State) Snapshot() (Snapshot, bool) { return onlyOne(st.Snapshots) }

// WorkerSnapshot is the worker image the pool boots: the newest available, since a rebuild stands beside the image it
// replaces until no worker boots that, or else the one image still imaging.
func (st State) WorkerSnapshot() (Snapshot, bool) {
	var newest Snapshot
	for _, snap := range st.WorkerSnapshots {
		if snap.Status == SnapshotAvailable && snap.ID > newest.ID {
			newest = snap
		}
	}
	if newest.ID != 0 {
		return newest, true
	}
	return onlyOne(st.WorkerSnapshots)
}

// GatewayIn is the gateway Hetzner records in loc; of a gateway and its successor, the one holding loc's address.
func (st State) GatewayIn(loc string) (Server, bool) {
	if old, successor, ok := st.SuccessionIn(loc); ok && old.ID != 0 {
		network, _ := st.Network()
		if successor.Holds(network.ID, GatewayAddresses[loc]) {
			return successor, true
		}
		return old, true
	}
	return onlyOne(ServersIn(st.Servers[RoleGateway], loc))
}

// SuccessionIn is loc's gateway and the successor built to take its address, until the successor holds it and the
// gateway is gone; old is the zero Server once the gateway is gone before the successor took its address.
func (st State) SuccessionIn(loc string) (old, successor Server, ok bool) {
	gateways := ServersIn(st.Servers[RoleGateway], loc)
	switch len(gateways) {
	case 1:
		network, _ := st.Network()
		lone := gateways[0]
		return Server{}, lone, lone.Labels[KeyGatewaySucceeds] != "" && !lone.Holds(network.ID, GatewayAddresses[loc])
	case 2:
		for i, gw := range gateways {
			if other := gateways[1-i]; gw.Labels[KeyGatewaySucceeds] == strconv.FormatInt(other.ID, 10) {
				return other, gw, true
			}
		}
	}
	return Server{}, Server{}, false
}

// Holds reports whether the server holds addr on the network, as its own address or an alias.
func (s Server) Holds(networkID int64, addr string) bool {
	return s.PrivateIPs[networkID] == addr || slices.Contains(s.AliasIPs[networkID], addr)
}

// SharedGateway is the first location's gateway that exists, whose labels stand for every gateway's.
func (st State) SharedGateway() (Server, bool) {
	for _, loc := range Locations {
		if gw, ok := st.GatewayIn(loc); ok {
			return gw, true
		}
	}
	return Server{}, false
}

// SingleGateway reports whether the cluster predates a gateway in each location, which no gateway carrying the list
// label shows, so the block holds no CA to sign another gateway with.
func (st State) SingleGateway() bool {
	return len(st.Servers[RoleGateway]) > 0 && !slices.ContainsFunc(st.Servers[RoleGateway], func(s Server) bool {
		return s.Labels[KeyGatewayList] != ""
	})
}

func (st State) NodeIn(loc string) (Server, bool) {
	return onlyOne(ServersIn(st.Servers[RoleNode], loc))
}

func (st State) LoadBalancerIn(r Role, loc string) (LoadBalancer, bool) {
	return onlyOne(LoadBalancersIn(st.LoadBalancers[r], loc))
}

// ServersIn reads a location from Hetzner's own record of the server, never from its name or a label.
func ServersIn(servers []Server, loc string) []Server {
	return slices.DeleteFunc(slices.Clone(servers), func(s Server) bool { return s.Location != loc })
}

func LoadBalancersIn(lbs []LoadBalancer, loc string) []LoadBalancer {
	return slices.DeleteFunc(slices.Clone(lbs), func(lb LoadBalancer) bool { return lb.Location != loc })
}

func onlyOne[T any](items []T) (T, bool) {
	if len(items) != 1 {
		var none T
		return none, false
	}
	return items[0], true
}

// HasServers reports whether any server carries the subscription's labels.
func (st State) HasServers() bool {
	for _, servers := range st.Servers {
		if len(servers) > 0 {
			return true
		}
	}
	return false
}

func (st State) Empty() bool {
	count := len(st.Networks) + len(st.Firewalls) + len(st.WorkerFirewalls) + len(st.Snapshots) + len(st.WorkerSnapshots)
	for _, s := range st.Servers {
		count += len(s)
	}
	for _, lb := range st.LoadBalancers {
		count += len(lb)
	}
	return count == 0
}

// Duplicates names each role more than one resource carries; the plane touches nothing while any does.
func (st State) Duplicates() []string {
	var out []string
	add := func(what string, ids []int64) {
		if len(ids) > 1 {
			out = append(out, DuplicatesDetail(what, ids))
		}
	}
	add("network", IDs(st.Networks, func(n Network) int64 { return n.ID }))
	add("firewall", IDs(st.Firewalls, func(f Firewall) int64 { return f.ID }))
	add("snapshot", IDs(st.Snapshots, func(s Snapshot) int64 { return s.ID }))
	// Worker images of two configurations stand together while a rebuild replaces the earlier one.
	byConfig := map[string][]int64{}
	var configs []string
	for _, snap := range st.WorkerSnapshots {
		config := snap.Labels[KeyWorkerConfig]
		if _, seen := byConfig[config]; !seen {
			configs = append(configs, config)
		}
		byConfig[config] = append(byConfig[config], snap.ID)
	}
	for _, config := range configs {
		add("worker image snapshot", byConfig[config])
	}
	for _, r := range []Role{RoleBuilder, RoleServing, RoleWorkerBuilder} {
		add(string(r)+" server", IDs(st.Servers[r], ServerID))
	}
	for _, loc := range Locations {
		if _, _, succession := st.SuccessionIn(loc); !succession {
			add(loc+" gateway server", IDs(ServersIn(st.Servers[RoleGateway], loc), ServerID))
		}
		add(loc+" node server", IDs(ServersIn(st.Servers[RoleNode], loc), ServerID))
	}
	add(string(RoleAPI)+" load balancer", IDs(st.LoadBalancers[RoleAPI], LoadBalancerID))
	for _, loc := range Locations {
		add(loc+" "+string(RoleIngress)+" load balancer", IDs(LoadBalancersIn(st.LoadBalancers[RoleIngress], loc), LoadBalancerID))
	}
	return out
}

// DuplicatesDetail says how many resources of one kind carry the subscription's labels, and which.
func DuplicatesDetail(what string, ids []int64) string {
	named := make([]string, len(ids))
	for i, id := range ids {
		named[i] = strconv.FormatInt(id, 10)
	}
	return fmt.Sprintf("%d %ss carry this subscription's labels: %s", len(ids), what, strings.Join(named, ", "))
}

func ServerID(s Server) int64 { return s.ID }

func LoadBalancerID(lb LoadBalancer) int64 { return lb.ID }

func IDs[T any](items []T, id func(T) int64) []int64 {
	out := make([]int64, len(items))
	for i, item := range items {
		out[i] = id(item)
	}
	return out
}
