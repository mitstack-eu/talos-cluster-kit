package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

const (
	apiBalancer = "the API load balancer"
	// passedHost is the one host a gateway passes a pod's call on to, and passedPort where it takes one; the check names
	// both itself, since the commit it is built with may be older than the kit's own names for them.
	passedHost = "api.hetzner.cloud"
	passedPort = 8443
	// unverified is curl's exit when a server answered under a certificate it does not trust, which proves the way there.
	unverified        = "60"
	sentinelContainer = "sentinel"
	// networkWait is how long a pod goes on asking a gateway, longer than a new one was seen to wait for its network.
	networkWait = time.Minute
)

// networkPlace is a load balancer's place on a network, which it gets back when it is attached again. Selectors name the
// servers it reaches there, which Hetzner drops when it leaves the network and does not give back.
type networkPlace struct {
	Balancer  int64    `json:"balancer"`
	Network   int64    `json:"network"`
	Address   string   `json:"address"`
	Selectors []string `json:"selectors,omitempty"`
}

// apiPlace is where the cluster's API load balancer stands, and nil when none stands on a network.
func (z *zoneOutage) apiPlace(ctx context.Context) (*networkPlace, string, error) {
	selector := clusterSelector(z.in) + "," + controlplane.KeyRole + "=" + string(controlplane.RoleAPI)
	balancers, err := z.hc.LoadBalancer.AllWithOpts(ctx, hcloud.LoadBalancerListOpts{ListOpts: hcloud.ListOpts{LabelSelector: selector}})
	if err != nil {
		return nil, "", fmt.Errorf("reading %s: %w", apiBalancer, err)
	}
	for _, lb := range balancers {
		if z.in.label.ownsHetznerResource(lb.Labels) && lb.Location != nil && len(lb.PrivateNet) > 0 && lb.PrivateNet[0].Network != nil {
			return &networkPlace{Balancer: lb.ID, Network: lb.PrivateNet[0].Network.ID, Address: lb.PrivateNet[0].IP.String(),
				Selectors: privateSelectors(lb)}, lb.Location.Name, nil
		}
	}
	return nil, "", nil
}

// privateSelectors are the labels by which lb finds the servers it reaches over its network.
func privateSelectors(lb *hcloud.LoadBalancer) []string {
	var selectors []string
	for _, target := range lb.Targets {
		if target.LabelSelector != nil && target.UsePrivateIP {
			selectors = append(selectors, target.LabelSelector.Selector)
		}
	}
	return selectors
}

func (z *zoneOutage) detach(ctx context.Context, at *networkPlace) (*hcloud.Action, error) {
	action, _, err := z.hc.LoadBalancer.DetachFromNetwork(ctx, &hcloud.LoadBalancer{ID: at.Balancer},
		hcloud.LoadBalancerDetachFromNetworkOpts{Network: &hcloud.Network{ID: at.Network}})
	return action, err
}

// attach asks for the address the load balancer had, since every node and the certificates hold it.
func (z *zoneOutage) attach(ctx context.Context, at *networkPlace) (*hcloud.Action, error) {
	action, _, err := z.hc.LoadBalancer.AttachToNetwork(ctx, &hcloud.LoadBalancer{ID: at.Balancer},
		hcloud.LoadBalancerAttachToNetworkOpts{Network: &hcloud.Network{ID: at.Network}, IP: net.ParseIP(at.Address)})
	return action, err
}

// member is one server of the cluster at its private address; its node carries the server's name.
type member struct {
	name, location, address string
	id                      int64
}

// members are the run's own servers of role, in the kit's order of locations.
func (z *zoneOutage) members(ctx context.Context, role controlplane.Role) ([]member, error) {
	servers, err := z.hc.Server.AllWithOpts(ctx, hcloud.ServerListOpts{ListOpts: hcloud.ListOpts{
		LabelSelector: clusterSelector(z.in) + "," + controlplane.KeyRole + "=" + string(role)}})
	if err != nil {
		return nil, fmt.Errorf("reading the cluster's servers of the role %s: %w", role, err)
	}
	var found []member
	for _, s := range servers {
		if z.in.label.ownsHetznerResource(s.Labels) && s.Location != nil && len(s.PrivateNet) > 0 {
			found = append(found, member{name: s.Name, location: s.Location.Name, address: s.PrivateNet[0].IP.String(), id: s.ID})
		}
	}
	slices.SortFunc(found, func(a, b member) int {
		return slices.Index(controlplane.Locations, a.location) - slices.Index(controlplane.Locations, b.location)
	})
	return found, nil
}

// loss is what one step of the check switches off: a whole location, or one part of the cluster alone.
type loss struct {
	name string
	// location and node are set for a whole location and for one node alone.
	location, node string
	off            switchedOff
	servers        []*hcloud.Server
	least          time.Duration
}

func (l loss) alone() bool { return l.location == "" }

func (l loss) keeps(node, zone string) bool {
	return node != l.node && (l.alone() || zone != l.location)
}

func (z *zoneOutage) losses(ctx context.Context) ([]loss, error) {
	api, _, err := z.apiPlace(ctx)
	if err != nil {
		return nil, err
	}
	nodes, err := z.members(ctx, controlplane.RoleNode)
	if err != nil {
		return nil, err
	}
	var steps []loss
	if api == nil {
		z.results.notTaken("the outage of "+apiBalancer, "the cluster has none on its network")
	} else {
		steps = append(steps, loss{name: apiBalancer, off: switchedOff{API: api}, least: z.times.apiOff})
	}
	if len(nodes) == 0 {
		z.results.notTaken("the outage of each control-plane node", "the run has none")
	}
	for _, node := range nodes {
		steps = append(steps, loss{name: "the control-plane node " + node.name, node: node.name,
			off: switchedOff{Location: node.location, Servers: []int64{node.id}}, least: z.times.outageAtLeast})
	}
	route, err := z.routeGateway(ctx)
	if err != nil {
		return nil, err
	}
	// The outage of the location whose gateway holds the outbound route lasts longest and moves the route, so it comes last.
	var holdsRoute []loss
	for _, location := range controlplane.Locations {
		off, servers, err := z.partsIn(ctx, location)
		if err != nil {
			return nil, err
		}
		step := loss{name: location, location: location, off: off, servers: servers, least: z.times.outageAtLeast}
		if gatewayAmong(servers, route) {
			holdsRoute = append(holdsRoute, step)
		} else {
			steps = append(steps, step)
		}
	}
	if len(holdsRoute) == 0 {
		z.results.notTaken("how the outbound route moves off a lost gateway", "the route leads through none of the run's gateways")
	}
	return append(steps, holdsRoute...), nil
}

// goAround leads the check's own reads of the API to a control-plane node l leaves on, and returns what leads them back.
// The node answers under its own certificate, which the same authority signed for its address.
func (z *zoneOutage) goAround(ctx context.Context, l loss, w *watch) (func(), error) {
	nodes, err := z.members(ctx, controlplane.RoleNode)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(nodes, func(n member) bool { return l.keeps(n.name, n.location) })
	if i < 0 {
		return nil, errors.New("no control-plane node stays on")
	}
	node, err := z.openNode(ctx, nodes[i].address)
	if err != nil {
		return nil, fmt.Errorf("reading the API at the control-plane node %s: %w", nodes[i].name, err)
	}
	balanced := z.a
	z.a = z.fresh(node)
	w.api.Store(z.a)
	z.results.reading("the check reads the API at the control-plane node %s while %s is off", nodes[i].name, apiBalancer)
	return func() {
		z.a = balanced
		w.api.Store(balanced)
		node.close()
	}, nil
}

// readNodes judges the nodes that stayed on. One that lost its Ready state and has it again fails the run only when a
// part alone was off, since a location takes more with it.
func (o *outage) readNodes(ctx context.Context) {
	nodes, err := o.z.list(ctx, "/api/v1/nodes")
	if err != nil {
		o.z.results.notTaken("whether the nodes stayed Ready while "+o.location+" was off", err.Error())
		return
	}
	now := map[string]time.Time{}
	for _, n := range nodes {
		now[n.Metadata.Name] = n.readySince()
	}
	var kept []string
	for _, before := range o.before.nodes {
		name := before.Metadata.Name
		since := now[name]
		switch {
		case !o.loss.keeps(name, o.before.zones[name]):
		case since.IsZero():
			o.z.results.failed("%s was not Ready at the end of the outage of %s", name, o.location)
		case since.Equal(before.readySince()):
			kept = append(kept, name)
		case o.loss.alone():
			o.z.results.failed("%s lost its Ready state while %s was off, and has it again since %s", name, o.location, utc(since))
		default:
			o.z.results.reading("%s lost its Ready state while %s was off, and has it again since %s", name, o.location, utc(since))
		}
	}
	if len(kept) > 0 {
		slices.Sort(kept)
		o.z.results.reading("every node that stayed on was Ready throughout the outage of %s: %s", o.location, strings.Join(kept, ", "))
	}
}

// longestSilence is the longest time between two of beats, or from the last one to ended.
func longestSilence(beats []time.Time, ended time.Time) time.Duration {
	beats = append(slices.SortedFunc(slices.Values(beats), time.Time.Compare), ended)
	longest := time.Duration(0)
	for i := 1; i < len(beats); i++ {
		longest = max(longest, beats[i].Sub(beats[i-1]))
	}
	return longest
}

// readHeartbeats prints until ctx ends how long each node that stayed on went without renewing its Lease, which it does
// over its own way to the API.
func (o *outage) readHeartbeats(ctx context.Context) {
	beats := map[string][]time.Time{}
	err := o.z.follow(ctx, "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases", func(l kubeObject) bool {
		if at, err := time.Parse(time.RFC3339, l.Spec.RenewTime); err == nil {
			beats[l.Metadata.Name] = append(beats[l.Metadata.Name], at)
		}
		return false
	})
	ended := time.Now()
	if len(beats) == 0 {
		o.z.results.notTaken("the nodes' heartbeats while "+o.location+" was off", err.Error())
		return
	}
	for _, name := range slices.Sorted(maps.Keys(beats)) {
		if zone, known := o.before.zones[name]; known && o.loss.keeps(name, zone) {
			o.z.results.reading("the longest time without a heartbeat of %s while %s was off: %s; a healthy node sends one every 10 seconds",
				name, o.location, seconds(longestSilence(beats[name], ended)))
		}
	}
}

// gatewayPortScript asks each gateway for Hetzner's API at the port it passes on, and, to tell a closed port from a pod
// that reaches no gateway, for anything at its own web port. It sends no token, so an answer is a refusal by Hetzner. It
// goes on asking the first for a while, since a new pod may run some seconds before its network does.
func (z *zoneOutage) gatewayPortScript(gateways []string) string {
	script := z.askFunction()
	for _, address := range gateways {
		script += fmt.Sprintf("ask passes:%[1]s --retry 100 --retry-delay 1 --retry-all-errors --retry-max-time %[4]d "+
			"--connect-to %[2]s:443:%[1]s:%[3]d https://%[2]s/\nask reached:%[1]s https://%[1]s/\n",
			address, passedHost, passedPort, int(networkWait.Seconds()))
	}
	return script
}

// gatewaySaid is what a read of a gateway's port met: its last error, after how many tries.
func gatewaySaid(r timedRead) string {
	_, said, _ := strings.Cut(r.problem, " ")
	tries := strings.Split(strings.TrimPrefix(said, "curl: "), " curl: ")
	last := tries[len(tries)-1]
	if len(tries) > 1 {
		last = fmt.Sprintf("after %d tries, the last: %s", len(tries), last)
	}
	return "within " + seconds(r.took) + ": " + last
}

// readGatewayPorts asks each gateway outside the location that is off, from a pod in zone, to pass a call on to Hetzner's
// API.
func (z *zoneOutage) readGatewayPorts(ctx context.Context, name, zone, off, when string) {
	what := func(gateway string) string {
		return "whether " + gateway + " passes a pod's call on to Hetzner's API " + when
	}
	found, err := z.members(ctx, controlplane.RoleGateway)
	if err != nil {
		z.results.notTaken(what("each gateway"), err.Error())
		return
	}
	var gateways []string
	for _, g := range found {
		if g.location != off {
			gateways = append(gateways, g.address)
		}
	}
	if len(gateways) == 0 {
		z.results.notTaken(what("each gateway"), "no gateway is on")
		return
	}
	pod := outagePod(z.in.toolsImage, []string{"bash", "-c", z.gatewayPortScript(gateways)}, nil)
	pod["restartPolicy"], pod["nodeSelector"] = "Never", inZone(zone)
	var log string
	err = z.put(ctx, z.inOutage("v1", "Pod", "pods", name, map[string]any{"spec": pod}))
	if err == nil {
		err = z.follow(ctx, "/api/v1/namespaces/"+outageNamespace+"/pods"+named(name), kubeObject.ended)
	}
	if err == nil {
		err = z.until(ctx, func(ctx context.Context) error {
			return z.a.get(ctx, "/api/v1/namespaces/"+outageNamespace+"/pods/"+name+"/log", &log)
		})
	}
	if err != nil {
		z.results.notTaken(what("each gateway"), err.Error())
		return
	}
	reads := readerReads(log)
	for _, address := range gateways {
		passes, reached := reads["passes:"+address], reads["reached:"+address]
		switch {
		case len(passes) == 0 || len(reached) == 0:
			z.results.notTaken(what("the gateway "+address), "the pod logged no answer")
		case passes[0].problem == "":
			z.results.reading("the gateway %s passed a pod's call on to Hetzner's API %s, in %s", address, when, seconds(passes[0].took))
		case reached[0].problem == "" || strings.HasPrefix(reached[0].problem, unverified+" "):
			web := gatewaySaid(reached[0])
			if reached[0].problem == "" {
				web = "within " + seconds(reached[0].took)
			}
			z.results.failed("the gateway %s did not pass a pod's call on to Hetzner's API %s %s; its own web port answered %s",
				address, when, gatewaySaid(passes[0]), web)
		default:
			z.results.notTaken(what("the gateway "+address), "the pod reached neither port, the one it passes on "+gatewaySaid(passes[0])+
				", nor its own web port "+gatewaySaid(reached[0]))
		}
	}
}

// newWriter is the first writer a Sentinel's log names, from its line "+switch-master <name> <old address> <old port> <new
// address> <new port>", with when it did; the time is zero when it names none.
func newWriter(log string) (time.Time, string) {
	for _, line := range strings.Split(log, "\n") {
		stamp, said, _ := strings.Cut(line, " ")
		_, moved, found := strings.Cut(said, "+switch-master ")
		at, err := time.Parse(time.RFC3339Nano, stamp)
		if fields := strings.Fields(moved); found && err == nil && len(fields) >= 5 {
			return at, fields[3]
		}
	}
	return time.Time{}, ""
}

func (o *outage) readRedis(ctx context.Context) {
	sentinels := map[string][]kubeObject{}
	for _, pod := range o.before.pods {
		if owner := pod.controller(); owner != "" && pod.runs(sentinelContainer) {
			sentinels[owner] = append(sentinels[owner], pod)
		}
	}
	if len(sentinels) == 0 {
		o.z.results.reading("the cluster runs no Redis with Sentinel, so a Redis is timed with the other parts of one instance")
		return
	}
	for _, owner := range slices.Sorted(maps.Keys(sentinels)) {
		var first time.Time
		var writer string
		read, unread := 0, errors.New("none runs elsewhere")
		for _, pod := range sentinels[owner] {
			if !o.loss.keeps(pod.Spec.NodeName, o.before.zones[pod.Spec.NodeName]) {
				continue
			}
			var log string
			if err := o.z.a.get(ctx, "/api/v1/namespaces/"+pod.Metadata.Namespace+"/pods/"+pod.Metadata.Name+"/log?container="+sentinelContainer+
				"&timestamps=true&sinceTime="+url.QueryEscape(o.began.UTC().Format(time.RFC3339)), &log); err != nil {
				unread = err
				continue
			}
			read++
			if at, named := newWriter(log); !at.IsZero() && (first.IsZero() || at.Before(first)) {
				first, writer = at, named
			}
		}
		switch {
		case read == 0:
			o.z.results.notTaken("the writer of "+owner+" while "+o.location+" was off", fmt.Sprintf("no Sentinel's log was read: %v", unread))
		case first.IsZero():
			o.z.results.reading("no Sentinel of %s named a new writer while %s was off, so the writer ran elsewhere or did not move", owner, o.location)
		default:
			o.z.results.reading("a Sentinel of %s named %s the writer %s after %s was switched off", owner, writer, o.since(first), o.location)
		}
	}
}

// readOutboundGone prints how long the outside was gone for a pod in each location that stayed on, up to now that the
// lost gateway is back.
func (o *outage) readOutboundGone(ctx context.Context) {
	for _, zone := range o.remaining {
		said := "the outside from a pod in " + zone
		reads, err := o.podReads(ctx, zone, o.began.Add(-readerLead))
		if err == nil {
			reads[fromPodOutbound], err = o.sinceItBegan(reads[fromPodOutbound])
		}
		if err != nil {
			o.z.results.notTaken(said+" until "+o.location+" was back", err.Error())
			continue
		}
		lines, _ := describeReads(said, reads[fromPodOutbound], o.z.times.slow)
		for _, line := range lines {
			o.z.results.reading("from the start of the outage of %s until it was over, %s", o.location, line)
		}
	}
}
