package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// Problems names every way the plane falls short of what it builds, judged from what Hetzner holds.
func (p Plane) Problems(ctx context.Context, st State) []string {
	return p.problems(ctx, st, p.nodeReplacementProblems)
}

// RolloutBlockers are the problems that keep the rollout of the release's machine configuration from starting: each
// one Problems names, but no node replacement's while the first one's successor serves and waits on that rollout alone.
func (p Plane) RolloutBlockers(ctx context.Context, st State) []string {
	return p.problems(ctx, st, func(ctx context.Context, st State, network Network) []string {
		if p.awaitsRollout(ctx, st, network) {
			return nil
		}
		return p.nodeReplacementProblems(ctx, st, network)
	})
}

func (p Plane) problems(ctx context.Context, st State, replacements func(context.Context, State, Network) []string) []string {
	missing := st.Duplicates()
	if len(missing) > 0 {
		return missing
	}
	network, networkOK := st.Network()
	firewall, firewallOK := st.Firewall()
	if !networkOK {
		missing = append(missing, "no network carries this subscription's labels")
	}
	if !firewallOK {
		missing = append(missing, "no firewall carries this subscription's labels")
	}
	if builder, ok := st.Server(RoleBuilder); ok {
		missing = append(missing, p.buildDetail(ctx, builder, clusterImage))
	}
	if snap, ok := st.Snapshot(); !ok {
		missing = append(missing, "no snapshot of the cluster's image carries this subscription's labels")
	} else if snap.Status != SnapshotAvailable {
		missing = append(missing, fmt.Sprintf("snapshot %d of the cluster's image is %s", snap.ID, snap.Status))
	}
	if serving, ok := st.Server(RoleServing); ok && serving.Status == ServerRunning {
		missing = append(missing, fmt.Sprintf("serving server %d still holds the manifests the builder fetches", serving.ID))
	} else if ok {
		missing = append(missing, fmt.Sprintf("serving server %d is %s", serving.ID, p.stateOf(ctx, serving)))
	}
	if builder, ok := st.Server(RoleWorkerBuilder); ok {
		missing = append(missing, p.buildDetail(ctx, builder, workerImage))
	}
	if snap, ok := st.WorkerSnapshot(); ok && snap.Status != SnapshotAvailable {
		missing = append(missing, fmt.Sprintf("snapshot %d of the worker image is %s", snap.ID, snap.Status))
	}
	if firewallOK && firewall.RuleCount > 0 {
		missing = append(missing, fmt.Sprintf("firewall %d holds %d rules, and the cluster's firewall holds none", firewall.ID, firewall.RuleCount))
	}
	if !networkOK || !firewallOK {
		return missing
	}
	gateways, err := p.gatewayProblems(ctx, st, network, firewall)
	if err != nil {
		return append(missing, "the gateways cannot be judged: "+err.Error())
	}
	missing = append(missing, gateways...)
	missing = append(missing, p.nodeProblems(ctx, st, network, firewall)...)
	missing = append(missing, replacements(ctx, st, network)...)
	missing = append(missing, p.loadBalancerProblems(ctx, st, network)...)
	return missing
}

// buildDetail says where a builder stands, judged against BuildDeadline as builderStep judges it.
func (p Plane) buildDetail(ctx context.Context, b Server, img imageBuild) string {
	created := b.Created.UTC().Format(time.RFC3339)
	if b.Status != ServerRunning {
		return fmt.Sprintf("%s %d, created at %s, is %s", img.builder, b.ID, created, p.stateOf(ctx, b))
	}
	state := "is building " + img.what + " or waiting for the gateway's mirror to complete"
	if p.overdue(b) {
		state = fmt.Sprintf("did not power itself off within %s", BuildDeadline)
	}
	return fmt.Sprintf("%s %d, created at %s, %s; %s", img.builder, b.ID, created, state, p.readBuilderMetrics(ctx, b).summary())
}

// gatewayProblems names each location without a gateway as the plane builds it, a default route through none that
// serves, and an upgrade's replacement still to run or waiting on a gateway. A gateway down after its power-back is no
// problem here, since the cluster serves through the others while it is replaced or left, and Unhealthy names it.
func (p Plane) gatewayProblems(ctx context.Context, st State, network Network, firewall Firewall) ([]string, error) {
	locations := p.NodeLocations()
	if st.SingleGateway() {
		locations = []string{GatewayLocation}
	}
	var missing []string
	for _, loc := range locations {
		gw, ok := st.GatewayIn(loc)
		if !ok {
			missing = append(missing, "no gateway in "+loc+" carries this subscription's labels")
			if _, wait, err := p.rebuildWait(ctx, network, loc); err != nil {
				return nil, err
			} else if wait != "" {
				missing = append(missing, wait)
			}
			continue
		}
		on, err := p.lastPowerOn(ctx, gw)
		if err != nil {
			return nil, err
		}
		down, err := p.offAfterPowerOn(ctx, gw, on)
		if err != nil {
			return nil, err
		}
		if gw.Status != ServerRunning && !down {
			missing = append(missing, fmt.Sprintf("gateway %d in %s is %s", gw.ID, loc, p.stateOf(ctx, gw)))
		}
		if problem := st.successionProblem(loc, network); problem != "" {
			missing = append(missing, problem)
		}
		if !gw.Holds(network.ID, GatewayAddresses[loc]) {
			missing = append(missing, fmt.Sprintf("gateway %d is not on network %d at %s", gw.ID, network.ID, GatewayAddresses[loc]))
		}
		if gw.PublicIPv4 == "" {
			missing = append(missing, fmt.Sprintf("gateway %d has no public address", gw.ID))
		}
		if !slices.Contains(gw.FirewallIDs, firewall.ID) {
			missing = append(missing, fmt.Sprintf("firewall %d is not applied to gateway %d", firewall.ID, gw.ID))
		}
		if problem := expiryLabelProblem(gw); problem != "" {
			missing = append(missing, problem)
		}
	}
	if st.HasServers() && network.Labels[KeyIssuerBucket] == "" {
		missing = append(missing, fmt.Sprintf("network %d has no %s label, so the block cannot read the issuer its nodes sign for", network.ID, KeyIssuerBucket))
	}
	if st.HasServers() && network.Labels[KeyEnrolmentSHA256] == "" {
		missing = append(missing, fmt.Sprintf("network %d has no %s label, so the cluster carries no enrolment outputs", network.ID, KeyEnrolmentSHA256))
	}
	route, err := p.routeProblem(ctx, st, network)
	if err != nil || route != "" {
		return append(missing, route), err
	}
	replacing, err := p.replacementProblem(ctx, st, network)
	if replacing != "" {
		missing = append(missing, replacing)
	}
	return missing, err
}

func (p Plane) routeProblem(ctx context.Context, st State, network Network) (string, error) {
	route, ok := DefaultRouteOf(network)
	if !ok {
		return fmt.Sprintf("network %d has no default route", network.ID), nil
	}
	gw, ok := st.gatewayAt(route.Gateway)
	if !ok {
		return fmt.Sprintf("network %d's default route goes to %s, where no gateway of this subscription is", network.ID, route.Gateway), nil
	}
	if failing, err := p.readFailing(ctx, gw, network); err != nil || !failing {
		return "", err
	}
	return fmt.Sprintf("network %d's default route goes to gateway %d in %s, which does not serve", network.ID, gw.ID, gw.Location), nil
}

// replacementProblem names the gateway an upgrade replaces next, or the gateway built from this release's list that no
// report has read serving yet, naming the newest report's receivedAt.
func (p Plane) replacementProblem(ctx context.Context, st State, network Network) (string, error) {
	if st.SingleGateway() {
		return "", nil
	}
	r, err := p.replacement(st, network)
	if err != nil || !r.active {
		return "", err
	}
	waiting, reading, ok, err := p.waitingOn(ctx, r, network)
	switch {
	case err != nil:
		return "", err
	case ok:
		return fmt.Sprintf("gateway %d in %s, built from this release's list, has not been read serving since its creation at %s, so the upgrade waits on it: %s",
			waiting.ID, waiting.Location, waiting.Created.UTC().Format(time.RFC3339), reading.Detail), nil
	case len(r.stale) > 0:
		next, err := p.nextToReplace(ctx, r, network)
		return fmt.Sprintf("gateway %d in %s was built from an earlier list, and the upgrade replaces it next", next.ID, next.Location), err
	}
	return fmt.Sprintf("every gateway serves from this release's list, and network %d still carries the upgrade's mark", network.ID), nil
}

func (p Plane) nodeProblems(ctx context.Context, st State, network Network, firewall Firewall) []string {
	var missing []string
	for _, loc := range p.NodeLocations() {
		node, ok := st.NodeIn(loc)
		if !ok {
			missing = append(missing, "no node in "+loc+" carries this subscription's labels")
			continue
		}
		if node.PrivateIPs[network.ID] == "" {
			missing = append(missing, fmt.Sprintf("node %d has no address on network %d", node.ID, network.ID))
		}
		if problem := p.firstStartProblem(ctx, node); problem != "" {
			missing = append(missing, problem)
		}
		if node.PublicIPv4 != "" {
			missing = append(missing, fmt.Sprintf("node %d holds the public address %s, and only the gateway may", node.ID, node.PublicIPv4))
		}
		if !slices.Contains(node.FirewallIDs, firewall.ID) {
			missing = append(missing, fmt.Sprintf("firewall %d is not applied to node %d", firewall.ID, node.ID))
		}
	}
	return missing
}

// firstStartProblem names a node Hetzner has never started, which the plane has yet to power on.
func (p Plane) firstStartProblem(ctx context.Context, node Server) string {
	if node.Status != ServerOff {
		return ""
	}
	started, err := p.API.ServerStarted(ctx, node.ID)
	switch {
	case err != nil:
		return fmt.Sprintf("node %d in %s is off, and whether Hetzner ever started it cannot be read: %v", node.ID, node.Location, err)
	case started:
		return ""
	}
	return fmt.Sprintf("node %d in %s has yet to start for the first time and is %s", node.ID, node.Location, p.stateOf(ctx, node))
}

func (p Plane) loadBalancerProblems(ctx context.Context, st State, network Network) []string {
	var missing []string
	if p.AppsOnWorkers && len(p.WorkerAddresses) == 0 && !p.IngressTargetsCloudPool {
		missing = append(missing, "apps run on workers, but the plane names no worker address for the ingress load balancer to target")
	}
	// The autoscaler orders the pool's workers, so an empty pool is its wait, which the block's status counts.
	if p.IngressTargetsCloudPool && p.Autoscaler == nil && len(p.WorkerAddresses) == 0 && len(st.Servers[RoleCloudWorker]) == 0 {
		missing = append(missing, "the ingress load balancer targets the Cloud pool's workers, but the pool has no worker")
	}
	if p.IngressTargetsCloudPool && !p.AppsOnWorkers {
		missing = append(missing, "the ingress load balancer targets the Cloud pool's workers, but apps also run on the control-plane nodes")
	}
	ingress, unread, err := p.ingressLoadBalancers(ctx, st, network)
	if err = errors.Join(err, unread); err != nil {
		missing = append(missing, "the ingress load balancers cannot be judged: "+err.Error())
	}
	for _, want := range append([]LoadBalancerSpec{p.apiLoadBalancer(network.ID)}, ingress...) {
		role := want.Labels[KeyRole]
		found, ok := st.LoadBalancerIn(Role(role), want.Location)
		if !ok {
			missing = append(missing, "no "+role+" load balancer in "+want.Location+" carries this subscription's labels")
			continue
		}
		missing = append(missing, reachProblems(found, want, network)...)
	}
	return missing
}

// reachProblems names what keeps lb from serving as want. A public interface a person switched off is no problem here,
// since the plane never switches it on and an upgrade would wait for ever, and Unhealthy names it. One with no address
// is, on or off, since no visitor or gateway can be told where it is.
func reachProblems(lb LoadBalancer, want LoadBalancerSpec, network Network) []string {
	var missing []string
	if lb.PrivateIPs[network.ID] == "" {
		missing = append(missing, fmt.Sprintf("load balancer %d is not on network %d", lb.ID, network.ID))
	}
	if want.PublicInterface && lb.AssignedPublicIPv4 == "" {
		missing = append(missing, fmt.Sprintf("load balancer %d in %s has no public address", lb.ID, want.Location))
	}
	if lb.PublicInterface && !want.PublicInterface {
		missing = append(missing, fmt.Sprintf("load balancer %d's public interface is on, want off", lb.ID))
	}
	for _, s := range want.Services {
		if !lb.serves(s.ListenPort) {
			missing = append(missing, fmt.Sprintf("load balancer %d serves no port %d", lb.ID, s.ListenPort))
		}
	}
	if want.TargetSelector != "" && !slices.Contains(lb.TargetSelectors, want.TargetSelector) {
		missing = append(missing, fmt.Sprintf("load balancer %d does not target the subscription's nodes by label", lb.ID))
	}
	for _, ip := range want.TargetIPs {
		if !slices.Contains(lb.TargetIPs, ip) {
			missing = append(missing, fmt.Sprintf("load balancer %d does not target the worker at %s", lb.ID, ip))
		}
	}
	for _, sel := range lb.TargetSelectors {
		if sel != want.TargetSelector {
			missing = append(missing, fmt.Sprintf("load balancer %d still targets the servers %s selects", lb.ID, sel))
		}
	}
	return missing
}

// EnrolmentDigest is the digest a node's enrolment is judged against, which the network carries as a label from the
// install on, or a reason it cannot be read; both are empty before the install.
func (st State) EnrolmentDigest() (digest, gap string) {
	network, ok := st.Network()
	switch {
	case !ok || !st.HasServers():
		return "", ""
	case network.Labels[KeyEnrolmentSHA256] == "":
		return "", fmt.Sprintf("network %d has no %s label, so the cluster carries no enrolment outputs", network.ID, KeyEnrolmentSHA256)
	}
	return st.identity(network)[KeyEnrolmentSHA256], ""
}

// EgressGuardOutput names the output under which a cluster that runs the hosting set gives where its copies open their
// tunnels.
const EgressGuardOutput = "egressGuardAddress"

// Outputs are what a present plane gives its block's provided type, with the detail that says what stands.
func (p Plane) Outputs(st State) (map[string]string, string) {
	network, _ := st.Network()
	endpoint, _ := st.LoadBalancerIn(RoleAPI, GatewayLocation)
	var nodes []string
	for _, loc := range p.NodeLocations() {
		node, _ := st.NodeIn(loc)
		nodes = append(nodes, fmt.Sprintf("%d in %s at %s", node.ID, loc, node.PrivateIPs[network.ID]))
	}
	byLocation, _ := json.Marshal(st.IngressAddresses())
	identity := st.identity(network)
	outputs := map[string]string{
		"enrolmentTokenSha256": identity[KeyEnrolmentSHA256],
		"privateEndpoint":      "https://" + endpoint.PrivateIPs[network.ID] + ":" + strconv.Itoa(APIServerPort),
		"publicIpByLocation":   string(byLocation),
		"subscriptionId":       p.Subscription,
		"issuerBucket":         identity[KeyIssuerBucket],
		"issuerUrl":            issuerURL(identity[KeyIssuerBucket], p.Subscription).String(),
	}
	if !p.Telemetry.IsZero() {
		outputs["otlpEndpoint"] = components.TelemetryOTLPEndpoint
	}
	if p.Hosting != nil {
		outputs[EgressGuardOutput] = components.EgressGuardAddress
	}
	var gateways []string
	for _, g := range st.Servers[RoleGateway] {
		gateways = append(gateways, fmt.Sprintf("%d in %s", g.ID, g.Location))
	}
	route, _ := DefaultRouteOf(network)
	detail := fmt.Sprintf("%snodes %s are on network %d behind gateways %s, its default route via %s, and %s",
		p.routeCover(st), strings.Join(nodes, ", "), network.ID, strings.Join(gateways, ", "), route.Gateway, p.ingressReach(st))
	return outputs, detail
}

// routeCover opens the detail, which the platform cuts short, with what moves the default route off a lost gateway.
func (p Plane) routeCover(st State) string {
	if p.oneLocation() || st.SingleGateway() {
		return ""
	}
	// A gateway built from an earlier list may lack the port the keeper calls through.
	if awaits, err := p.GatewaysAwaitRelease(st); p.keepsRoute() && err == nil && !awaits {
		return "its release carries a route keeper, "
	}
	return "health checks guard its way out, "
}

// Delete deletes servers and load balancers before the firewall and network they use, and the snapshot that holds
// every key of the cluster with them.
func (p Plane) Delete(ctx context.Context) error {
	return p.DeleteIf(ctx, func(context.Context) error { return nil })
}

// DeleteIf is Delete that asks may last before its first delete, and deletes nothing when may fails.
func (p Plane) DeleteIf(ctx context.Context, may func(context.Context) error) error {
	// Even without p.Autoscaler, the cluster may still run the autoscaler of its last release.
	if err := p.stopAutoscaler(ctx); err != nil {
		return err
	}
	st, err := p.Read(ctx)
	if err != nil {
		return err
	}
	if err := may(ctx); err != nil {
		return err
	}
	for _, servers := range st.Servers {
		for _, s := range servers {
			if err := p.API.DeleteServer(ctx, s.ID); err != nil {
				return fmt.Errorf("deleting the cluster server %d: %w", s.ID, err)
			}
		}
	}
	for _, lbs := range st.LoadBalancers {
		for _, lb := range lbs {
			if err := p.API.DeleteLoadBalancer(ctx, lb.ID); err != nil {
				return fmt.Errorf("deleting the cluster load balancer %d: %w", lb.ID, err)
			}
		}
	}
	for _, snap := range append(st.Snapshots, st.WorkerSnapshots...) {
		if err := p.API.DeleteSnapshot(ctx, snap.ID); err != nil {
			return fmt.Errorf("deleting the cluster snapshot %d: %w", snap.ID, err)
		}
	}
	for _, fw := range slices.Concat(st.Firewalls, st.WorkerFirewalls) {
		if err := p.API.DeleteFirewall(ctx, fw.ID); err != nil {
			return fmt.Errorf("deleting the cluster firewall %d: %w", fw.ID, err)
		}
	}
	for _, n := range st.Networks {
		if err := p.API.DeleteNetwork(ctx, n.ID); err != nil {
			return fmt.Errorf("deleting the cluster network %d: %w", n.ID, err)
		}
	}
	return nil
}
