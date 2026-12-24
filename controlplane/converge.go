package controlplane

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

// Refusal refuses, before any change, a plane it cannot act on unambiguously.
func (p Plane) Refusal(st State) error {
	if err := p.SizeRefusal(st); err != nil {
		return err
	}
	if dups := st.Duplicates(); len(dups) > 0 {
		return ambiguous(dups)
	}
	if _, ok := st.Network(); !ok && st.HasServers() {
		return refuse("network-gone",
			"servers carry this subscription's labels, but no network does, so nothing was changed; a new network would not hold their addresses, so unsubscribe and subscribe again to rebuild the cluster")
	}
	return nil
}

func ambiguous(dups []string) error {
	return refuse("ambiguous-cluster",
		"the cluster is ambiguous, so nothing was changed: %s; delete the extra ones from the Hetzner project and retry", strings.Join(dups, "; "))
}

// EnsureNetwork creates the network when none carries the labels, which needs no wait, so it comes before any step.
func (p Plane) EnsureNetwork(ctx context.Context, st State) (Network, error) {
	if n, ok := st.Network(); ok {
		return n, nil
	}
	labels := p.Labels("network")
	labels[KeySize] = strconv.Itoa(p.size())
	n, err := p.API.CreateNetwork(ctx, NetworkSpec{
		Name:    p.Name("network"),
		IPRange: NetworkIPRange,
		Labels:  labels,
		Subnet:  Subnet{NetworkZone: NetworkZone, IPRange: subnetIPRange},
		Routes:  []Route{{Destination: DefaultRoute, Gateway: GatewayAddress}},
	})
	if err != nil {
		return Network{}, fmt.Errorf("creating the cluster network: %w", err)
	}
	return n, nil
}

// NextStep is the first step the plane lacks: on an upgrade's own call what the upgrade records, then the copy of a
// cluster's identity labels onto its network, then each step in the order it depends on the one before, and none while
// only Hetzner or the nodes can finish the work in flight.
func (p Plane) NextStep(ctx context.Context, st State, network Network) (Step, bool, error) {
	// A cluster built again replaces every server an upgrade would, and the upgrade refuses a cluster that never reported.
	if step, ok, err := p.reinstallStep(ctx, st, network); err != nil || ok {
		return step, ok, err
	}
	if step, ok, err := p.recordUpgradeStep(ctx, st, network); err != nil || ok {
		return step, ok, err
	}
	if step, ok := p.CopyIdentityStep(st, network); ok {
		return step, true, nil
	}
	firewall, ok := st.Firewall()
	if !ok {
		return Step{"create the firewall", func(ctx context.Context) error { return p.createFirewall(ctx) }}, true, nil
	}
	for _, lb := range []struct {
		want    LoadBalancerSpec
		address string
	}{
		{p.apiLoadBalancer(network.ID), apiAddress},
		{p.ingressLoadBalancer(network.ID), ingressAddress},
	} {
		if s, ok := p.loadBalancerStep(st, network, lb.want, lb.address); ok {
			return s, true, nil
		}
	}
	return p.nodeStep(ctx, st, site{network: network, firewall: firewall})
}

// upgradeRecord is the network's labels with what an upgrade's own call records, and what each record replaces.
type upgradeRecord struct {
	labels   map[string]string
	replaces []string
}

// recordUpgradeStep writes everything an upgrade asks for to the network in one write, ahead of any other step, since
// the calls after the upgrade's own carry on only what the network records. Each refusal comes before the write, so a
// refused upgrade records nothing.
func (p Plane) recordUpgradeStep(ctx context.Context, st State, network Network) (Step, bool, error) {
	if !p.Upgrading {
		return Step{}, false, nil
	}
	rec := upgradeRecord{labels: maps.Clone(network.Labels)}
	if rec.labels == nil {
		rec.labels = map[string]string{}
	}
	for _, record := range []func(context.Context, State, Network, *upgradeRecord) error{p.recordGatewayList, p.recordReplacements} {
		if err := record(ctx, st, network, &rec); err != nil {
			return Step{}, false, err
		}
	}
	for _, record := range p.Records {
		replaces, err := record(ctx, p, st, rec.labels)
		if err != nil {
			return Step{}, false, err
		}
		if replaces != "" {
			rec.replaces = append(rec.replaces, replaces)
		}
	}
	if len(rec.replaces) == 0 {
		return Step{}, false, nil
	}
	return Step{"record that the upgrade replaces " + strings.Join(rec.replaces, " and "), func(ctx context.Context) error {
		return p.API.SetNetworkLabels(ctx, network.ID, rec.labels)
	}}, true, nil
}

type site struct {
	network    Network
	firewall   Firewall
	apiAddress string
	// ingressAddress is the ingress load balancer's public address, which the gateway forwards port 80 to.
	ingressAddress string
}

// nodeStep builds the worker image beside the cluster's own, and deletes the worker builder of a cluster refused.
func (p Plane) nodeStep(ctx context.Context, st State, s site) (Step, bool, error) {
	if step, ok, err := p.strayRemovalStep(ctx, st, s.network); err != nil || ok {
		return step, ok, err
	}
	step, ok, err := p.controlPlaneStep(ctx, st, s)
	var refused *Refusal
	if worker, has := st.Server(RoleWorkerBuilder); has && errors.As(err, &refused) {
		return Step{"delete the worker builder, whose disk holds the worker's join keys, beside a cluster that is refused", func(ctx context.Context) error {
			if derr := p.API.DeleteServer(ctx, worker.ID); derr != nil {
				return errors.Join(err, fmt.Errorf("deleting the worker builder %d: %w", worker.ID, derr))
			}
			return err
		}}, true, nil
	}
	if err != nil || ok {
		return step, ok, err
	}
	if step, ok, err := p.workerImageStep(ctx, st, s); err != nil || ok {
		return step, ok, err
	}
	return p.replaceNodeStep(ctx, st, s)
}

// controlPlaneStep builds the image through the first location's gateway, whose mirror the builder fills from, and once
// a node exists keeps every location's gateway before it creates the next node.
func (p Plane) controlPlaneStep(ctx context.Context, st State, s site) (Step, bool, error) {
	gw, hasGateway := st.GatewayIn(GatewayLocation)
	hasNode := len(st.Servers[RoleNode]) > 0
	builder, hasBuilder := st.Server(RoleBuilder)
	serving, hasServing := st.Server(RoleServing)
	snap, hasSnapshot := st.Snapshot()
	imaged := hasSnapshot && snap.Status == SnapshotAvailable
	switch {
	case hasNode && len(st.Servers[RoleGateway]) == 0 && !p.oneLocation():
		return Step{}, false, refuse("gateway-lost",
			"the cluster's nodes are running, but no gateway in any location carries this subscription's labels, so no node can pull an image and nothing was changed; with every gateway gone no node report reaches the platform to name the images a new one keeps, so unsubscribe and subscribe again to rebuild the cluster")
	case hasNode && len(st.Servers[RoleGateway]) == 0 && !holdsIdentity(s.network):
		return Step{}, false, refuse(ClassGatewayLabelsLost,
			"the cluster's only gateway is gone, and network %d holds no %s label, so no new gateway can carry the cluster's identity and nothing was changed; unsubscribe and subscribe again to rebuild the cluster",
			s.network.ID, strings.Join(missingIdentity(s.network), " or "))
	case hasServing && (!hasBuilder || hasSnapshot || p.overdue(builder)):
		return Step{"delete the serving server, whose file may hold a hosting set's keys, once the builder is done with it", func(ctx context.Context) error {
			return p.API.DeleteServer(ctx, serving.ID)
		}}, true, nil
	case hasBuilder && (hasNode || imaged):
		return Step{"delete the builder, whose disk holds every key of the cluster, beside its snapshot", func(ctx context.Context) error {
			return p.API.DeleteServer(ctx, builder.ID)
		}}, true, nil
	case hasNode:
		if step, ok, err := p.builtGatewayStep(ctx, st, s); err != nil || ok {
			return step, ok, err
		}
		return p.missingNodeStep(ctx, st, s, snap)
	case !hasGateway:
		return p.installStep(st, s), true, nil
	}
	if step, ok, err := p.zoneStep(ctx, st, s); err != nil || ok {
		return step, ok, err
	}
	switch {
	case hasBuilder && builder.PrivateIPs[s.network.ID] == "":
		attach := Step{"attach the builder to the network at its fixed address", func(ctx context.Context) error {
			return p.API.AttachServerToNetwork(ctx, builder.ID, s.network.ID, BuilderAddress)
		}}
		return p.onceIdleWithin(ctx, build{builder, clusterImage}, builder, attach)
	case hasServing && serving.PrivateIPs[s.network.ID] == "":
		attach := Step{"attach the serving server to the network at its fixed address", func(ctx context.Context) error {
			return p.API.AttachServerToNetwork(ctx, serving.ID, s.network.ID, ServingAddress)
		}}
		return p.onceIdleWithin(ctx, build{builder, clusterImage}, serving, attach)
	case gw.Status == ServerOff && !hasSnapshot:
		return p.gatewayOffStep(ctx, gw, builder, hasBuilder)
	}
	if step, ok, err := p.neverStartedStep(ctx, st); err != nil || ok {
		return step, ok, err
	}
	switch {
	case gw.Status == ServerOff:
		return p.onceIdle(ctx, gw, p.powerOnGateway(gw))
	case imaged:
		return p.missingNodeStep(ctx, st, s, snap)
	case hasSnapshot:
		return Step{}, false, nil
	case hasServing && serving.Status == ServerOff:
		powerOn := Step{"power on the serving server before the builder fetches from it", func(ctx context.Context) error {
			return p.API.PowerOnServer(ctx, serving.ID)
		}}
		return p.onceIdleWithin(ctx, build{builder, clusterImage}, serving, powerOn)
	case hasBuilder:
		return p.builderStep(ctx, builder, clusterImage)
	default:
		return Step{}, false, refuse("cluster-secrets-lost",
			"the gateway exists but neither the builder nor the cluster's snapshot does, so the cluster's keys, which only they held, are gone; unsubscribe and subscribe again to rebuild the cluster")
	}
}

func (p Plane) powerOnGateway(gw Server) Step {
	return Step{"power on the gateway", func(ctx context.Context) error { return p.API.PowerOnServer(ctx, gw.ID) }}
}

// gatewayOffStep powers on a gateway that never ran or whose builder finished, and refuses the build of one that ran and
// is off before then, since its build powers it off only when a stage of it fails or overruns its bound, and waits while
// Hetzner still runs an action on it, until the deadline of a build still unfinished.
func (p Plane) gatewayOffStep(ctx context.Context, gw, builder Server, hasBuilder bool) (Step, bool, error) {
	busy, changed, err := p.waitOn(ctx, gw)
	if err != nil || changed != "" {
		return Step{}, false, err
	}
	if busy != "" {
		finished, err := p.builderFinished(ctx, builder, hasBuilder)
		if err != nil || !hasBuilder || finished {
			return Step{}, false, err
		}
		return p.waitStep(build{builder, clusterImage}, gw, busy)
	}
	started, err := p.API.ServerStarted(ctx, gw.ID)
	if err != nil {
		return Step{}, false, err
	}
	if !started {
		return p.powerOnGateway(gw), true, nil
	}
	finished, err := p.builderFinished(ctx, builder, hasBuilder)
	if err != nil {
		return Step{}, false, err
	}
	if finished {
		return p.powerOnGateway(gw), true, nil
	}
	refusal := refuse("gateway-mirror-failed",
		"the gateway powered itself off before the builder finished, as it does when a copy into the gateway's image mirror fails, so the cluster's image cannot be built; unsubscribe and subscribe again to rebuild the cluster")
	if !hasBuilder {
		return Step{}, false, refusal
	}
	return Step{"delete the builder, whose disk holds every key of the cluster, beside a gateway whose image mirror failed", func(ctx context.Context) error {
		if err := p.API.DeleteServer(ctx, builder.ID); err != nil {
			return fmt.Errorf("deleting the builder %d beside a gateway whose image mirror failed: %w", builder.ID, err)
		}
		return refusal
	}}, true, nil
}

// builderFinished reports a builder that ran and powered itself off, as its script does once its image is built.
func (p Plane) builderFinished(ctx context.Context, builder Server, hasBuilder bool) (bool, error) {
	if !hasBuilder || builder.Status != ServerOff {
		return false, nil
	}
	return p.API.ServerStarted(ctx, builder.ID)
}

// workerImageStep builds the worker image once the gateway the worker builder routes through runs, and deletes the
// builder, whose disk holds the worker's join keys, beside the snapshot.
func (p Plane) workerImageStep(ctx context.Context, st State, s site) (Step, bool, error) {
	builder, hasBuilder := st.Server(RoleWorkerBuilder)
	if !hasBuilder {
		return p.earlierWorkerImageStep(st)
	}
	snap, hasSnapshot := builtBy(st.WorkerSnapshots, builder)
	img := workerImage
	if earlier, ok := st.WorkerSnapshot(); ok && earlier.Status == SnapshotAvailable && earlier.ID != snap.ID {
		img = workerRebuild
	}
	gw, hasGateway := st.GatewayIn(GatewayLocation)
	switch {
	case hasSnapshot && snap.Status == SnapshotAvailable:
		return Step{"delete the worker builder beside its snapshot", func(ctx context.Context) error {
			return p.API.DeleteServer(ctx, builder.ID)
		}}, true, nil
	case hasSnapshot:
		return Step{}, false, nil
	case builder.PrivateIPs[s.network.ID] == "":
		attach := Step{"attach the worker builder to the network at its fixed address", func(ctx context.Context) error {
			return p.API.AttachServerToNetwork(ctx, builder.ID, s.network.ID, WorkerBuilderAddress)
		}}
		return p.onceIdleWithin(ctx, build{builder, img}, builder, attach)
	case !hasGateway || gw.Status != ServerRunning:
		return Step{}, false, nil
	default:
		return p.builderStep(ctx, builder, img)
	}
}

// builtBy is the newest worker image of the configuration builder builds, which its snapshot carries.
func builtBy(images []Snapshot, builder Server) (Snapshot, bool) {
	var newest Snapshot
	for _, snap := range images {
		if snap.Labels[KeyWorkerConfig] == builder.Labels[KeyWorkerConfig] && snap.ID > newest.ID {
			newest = snap
		}
	}
	return newest, newest.ID != 0
}

// earlierWorkerImageStep deletes a worker image older than the one the pool boots once no server boots it and the
// cluster applied the one the pool boots, one a call.
func (p Plane) earlierWorkerImageStep(st State) (Step, bool, error) {
	current, ok := st.WorkerSnapshot()
	if !ok || current.Status != SnapshotAvailable || !p.WorkerImageApplied {
		return Step{}, false, nil
	}
	booted := map[int64]bool{}
	for _, servers := range st.Servers {
		for _, s := range servers {
			booted[s.ImageID] = true
		}
	}
	for _, s := range st.Project {
		booted[s.ImageID] = true
	}
	for _, snap := range st.WorkerSnapshots {
		if snap.ID >= current.ID || booted[snap.ID] {
			continue
		}
		return Step{fmt.Sprintf("delete the earlier worker image %d, which no server boots", snap.ID), func(ctx context.Context) error {
			return p.API.DeleteSnapshot(ctx, snap.ID)
		}}, true, nil
	}
	return Step{}, false, nil
}

// installStep first deletes what is left of a cluster whose first gateway is gone, since the keys it holds match no
// gateway.
func (p Plane) installStep(st State, s site) Step {
	var servers []Server
	for _, r := range []Role{RoleGateway, RoleBuilder, RoleServing, RoleWorkerBuilder} {
		servers = append(servers, st.Servers[r]...)
	}
	snapshots := append(slices.Clone(st.Snapshots), st.WorkerSnapshots...)
	if len(servers) == 0 && len(snapshots) == 0 {
		api, _ := st.LoadBalancerIn(RoleAPI, GatewayLocation)
		s.apiAddress = api.PrivateIPs[s.network.ID]
		ingress, _ := st.LoadBalancerIn(RoleIngress, GatewayLocation)
		s.ingressAddress = ingress.PublicIPv4
		return Step{"create the gateway and the builders", func(ctx context.Context) error { return p.install(ctx, s) }}
	}
	return Step{"delete the builders and snapshots of a cluster with no gateway", func(ctx context.Context) error {
		for _, server := range servers {
			if err := p.API.DeleteServer(ctx, server.ID); err != nil {
				return fmt.Errorf("deleting the %s %d of a cluster with no gateway: %w", server.Labels[KeyRole], server.ID, err)
			}
		}
		for _, snap := range snapshots {
			if err := p.API.DeleteSnapshot(ctx, snap.ID); err != nil {
				return fmt.Errorf("deleting the snapshot %d of a cluster with no gateway: %w", snap.ID, err)
			}
		}
		return nil
	}}
}

// imageBuild names what a builder builds: the snapshot's role, what a message calls it, the class of its failure and
// what its failure leaves the subscriber to do.
type imageBuild struct {
	role                   Role
	builder, what, failure string
	after                  string
}

const rebuildTheCluster = "unsubscribe and subscribe again to rebuild the cluster"

var (
	clusterImage = imageBuild{RoleImage, "builder", "the cluster's image", "image-build-failed", rebuildTheCluster}
	workerImage  = imageBuild{RoleWorkerImage, "worker builder", "the worker image", "worker-image-build-failed", rebuildTheCluster}
	// workerRebuild replaces a worker image that stands, which the pool keeps booting when the rebuild fails.
	workerRebuild = imageBuild{RoleWorkerImage, "worker builder", "the new worker image", "worker-image-build-failed",
		"the pool keeps booting the earlier worker image, and the next subscribe builds the new one again"}
)

func (p Plane) overdue(builder Server) bool {
	return builder.Status == ServerRunning && p.pastBuildDeadline(builder)
}

func (p Plane) pastBuildDeadline(builder Server) bool {
	return p.now().Sub(builder.Created) >= BuildDeadline
}

// build is a builder and what it builds, whose deadline bounds each wait of the build on a server Hetzner still runs an
// action on.
type build struct {
	builder Server
	img     imageBuild
}

// onceIdleWithin takes step once Hetzner runs no action on server and holds it as listed, and while it still runs one
// waits until b's deadline.
func (p Plane) onceIdleWithin(ctx context.Context, b build, server Server, step Step) (Step, bool, error) {
	busy, changed, err := p.waitOn(ctx, server)
	switch {
	case err != nil || changed != "":
		return Step{}, false, err
	case busy != "":
		return p.waitStep(b, server, busy)
	}
	return step, true, nil
}

// waitStep waits on a server Hetzner still runs an action on until b's deadline, then deletes the builder and refuses the
// build, naming what it waited on, so a build never waits on Hetzner without end.
func (p Plane) waitStep(b build, server Server, busy string) (Step, bool, error) {
	if !p.pastBuildDeadline(b.builder) {
		return Step{}, false, nil
	}
	role := server.Labels[KeyRole]
	return Step{"delete the " + b.img.builder + " whose build waited on the " + role + " past its deadline", func(ctx context.Context) error {
		if err := p.API.DeleteServer(ctx, b.builder.ID); err != nil {
			return fmt.Errorf("deleting the %s %d whose build waited on the %s past its deadline: %w", b.img.builder, b.builder.ID, role, err)
		}
		return refuse(b.img.failure,
			"%s was not built within %s of the %s's creation, as %s %d is %s, so the %s is deleted; %s",
			b.img.what, BuildDeadline, b.img.builder, role, server.ID, busy, b.img.builder, b.img.after)
	}}, true, nil
}

// builderStep powers on a builder that has never run, snapshots one that ran and powered itself off, waits on one Hetzner
// still runs an action on, and deletes one still running past BuildDeadline, since its script leaves a failed build
// running and only the deadline tells.
func (p Plane) builderStep(ctx context.Context, builder Server, img imageBuild) (Step, bool, error) {
	switch builder.Status {
	case ServerRunning:
		if !p.overdue(builder) {
			return Step{}, false, nil
		}
		return Step{"delete the " + img.builder + " that did not finish", func(ctx context.Context) error {
			metrics := p.readBuilderMetrics(ctx, builder)
			if err := p.API.DeleteServer(ctx, builder.ID); err != nil {
				return fmt.Errorf("deleting the %s %d that did not finish: %w", img.builder, builder.ID, err)
			}
			return refuse(img.failure,
				"the %s did not power itself off within %s of its creation, so %s was not built or the gateway's mirror never completed, and the %s is deleted; %s; %s",
				img.builder, BuildDeadline, img.what, img.builder, metrics.stall(), img.after)
		}}, true, nil
	case ServerOff:
		busy, changed, err := p.waitOn(ctx, builder)
		switch {
		case err != nil || changed != "":
			return Step{}, false, err
		case busy != "":
			return p.waitStep(build{builder, img}, builder, busy)
		}
		started, err := p.API.ServerStarted(ctx, builder.ID)
		if err != nil {
			return Step{}, false, err
		}
		if !started {
			return Step{"power on the " + img.builder, func(ctx context.Context) error { return p.API.PowerOnServer(ctx, builder.ID) }}, true, nil
		}
		return Step{"start the snapshot of the " + img.builder + "'s disk", func(ctx context.Context) error {
			labels := p.Labels(img.role)
			for _, key := range []string{KeyWorkerConfig, KeyImageRelease} {
				if value := builder.Labels[key]; value != "" {
					labels[key] = value
				}
			}
			_, err := p.API.StartSnapshot(ctx, builder.ID, SnapshotSpec{Description: p.Name(img.role), Labels: labels})
			return err
		}}, true, nil
	default:
		return Step{}, false, nil
	}
}

// missingNodeStep puts each node on the network and starts it, then creates the node of the first location that has none,
// one step a call, once the snapshot is available.
func (p Plane) missingNodeStep(ctx context.Context, st State, s site, snap Snapshot) (Step, bool, error) {
	for _, loc := range p.NodeLocations() {
		node, ok := st.NodeIn(loc)
		if !ok {
			continue
		}
		if step, ok, err := p.firstBootStep(ctx, s.network, node); err != nil || ok {
			return step, ok, err
		}
	}
	if snap.Status != SnapshotAvailable {
		return Step{}, false, nil
	}
	for _, loc := range p.NodeLocations() {
		if _, ok := st.NodeIn(loc); !ok {
			return Step{"create the node in " + loc + " from the snapshot", func(ctx context.Context) error {
				return p.createNode(ctx, s, snap, loc)
			}}, true, nil
		}
	}
	return Step{}, false, nil
}

// firstBootStep attaches a node that is off the network, then powers on one Hetzner has never started.
func (p Plane) firstBootStep(ctx context.Context, network Network, node Server) (Step, bool, error) {
	if node.PrivateIPs[network.ID] == "" {
		return p.onceIdle(ctx, node, Step{"attach the node in " + node.Location + " to the network before its first boot", func(ctx context.Context) error {
			return p.attachNode(ctx, network, node)
		}})
	}
	if node.Status != ServerOff {
		return Step{}, false, nil
	}
	started, err := p.API.ServerStarted(ctx, node.ID)
	if err != nil || started {
		return Step{}, false, err
	}
	return p.onceIdle(ctx, node, Step{"power on the node in " + node.Location, func(ctx context.Context) error {
		return p.API.PowerOnServer(ctx, node.ID)
	}})
}

// attachNode joins a node at its fixed address, or at one Hetzner picks when another server or load balancer holds that,
// as one in a cluster built before the node addresses were fixed may.
func (p Plane) attachNode(ctx context.Context, network Network, node Server) error {
	address := NodeAddresses[node.Location]
	holder, err := p.addressHolder(ctx, network.ID, address)
	if err != nil {
		return fmt.Errorf("looking for what holds the address of the node in %s: %w", node.Location, err)
	}
	if holder == "" {
		return p.API.AttachServerToNetwork(ctx, node.ID, network.ID, address)
	}
	if err := p.API.AttachServerToNetwork(ctx, node.ID, network.ID, ""); err != nil {
		return err
	}
	p.notify(ctx, "the node in %s joins at an address Hetzner picks, since %s, holds %s", node.Location, holder, address)
	return nil
}

// addressHolder names the server or load balancer of the whole project that holds address on the network, and is empty
// when none does.
func (p Plane) addressHolder(ctx context.Context, networkID int64, address string) (string, error) {
	servers, err := p.API.ListServers(ctx, "")
	if err != nil {
		return "", err
	}
	for _, s := range servers {
		if s.Holds(networkID, address) {
			return fmt.Sprintf("server %d, %s", s.ID, s.Name), nil
		}
	}
	lbs, err := p.API.ListLoadBalancers(ctx, "")
	if err != nil {
		return "", err
	}
	for _, lb := range lbs {
		if lb.PrivateIPs[networkID] == address {
			return fmt.Sprintf("load balancer %d, %s", lb.ID, lb.Name), nil
		}
	}
	return "", nil
}

// createNode creates a node from the cluster's own snapshot, stopped and off the network until it joins at its address,
// with no user data and no public address, named for its location, of the first of ServerTypes Hetzner can order there
// now whose disk holds the snapshot.
func (p Plane) createNode(ctx context.Context, s site, snap Snapshot, loc string) error {
	serverType, err := (&OrderableTypes{API: p.API}).FirstHolding(ctx, nodeWhat, p.ServerTypes, loc, snap)
	if err != nil {
		return err
	}
	labels := p.Labels(RoleNode)
	if release := snap.Labels[KeyImageRelease]; release != "" {
		labels[KeyImageRelease] = release
	}
	_, err = p.API.CreateServers(ctx, ServerSpec{
		Name:        p.LocatedName(RoleNode, loc),
		ServerType:  serverType,
		Location:    loc,
		ImageID:     snap.ID,
		Labels:      labels,
		FirewallIDs: []int64{s.firewall.ID},
		Stopped:     true,
	})
	if err != nil {
		return fmt.Errorf("creating the cluster node in %s from snapshot %d: %w", loc, snap.ID, err)
	}
	if passed := p.ServerTypes[:slices.Index(p.ServerTypes, serverType)]; len(passed) > 0 {
		p.notify(ctx, "created the node in %s as %s, since Hetzner can order no %s there now whose disk holds the cluster image's %g GB",
			loc, serverType, strings.Join(passed, ", "), snap.DiskGB)
	}
	return nil
}

func (p Plane) createFirewall(ctx context.Context) error {
	if _, err := p.API.CreateFirewall(ctx, FirewallSpec{Name: p.Name("firewall"), Labels: p.Labels("firewall")}); err != nil {
		return fmt.Errorf("creating the cluster firewall: %w", err)
	}
	return nil
}

// apiLoadBalancer carries the Kubernetes API on the private network alone, with no public interface, to every node.
func (p Plane) apiLoadBalancer(networkID int64) LoadBalancerSpec {
	return LoadBalancerSpec{
		Name:           p.LocatedName(RoleAPI, GatewayLocation),
		Type:           loadBalancerType,
		Location:       GatewayLocation,
		Labels:         p.Labels(RoleAPI),
		NetworkID:      networkID,
		Services:       []Service{{ListenPort: APIServerPort, DestinationPort: APIServerPort}},
		TargetSelector: p.RoleSelector(RoleNode),
	}
}

// ingressLoadBalancer serves ports 80 and 443 on its public address to the edge NodePorts, with PROXY protocol, of
// every node, or of every worker when apps run on workers, since the edge runs only where apps do.
func (p Plane) ingressLoadBalancer(networkID int64) LoadBalancerSpec {
	spec := LoadBalancerSpec{
		Name:            p.LocatedName(RoleIngress, GatewayLocation),
		Type:            loadBalancerType,
		Location:        GatewayLocation,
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

// loadBalancerStep is the next step the load balancer lacks. It is attached before its public interface is disabled or
// its private target added, since Hetzner refuses either on a load balancer not yet attached to a network. A label
// target it should not hold goes only once it holds every address target, and on the Cloud pool once the pool has a
// worker, so it is never left with none it had.
func (p Plane) loadBalancerStep(st State, network Network, want LoadBalancerSpec, address string) (Step, bool) {
	what := want.Labels[KeyRole] + " load balancer in " + want.Location
	lb, ok := st.LoadBalancerIn(Role(want.Labels[KeyRole]), want.Location)
	switch {
	case !ok:
		return Step{"create the " + what, func(ctx context.Context) error { return p.createLoadBalancer(ctx, want) }}, true
	case lb.PrivateIPs[want.NetworkID] == "":
		return Step{"attach the " + what + " to the network", func(ctx context.Context) error {
			if err := p.API.AttachLoadBalancerToNetwork(ctx, lb.ID, want.NetworkID, address); err != nil {
				return fmt.Errorf("attaching the cluster's %s: %w", what, err)
			}
			return nil
		}}, true
	case lb.PublicInterface && !want.PublicInterface:
		return Step{"disable the " + what + "'s public interface", func(ctx context.Context) error {
			return p.API.DisableLoadBalancerPublicInterface(ctx, lb.ID)
		}}, true
	}
	for _, s := range want.Services {
		if !slices.ContainsFunc(lb.Services, func(have Service) bool { return have.ListenPort == s.ListenPort }) {
			return Step{fmt.Sprintf("add port %d to the %s", s.ListenPort, what), func(ctx context.Context) error {
				return p.API.AddLoadBalancerService(ctx, lb.ID, s)
			}}, true
		}
	}
	if want.TargetSelector != "" && !slices.Contains(lb.TargetSelectors, want.TargetSelector) {
		return Step{"target the nodes from the " + what, func(ctx context.Context) error {
			return p.API.AddLoadBalancerTarget(ctx, lb.ID, want.TargetSelector)
		}}, true
	}
	for _, ip := range want.TargetIPs {
		if !slices.Contains(lb.TargetIPs, ip) && network.InVSwitchSubnet(ip) {
			return Step{"target the worker at " + ip + " from the " + what, func(ctx context.Context) error {
				return p.API.AddLoadBalancerIPTarget(ctx, lb.ID, ip)
			}}, true
		}
	}
	if !targetsEvery(lb.TargetIPs, want.TargetIPs) || p.awaitsCloudPool(st, want) {
		return Step{}, false
	}
	for _, sel := range lb.TargetSelectors {
		if sel != want.TargetSelector {
			return Step{"stop the " + what + " targeting the servers " + sel + " selects", func(ctx context.Context) error {
				return p.API.RemoveLoadBalancerTarget(ctx, lb.ID, sel)
			}}, true
		}
	}
	return Step{}, false
}

// awaitsCloudPool reports whether want targets the Cloud pool's workers while the pool has none.
func (p Plane) awaitsCloudPool(st State, want LoadBalancerSpec) bool {
	return p.IngressTargetsCloudPool && want.TargetSelector == p.RoleSelector(RoleCloudWorker) &&
		len(st.Servers[RoleCloudWorker]) == 0
}

func targetsEvery(have, want []string) bool {
	return !slices.ContainsFunc(want, func(ip string) bool { return !slices.Contains(have, ip) })
}

// InVSwitchSubnet reports whether ip lies in a vSwitch subnet of the network, which Hetzner requires of a private
// address target and a block couples only when it installs its worker.
func (n Network) InVSwitchSubnet(ip string) bool {
	addr, err := netip.ParseAddr(ip)
	if err != nil {
		return false
	}
	for _, r := range n.VSwitchSubnets {
		if prefix, err := netip.ParsePrefix(r); err == nil && prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// createLoadBalancer creates one bare, with its public interface on, since Hetzner's create takes no address on the network.
func (p Plane) createLoadBalancer(ctx context.Context, want LoadBalancerSpec) error {
	_, err := p.API.CreateLoadBalancer(ctx, LoadBalancerSpec{
		Name: want.Name, Type: want.Type, Location: want.Location, Labels: want.Labels, PublicInterface: true,
	})
	if err != nil {
		return fmt.Errorf("creating the cluster's %s load balancer in %s: %w", want.Labels[KeyRole], want.Location, err)
	}
	return nil
}
