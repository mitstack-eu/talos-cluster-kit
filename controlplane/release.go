package controlplane

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/talossecrets"
)

// ErrNoIngressAddress is why a release cannot be rendered yet: Traefik publishes the first ingress load balancer's public
// address, and the state holds none a block could commit.
var ErrNoIngressAddress = errors.New("the release's Traefik has no ingress address to publish")

// Release is every manifest the build applies but those only an install's keys render and the cluster's own
// Application, through which the carriage runs, with the credentials rendered without the enrolment token, Traefik
// publishing the address st holds for the first ingress load balancer and the labeller naming each Cloud pool worker st
// holds, plus what the build cannot apply: the telemetry Collector of a plane that names a backend, Talos's CoreDNS
// on a control-plane node of each location and on a steady worker of each location that has one, the controllers spread
// over the zones their pods may run in, Argo CD and istiod kept off the control plane of a plane with workers of its own,
// every reader of each namespace's Secrets on the control plane of a plane that isolates jobs, istiod's copies over the
// nodes it may run on, the Talos secrets CronJobs of a plane that hosts the platform, the snapshot Jobs of a plane that
// names a backup bucket, the Job keeping a hosting plane's OpenBao at its declared policies and roles with the service
// probe its node report reads, and the push listener, which a builder's user data has no room for.
func (p Plane) Release(st State) (rollout.Release, error) {
	address, _ := p.repositoryAccess()
	if address == "" {
		return rollout.Release{}, errors.New("the cluster's credentials name the cluster repository, and the plane names none")
	}
	signatures, err := p.signaturePolicy()
	if err != nil {
		return rollout.Release{}, err
	}
	guardFlows, err := p.guardFlows()
	if err != nil {
		return rollout.Release{}, err
	}
	set, err := p.withRunners(p.servedSet())
	if err != nil {
		return rollout.Release{}, err
	}
	if set, err = p.withHarborRegistry(set); err != nil {
		return rollout.Release{}, err
	}
	if set, err = set.RunningHarborEngine(p.Harbor, toolsImage()); err != nil {
		return rollout.Release{}, err
	}
	if !p.awaitsEveryWorker() {
		if set, err = set.KeepOffControlPlane(); err != nil {
			return rollout.Release{}, err
		}
	}
	if p.isolatesJobs() {
		if set, err = set.SecretReadersOnControlPlane(); err != nil {
			return rollout.Release{}, err
		}
	}
	if set, err = publishingIngress(set, st); err != nil {
		return rollout.Release{}, err
	}
	poolWorkers := p.poolMembers(st)
	labelled := poolWorkers
	if p.Autoscaler != nil {
		poolWorkers, labelled = p.steadyMembers(), nil
	}
	nodes := p.podNodes(poolWorkers)
	if set, err = set.ControllersAcrossZones(nodes, p.NodeLocations()); err != nil {
		return rollout.Release{}, err
	}
	if set, err = set.IstiodAcrossNodes(p.istiodNodes(nodes)); err != nil {
		return rollout.Release{}, err
	}
	set, autoscaler, err := p.autoscaler(set, st)
	if err != nil {
		return rollout.Release{}, err
	}
	own, _, err := p.ownComponents("", labelled)
	if err != nil {
		return rollout.Release{}, err
	}
	listener, err := report.PushListenerManifests(p.reportInputs())
	if err != nil {
		return rollout.Release{}, err
	}
	watcher, err := report.StateWatcherManifests(p.reportInputs())
	if err != nil {
		return rollout.Release{}, err
	}
	own = append(own, components.Manifest{Name: report.PushListener, Path: "report/push-listener.yaml", Bytes: listener},
		components.Manifest{Name: report.StateWatcher, Path: "report/state-watcher.yaml", Bytes: watcher})
	set, beside, err := set.OneActiveAcrossZones(nodes, p.NodeLocations(), slices.Concat(own, autoscaler), toolsImage())
	if err != nil {
		return rollout.Release{}, err
	}
	own, autoscaler = beside[:len(own)], beside[len(own):]
	telemetry, err := set.TelemetryCollector(p.Telemetry, p.Subscription)
	if err != nil {
		return rollout.Release{}, err
	}
	coreDNS, err := components.CoreDNS(p.NodeLocations(), steadyWorkers(p, poolWorkers))
	if err != nil {
		return rollout.Release{}, err
	}
	var escrow []components.Manifest
	if p.Hosting != nil {
		talosSecrets, err := components.TalosSecrets(talossecrets.Inputs{ToolsImage: toolsImage(), Repository: p.Hosting.Repository,
			Subscription: p.Subscription, Resource: p.Resource})
		if err != nil {
			return rollout.Release{}, err
		}
		escrow = append(escrow, talosSecrets)
	}
	snapshots, err := set.Snapshots(p.Snapshots, p.Subscription, p.Resource, toolsImage(), p.PlatformURL)
	if err != nil {
		return rollout.Release{}, err
	}
	var openBaoSetup []components.Manifest
	if p.Hosting != nil {
		if openBaoSetup, err = set.OpenBaoSetup(p.Subscription, p.Resource, p.Hosting.Repository, toolsImage(), p.Harbor); err != nil {
			return rollout.Release{}, err
		}
	}
	serviceProbe, err := set.ServiceProbe()
	if err != nil {
		return rollout.Release{}, err
	}
	harbor, err := set.Harbor(labelledHarbor(p.Harbor, p.Resource), p.Subscription, toolsImage(), p.PlatformURL)
	if err != nil {
		return rollout.Release{}, err
	}
	if harbor, err = components.HarborAcrossZones(harbor, nodes); err != nil {
		return rollout.Release{}, err
	}
	routeKeeper, err := p.routeKeeper()
	if err != nil {
		return rollout.Release{}, err
	}
	carried, err := components.ServingWhileStopping(slices.Concat(set.Served, set.Inline, own, signatures, guardFlows, telemetry, coreDNS,
		escrow, snapshots, openBaoSetup, serviceProbe, harbor, autoscaler, routeKeeper))
	if err != nil {
		return rollout.Release{}, err
	}
	return rollout.Release{
		Components: carried,
		ToolsImage: toolsImage(),
		RepoURL:    address,
	}, nil
}

// labelledHarbor is harbor with resource as its Resource where it names none of its own.
func labelledHarbor(harbor *components.HarborInputs, resource string) *components.HarborInputs {
	if harbor == nil {
		return nil
	}
	labelled := *harbor
	labelled.Resource = cmp.Or(labelled.Resource, resource)
	return &labelled
}

func (p Plane) routeKeeper() ([]components.Manifest, error) {
	if !p.keepsRoute() {
		return nil, nil
	}
	keeper, err := components.RouteKeeper(components.RouteKeeperInputs{Selector: p.Selector(), Gateways: p.gatewayAddrs()}, toolsImage())
	if err != nil {
		return nil, err
	}
	return []components.Manifest{keeper}, nil
}

// awaitsEveryWorker is whether the plane's cluster has no node but its tainted control plane until the release brings
// the autoscaler or a worker outside Hetzner Cloud is installed, so Argo CD and istiod must stay able to run there.
func (p Plane) awaitsEveryWorker() bool {
	return p.AppsOnWorkers && (p.Autoscaler != nil && len(p.WorkerAddresses) == 0 || p.AwaitsWorker)
}

// isolatesJobs is whether the plane's runners run each job in its own user namespace.
func (p Plane) isolatesJobs() bool { return p.Runners != nil && p.Runners.IsolateJobs }

// istiodNodes holds the location of each node istiod's copies are counted over: the control-plane nodes of a plane that
// isolates jobs, where istiod runs as a reader of every namespace's Secrets, and nodes elsewhere.
func (p Plane) istiodNodes(nodes []string) []string {
	if p.isolatesJobs() {
		return p.NodeLocations()
	}
	return nodes
}

// podNodes holds the location of each node a kit pod without a toleration may run on, empty where the plane names none:
// the control-plane nodes unless AppsOnWorkers taints them, and each worker steadyWorkers holds.
func (p Plane) podNodes(poolWorkers []Server) []string {
	workers := steadyWorkers(p, poolWorkers)
	if p.AppsOnWorkers {
		return workers
	}
	return append(p.NodeLocations(), workers...)
}

// steadyWorkers holds the location of each of p's workers outside Hetzner Cloud, empty where p names none, and of each
// one of poolWorkers but a burst member, which a spread part may never use, counting one that is off so an outage
// restarts no serving instance.
func steadyWorkers(p Plane, poolWorkers []Server) []string {
	var nodes []string
	for _, address := range p.WorkerAddresses {
		nodes = append(nodes, p.WorkerLocations[address])
	}
	for _, worker := range poolWorkers {
		if worker.Labels[components.BurstLabel] != components.BurstValue {
			nodes = append(nodes, worker.Location)
		}
	}
	return nodes
}

// poolMembers holds the Cloud pool's workers and, for each one under replacement whose server is gone, the successor
// that takes its name, location and burst mark, so no call of a replacement changes a part that counts or names them.
func (p Plane) poolMembers(st State) []Server {
	members := slices.Clone(st.Servers[RoleCloudWorker])
	network, _ := st.Network()
	for _, label := range slices.Sorted(maps.Keys(network.Labels)) {
		key, replaces := strings.CutPrefix(label, KeyWorkerReplace)
		name := p.LocatedName(RoleCloudWorker, key)
		if !replaces || slices.ContainsFunc(members, func(s Server) bool { return s.Name == name }) {
			continue
		}
		successor := Server{Name: name, Location: MemberLocation(key)}
		if strings.HasSuffix(network.Labels[label], ReplacedBurst) {
			successor.Labels = map[string]string{components.BurstLabel: components.BurstValue}
		}
		members = append(members, successor)
	}
	return members
}

// MemberLocation is where the Cloud pool's member of key runs, the part of the key before its sequence number.
func MemberLocation(key string) string {
	loc, _, _ := strings.Cut(key, "-")
	return loc
}

// publishingIngress names the first load balancer's address, which every cluster has, since Traefik writes only one on
// an Ingress and the gateways' set, built from one tools image for every cluster, holds none.
func publishingIngress(set components.Set, st State) (components.Set, error) {
	if !set.RunsTraefik() {
		return set, nil
	}
	published := st.IngressAddresses()[GatewayLocation]
	address, err := netip.ParseAddr(published)
	if err != nil {
		return components.Set{}, fmt.Errorf("%w: the state holds %q as the public address of the ingress load balancer in %s", ErrNoIngressAddress, published, GatewayLocation)
	}
	return set.PublishingIngress([]netip.Addr{address})
}
