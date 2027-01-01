// Package controlplane builds and deletes a Talos cluster's control plane on Hetzner Cloud: one or three nodes booted
// from the cluster's own snapshot, a gateway and an ingress load balancer in each node's location, an API load balancer,
// a firewall and a network, all found by their labels.
package controlplane

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// Plane is one subscription's control plane as a block names it. It keeps no state between calls, so each call
// takes the cluster on from wherever an earlier one left it.
type Plane struct {
	API API
	// Block is the block's id, which every resource carries as its mitstack.dev/block label.
	Block        string
	Subscription string
	// Resource is the name the block's manifest declares the cluster by, which every scheduled job carries as its
	// mitstack.dev/resource label beside its subscription, save Harbor's where Harbor names its registry.
	Resource string
	AppName  string
	// Size is how many control-plane nodes the plane runs, 1 or 3, the first Size of Locations; zero runs DefaultSize.
	Size int
	// ServerTypes are the control-plane nodes' and builders' types by preference, so one sold-out type does not stop
	// a node: each server takes the first its location can order when it is created.
	ServerTypes []string
	// Boundary separates the parts of the gateway's user data.
	Boundary string
	// PlatformURL is where every node enrols and reports.
	PlatformURL string
	// ReportProofScript signs each node report, as report.Inputs.ProofScript.
	ReportProofScript string
	// RepoURL is the cluster repository Argo CD syncs.
	RepoURL string
	// Now is the clock the builder's deadline is judged against; nil reads time.Now.
	Now func() time.Time
	// MintSecrets mints the cluster's keys at its install; nil mints new ones with nodeconfig.NewSecrets.
	MintSecrets func(now time.Time) (*nodeconfig.Secrets, error)
	// Installed receives the cluster the install rendered, its keys included, and the gateway CA, in the one call they
	// exist, so the block can install its workers and keep the CA as its own secret. An error rolls the install back.
	Installed func(ctx context.Context, network Network, cluster nodeconfig.Cluster, ca gateway.CA) error
	// GatewayCA is the CA the block keeps, which signs each replacement gateway's certificate; nil when it keeps none.
	GatewayCA *gateway.CA
	// KeepsGatewayCA is set by a block that keeps the CA, so an install whose CA it does not hold was cut off.
	KeepsGatewayCA bool
	// Upgrading starts replacing each gateway built from an earlier release's pinned list, one location at a time.
	Upgrading bool
	// ReadGateway reads the gateway at address from the newest node report received after since; nil reads none.
	ReadGateway func(ctx context.Context, address string, since time.Time) (GatewayReading, error)
	// ReadReport reads the newest node report received after since, nil when none was; a nil ReadReport reads none.
	ReadReport func(ctx context.Context, since time.Time) (*report.Read, error)
	// ReadEnrolment reads whether the cluster ever spent its enrolment token with the platform; a nil one reads none.
	ReadEnrolment func(ctx context.Context) (bool, error)
	// AwaitReport requests the node report a step waits on; a nil one leaves each step to the schedule.
	AwaitReport ReportRequest
	// Guard is block-kit's redundancy guard, which judges each replacement or drain of a running cluster's gateway, node
	// or Cloud worker, never a reinstall's deletes, whose cluster sends no node report to judge by; nil removes none.
	Guard redundant.Guard
	// Notify receives each event a step records: a certificate issued, a route moved, a gateway deleted or powered on.
	Notify func(ctx context.Context, detail string)
	// AppsOnWorkers keeps every pod without a toleration off the control-plane nodes, and the ingress load balancers'
	// traffic with them, so each targets every one of WorkerAddresses and no control-plane node.
	AppsOnWorkers bool
	// WorkerAddresses are the private addresses of the workers outside Hetzner Cloud, each inside a vSwitch subnet of
	// the network.
	WorkerAddresses []string
	// WorkerLocations is the location each running worker of WorkerAddresses carries as its node's zone, by address; a
	// worker it leaves out counts toward no zone the release spreads over.
	WorkerLocations map[string]string
	// AwaitsWorker tells the plane that a worker outside Hetzner Cloud waits on its install, so the cluster seals the
	// Hetzner token its image server is ordered with, and on a plane whose apps run on workers Argo CD and istiod stay
	// able to run on the control-plane nodes.
	AwaitsWorker bool
	// IngressTargetsCloudPool makes each ingress load balancer of a plane whose apps run on workers target the Cloud
	// pool's workers by label, so the plane needs no worker outside Hetzner Cloud.
	IngressTargetsCloudPool bool
	// Hosting makes the cluster host the platform; nil builds one that hosts none.
	Hosting *Hosting
	// ReplaceNodes are the locations whose control-plane node a confirmed upgrade replaces, which the upgrade's own call
	// records on the network, so the calls after it carry the replacement on and name none.
	ReplaceNodes []string
	// Removals is the cluster repository a replaced node's or Cloud worker's removal is written to; nil refuses an
	// upgrade that names either.
	Removals *Removals
	// RollsOutMachineConfig tells a plane whose block gives each running node the release's machine configuration, so
	// a replacement ends only once a node report reads its successor, and every other node, on the release's.
	RollsOutMachineConfig bool
	Records               []Record
	Signers               []components.Signer
	Telemetry             components.TelemetryExport
	// Snapshots is the backup bucket the release's hourly etcd and OpenBao snapshots go to; the zero target saves none.
	Snapshots components.SnapshotTarget
	// Runners gives the cluster ARC's controller and the org's one runner scale set, and each node what a node running
	// CI jobs needs, which nodeconfig.Cluster's RunsCIJobs and IsolatesJobs name; nil runs no runner.
	Runners *components.RunnerInputs
	// Harbor switches on the cluster's own image registry, served at its host from its bucket; nil runs no Harbor.
	Harbor *components.HarborInputs
	// Autoscaler gives the cluster the cluster autoscaler, which orders and deletes every Cloud worker of this pool by
	// itself; nil leaves it off.
	Autoscaler *components.AutoscalerPool
	// RouteKeeper runs the keeper that moves the network's default route off a gateway that stopped answering, and seals
	// the token of the cluster's whole Hetzner project into the cluster for it. A plane with an Autoscaler runs it
	// anyway, and one in a single location never does.
	RouteKeeper bool
	// WorkerImageApplied tells the plane that the cluster's autoscaler and retirer run on the worker image the pool
	// boots, so an earlier worker image no server boots can be deleted; false keeps each earlier one, which the
	// autoscaler may still order.
	WorkerImageApplied bool
	// IngressTrust reads why Traefik is not yet proven to trust every ingress load balancer, empty once it is, so one
	// beside the first of a running hosting cluster takes visitors only then; nil keeps such a one empty.
	IngressTrust func(ctx context.Context) (gap string, err error)
	// WorkerStep is the next step of the workers the block runs beside the plane, which NextStep takes before it adds or
	// opens an ingress load balancer beside the first of a running cluster; nil has none.
	WorkerStep func(ctx context.Context) (Step, bool, error)
	// GatewayEgressPorts are the TCP ports each gateway forwards to every outside address beside 443, as
	// gateway.Inputs.EgressPorts; a change of the ports beyond 443 replaces each gateway at the next upgrade.
	GatewayEgressPorts []int
}

// Record adds to the network's labels what an upgrade asks of a part beside the plane, inside the upgrade's one write.
type Record func(ctx context.Context, p Plane, st State, labels map[string]string) (replaces string, err error)

// Refusal is a request the plane will not carry out, which no retry of the same call fixes. Class is
// machine-readable, and the block answers it as its own framework's refusal.
type Refusal struct {
	Class, Message string
}

func (r *Refusal) Error() string { return r.Message }

func refuse(class, format string, args ...any) error {
	return &Refusal{Class: class, Message: fmt.Sprintf(format, args...)}
}

// Step is one change the plane lacks, which waits on Hetzner at most once, or twice for a route move's delete and add.
type Step struct {
	What string
	Run  func(ctx context.Context) error
}

// Take logs how long the step ran, so a live run shows each call's share of the verb timeout.
func (s Step) Take(ctx context.Context, block, subID string) error {
	start := time.Now()
	err := s.Run(ctx)
	outcome := "took"
	if err != nil {
		outcome = "failed after"
	}
	log.Printf("%s: subscription %s: the step to %s %s %s", block, subID, s.What, outcome, time.Since(start).Round(time.Millisecond))
	return err
}

func (p Plane) now() time.Time {
	if p.Now == nil {
		return time.Now()
	}
	return p.Now()
}

const (
	DefaultServerType = "cx33"
	gatewayImage      = "ubuntu-24.04"
	// builderImage is Hetzner's Ubuntu image with Docker installed, so the builder runs imager without a package install.
	builderImage     = "docker-ce"
	loadBalancerType = "lb11"
	// NetworkZone is the Hetzner network zone every location of the cluster sits in, which names each node's region.
	NetworkZone    = "eu-central"
	NetworkIPRange = "10.0.0.0/16"
	subnetIPRange  = "10.0.0.0/24"
	// routerAddress is the first address of the network, which Hetzner's own router answers on.
	routerAddress = "10.0.0.1"
	// GatewayAddress is the first location's gateway, which the builder's mirror and the etcd bootstrap name.
	GatewayAddress = "10.0.0.2"
	DefaultRoute   = "0.0.0.0/0"

	APIServerPort = 6443
	httpPort      = 80
	httpsPort     = 443
	// The public load balancers forward to the NodePorts the edge listens on, which ADR 0076 fixes.
	httpNodePort  = 30080
	httpsNodePort = 30081

	// BuildDeadline bounds the builder from its creation to powering itself off once its image and the mirror are done.
	BuildDeadline = 60 * time.Minute
)

// GatewayServerTypes are the gateway's types by preference, so one sold-out type does not stop a cluster.
var GatewayServerTypes = []string{"cx23", "cpx22"}

// Locations are where a plane's nodes run, a node, a gateway and an ingress load balancer in each of the first Size; the
// first also holds the builder and the API load balancer.
var Locations = []string{"fsn1", "nbg1", "hel1"}

// GatewayLocation is where the first gateway and ingress load balancer, the builder and the API load balancer run.
var GatewayLocation = Locations[0]

// GatewayAddresses fix each location's gateway, since a replacement takes the address every node names, with the others
// high in the subnet, above any address Hetzner gives a server joining with none.
var GatewayAddresses = map[string]string{"fsn1": GatewayAddress, "nbg1": "10.0.0.248", "hel1": "10.0.0.249"}

// GatewayStandbys are where a successor to the only gateway of a plane in one location joins the network, the one its
// gateway's own address is not, so it serves there before it takes the gateway address as an alias.
var GatewayStandbys = [2]string{"10.0.0.240", "10.0.0.241"}

// NodeAddresses fix each location's node, since every worker names them beside the API load balancer and tries them in
// an order set by their text, which the load balancer's must come first in.
var NodeAddresses = map[string]string{"nbg1": "10.0.0.97", "hel1": "10.0.0.98", "fsn1": "10.0.0.99"}

func (p Plane) notify(ctx context.Context, format string, args ...any) {
	if p.Notify != nil {
		p.Notify(ctx, fmt.Sprintf(format, args...))
	}
}

// Each load balancer joins the network at a fixed address, so none takes a gateway's.
const apiAddress = "10.0.0.3"

// The builders and the serving server join at fixed addresses high in the subnet, so the serving server knows the
// one client it serves, and none takes another's address or a node's, whatever order they attach in.
const (
	BuilderAddress       = "10.0.0.250"
	ServingAddress       = "10.0.0.251"
	WorkerBuilderAddress = "10.0.0.252"
)

// ServerTypes are x86, since the image is amd64, hold a control plane with Cilium and Argo CD, and are each one the
// platform's hetzner.server type allows.
var ServerTypes = []string{"cx23", "cpx22", "cx33", "cx43", "cx53", "cpx32", "cpx42", "cpx52", "cpx62"}
