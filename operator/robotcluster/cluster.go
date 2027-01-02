// Package robotcluster holds a Talos cluster on Hetzner Cloud with a Cloud pool and a Robot server, so an operator keeps its id, manifest and wiring.
package robotcluster

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/github/ghapi"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/cloud"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/helpers/reportproof"
	"github.com/mitstack-eu/block-kit/helpers/reqcache"
	"github.com/mitstack-eu/block-kit/observe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// PlatformURL is mitstack's own platform, which a Config naming no platform calls.
const PlatformURL = "https://api.mitstack.dev"

// Config is an operator's block id, user data boundary and settings, and each client the cluster calls, nil taking a released operator's.
type Config struct {
	Block    string
	Boundary string
	// DeclaredSize is the one control-plane size the manifest lists servers for, since the platform waits on each; zero takes 1 or 3.
	DeclaredSize int
	// DedicatedServerOptional lets a request naming no robotServerNumber run on Hetzner Cloud alone, its apps on the Cloud pool.
	DedicatedServerOptional bool
	// RobotServerListRequired refuses a Robot login whose connection lists no server, so the login reaches no server
	// its owner did not name for it.
	RobotServerListRequired bool
	// ClusterType is the name and type the manifest declares the cluster under; empty takes ResourceCluster.
	ClusterType string
	// Runners names the runner services a request's cluster runs, its error refusing the request and nil running none,
	// and the module renders a copy whose Room is the room of the request's Cloud pool. A Config that sets it sets Autoscaler.
	Runners func(d contract.Desired) (*components.RunnerInputs, error)
	// Harbor switches Harbor on for a request's cluster, its error refusing the request and nil running none; the module
	// reads Harbor's bucket from the binding of the requirement it names.
	Harbor func(d contract.Desired) (*HarborRequest, error)
	// Registry is the resource the manifest declares Harbor's registry under, which the cluster reports and observes
	// while Harbor runs; empty declares none.
	Registry string
	// GatewayEgressPorts are the TCP ports the gateway forwards to any outside address beside 443; nil forwards 443 alone.
	GatewayEgressPorts []int
	// Autoscaler hands a Cloud pool that may hold a worker to the cluster autoscaler on the control plane, which orders
	// and deletes its servers with the Hetzner connection's token, so the operator orders none.
	Autoscaler bool
	// PlatformURL is the platform the cluster's nodes enrol with, report to and lease keys from; empty takes PlatformURL.
	PlatformURL string

	Now func() time.Time
	// MintSecrets mints each install's cluster keys; nil leaves the control plane minting new ones.
	MintSecrets  func(now time.Time) (*nodeconfig.Secrets, error)
	CloudAPI     func(token string) controlplane.API
	RobotClient  func(user, password string) *robot.Client
	GitHubClient func(base, token string) *ghapi.Client
	ToolsImage   func() string
	NodeReports  func(ctx context.Context, d contract.Desired, subscriptionID string) ([]observe.NodeReport, error)
	// Facts are what the cluster states as soon as it changes, read over an older node report; nil asks mitstack.
	Facts      observe.FactsAPI
	EnrolledAt func(ctx context.Context, d contract.Desired, subscriptionID string) (*time.Time, error)
	// Mailboxes are the platform mailboxes a dedicated server's helper deposits each step's output in.
	Mailboxes    func(ctx context.Context, subID string) (robot.Mailboxes, error)
	EmitProgress func(ctx context.Context, detail string) error
}

// Cluster keeps no state between calls but the renderings it has hashed and the Cloud reads of each subscription's
// current health check.
type Cluster struct {
	cfg        Config
	renderings renderingCache
	renders    renderCounts
	checks     controlplane.CheckReads
}

var (
	_ handler.OwnSecretsReporter = (*Cluster)(nil)
	_ handler.ReplacementPlanner = (*Cluster)(nil)
)

// New panics on a Config without a block id or a boundary, since no operator can run without them, and on one whose
// runners would wait for a pool the autoscaler does not grow.
func New(cfg Config) *Cluster {
	if cfg.Block == "" || cfg.Boundary == "" {
		panic("robotcluster: a Config needs its Block and its Boundary")
	}
	if cfg.Runners != nil && !cfg.Autoscaler {
		panic("robotcluster: a Config with Runners needs Autoscaler, since a runner pool grows only through the cluster autoscaler")
	}
	return &Cluster{cfg: cfg.withDefaults(), renderings: renderingCache{kept: map[renderingID]*Rendering{}}}
}

// CloudAPIAt is a released operator's Cloud API at endpoint, whose calls go through block-kit's client, which holds a
// token's calls once Hetzner refuses one for its rate limit, and whose action waits ask on block-kit's poll schedule.
func CloudAPIAt(endpoint, block string) func(token string) controlplane.API {
	calls := controlplane.Calls{HTTP: cloud.HTTPClient(), PollBackoff: cloud.PollBackoff}
	return func(token string) controlplane.API { return controlplane.NewAPIAt(endpoint, token, block, calls) }
}

func (cfg Config) withDefaults() Config {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.CloudAPI == nil {
		cfg.CloudAPI = CloudAPIAt(controlplane.Endpoint, cfg.Block)
	}
	if cfg.RobotClient == nil {
		cfg.RobotClient = robot.New
	}
	if cfg.GitHubClient == nil {
		cfg.GitHubClient = clusterrepo.NewClient
	}
	if cfg.ToolsImage == nil {
		cfg.ToolsImage = func() string { return tools.Image }
	}
	if cfg.NodeReports == nil {
		cfg.NodeReports = PlatformReports{}.NodeReports
	}
	if cfg.Facts == nil {
		cfg.Facts = observe.FactsClient{}
	}
	if cfg.EnrolledAt == nil {
		cfg.EnrolledAt = PlatformReports{}.EnrolledAt
	}
	if cfg.Mailboxes == nil {
		cfg.Mailboxes = PlatformMailboxes
	}
	if cfg.EmitProgress == nil {
		cfg.EmitProgress = events.EmitProgress
	}
	if cfg.ClusterType == "" {
		cfg.ClusterType = ResourceCluster
	}
	if cfg.PlatformURL == "" {
		cfg.PlatformURL = PlatformURL
	}
	return cfg
}

func (k *Cluster) NewPlane(api controlplane.API, subID, appName string) controlplane.Plane {
	return controlplane.Plane{
		API:                controlplane.ReadOncePerRequest(api, k.requestReadsOf(subID)),
		Block:              k.cfg.Block,
		Subscription:       subID,
		Resource:           k.cfg.ClusterType,
		AppName:            appName,
		ServerTypes:        []string{controlplane.DefaultServerType},
		Boundary:           k.cfg.Boundary,
		PlatformURL:        k.cfg.PlatformURL,
		ReportProofScript:  reportproof.TokenRequestScript,
		Now:                k.cfg.Now,
		MintSecrets:        k.cfg.MintSecrets,
		AppsOnWorkers:      true,
		WorkerAddresses:    []string{workerAddress.Addr().String()},
		GatewayEgressPorts: k.cfg.GatewayEgressPorts,
		// A successor boots the configuration its image was built with, which the rollout replaces.
		RollsOutMachineConfig: true,
	}
}

type requestReadsKey struct{ subscription string }

// requestReadsMu gives the first calls of one request a single holder, since reqcache looks up and stores in two steps.
var requestReadsMu sync.Mutex

// requestReadsOf keys the reads by the plane's own subscription, so a write through a context that carries no request,
// such as a background job's, still ends that subscription's health check.
func (k *Cluster) requestReadsOf(subscription string) func(context.Context) *controlplane.RequestReads {
	return func(ctx context.Context) *controlplane.RequestReads {
		requestReadsMu.Lock()
		defer requestReadsMu.Unlock()
		reads, _ := reqcache.Immutable(ctx, requestReadsKey{subscription}, func() (*controlplane.RequestReads, error) {
			if subscription == "" {
				return controlplane.NewRequestReads(), nil
			}
			env, _ := events.EnvelopeFrom(ctx)
			return k.checks.For(subscription, env.CheckID), nil
		})
		return reads
	}
}

// PlaneFor is d's plane with the runner services Config.Runners names for it and the Harbor Config.Harbor switches on,
// or the error either returns.
func (k *Cluster) PlaneFor(api controlplane.API, d contract.Desired) (controlplane.Plane, error) {
	p := k.readPlane(api, d)
	runners, err := k.runnersFor(d)
	if err != nil {
		return controlplane.Plane{}, err
	}
	harbor, err := k.harborFor(d)
	if err != nil {
		return controlplane.Plane{}, err
	}
	p.Runners, p.Harbor = runners, harbor
	return p, nil
}

// readPlane is d's plane without its runner services or a size error, for a read that renders nothing, so a teardown
// never waits on Config.Runners and Ensure and PlanReplacements refuse a bad size themselves.
func (k *Cluster) readPlane(api controlplane.API, d contract.Desired) controlplane.Plane {
	p := k.placeApps(k.NewPlane(api, d.SubscriptionID, d.Params["appName"]), d)
	p.Size, _ = operator.ControlPlaneSize(d)
	return p
}

// runnersFor copies what Config.Runners returns, since the module fills the copy's room and a block may share its value.
func (k *Cluster) runnersFor(d contract.Desired) (*components.RunnerInputs, error) {
	if k.cfg.Runners == nil {
		return nil, nil
	}
	in, err := k.cfg.Runners(d)
	if in == nil || err != nil {
		return in, err
	}
	copied := *in
	return &copied, nil
}

func (k *Cluster) cloudOnly(d contract.Desired) bool {
	return k.cfg.DedicatedServerOptional && d.Params[ParamRobotServer] == ""
}

// placeApps has each ingress load balancer target every worker the cluster runs apps on, so one stopped worker leaves
// another to take the traffic, hands the Cloud pool to the autoscaler when the operator runs it, and gives the cluster
// the route keeper d asks for.
func (k *Cluster) placeApps(p controlplane.Plane, d contract.Desired) controlplane.Plane {
	p.Autoscaler, p.RouteKeeper = k.autoscalerPool(d), d.Params[ParamRouteKeeper] == "true"
	switch {
	case k.cloudOnly(d):
		p.WorkerAddresses, p.IngressTargetsCloudPool = nil, true
	case asksForCloudWorkers(d):
		p.IngressTargetsCloudPool = true
	}
	return p
}

// asksForCloudWorkers is whether d names a Cloud pool that may hold a worker; a pool whose inputs break a rule is
// refused where the request is read, so it places nothing here.
func asksForCloudWorkers(d contract.Desired) bool {
	pool, err := readCloudPool(d)
	return err == nil && pool.Max > 0
}

func (k *Cluster) refuseUndeclaredSize(size int) error {
	if k.cfg.DeclaredSize == 0 {
		return nil
	}
	return operator.RefuseUndeclaredSize(size, k.cfg.DeclaredSize)
}

// RobotName keeps the whole subscription id, since Robot holds no labels and no other subscription's name may match it.
func RobotName(subID string) string {
	return robot.NamePrefix + strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		return '-'
	}, strings.ToLower(subID))
}
