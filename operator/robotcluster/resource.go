package robotcluster

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// The entries an operator's manifest declares, by the names the cluster reads and reports them under.
const (
	ResourceNetwork             = "hetzner.network"
	ResourceFirewall            = "hetzner.firewall"
	ResourceAPILoadBalancer     = "api-load-balancer"
	ResourceIngressLoadBalancer = "ingress-load-balancer"
	ResourceRepository          = "github.repository"
	ResourceSeedCommit          = "github.gitops-commit"
	ResourceGateway             = "gateway"
	ResourceNode                = "node"
	ResourceCluster             = "hetzner.kubernetes-cluster"
	ResourceDedicatedServer     = "dedicated-server"
	ResourceVSwitch             = "vswitch"
	ResourceRobotFirewall       = "robot-firewall"
	TypeServer                  = "hetzner.server"
	TypeLoadBalancer            = "hetzner.load-balancer"
	TypeRepository              = "github.gitops-repository"
	TypeDedicatedServer         = "hetzner.dedicated-server"
	TypeVSwitch                 = "hetzner.vswitch"
	TypeRobotFirewall           = "hetzner.robot-firewall"
	TypeContainerRegistry       = "hetzner.container-registry"
	ParamHostsPlatform          = "hostsPlatform"
	ParamRobotServer            = "robotServerNumber"
	ParamSigners                = "signers"
	// ParamRouteKeeper is "true" for a cluster that moves its outgoing traffic to a working gateway by itself, in about a
	// minute, which has it hold the token of its whole Hetzner project; "false" or nothing leaves that out.
	ParamRouteKeeper = "routeKeeper"
)

const (
	// OperationUpgrade is the operation an upgrade's requests carry, the one call on which gateways are replaced.
	OperationUpgrade = "upgrade"
	// OperationValidate is the operation of the platform's dry run, on which the cluster's reading also names the roll.
	OperationValidate = "validate"
)

type clusterParams struct {
	appName string
	// size is how many control-plane nodes the cluster runs.
	size int
	// serverTypes are the Cloud servers' types by preference, each server taking the first its location can order.
	serverTypes []string
	// cloudOnly is whether the cluster runs on Hetzner Cloud alone, with no robotServer.
	cloudOnly   bool
	robotServer int64
	// cloud is the Cloud pool of workers made from the worker image, empty when its inputs are left out.
	cloud pools.CloudPool
	// hosting is whether the cluster hosts the platform, and recipient the key its recovery files are encrypted to.
	hosting   bool
	recipient []byte
	signers   []components.Signer
	bucket    backupBucket
}

// HostsPlatform is whether the request asks for a cluster that hosts the platform.
func HostsPlatform(d contract.Desired) bool { return d.Params[ParamHostsPlatform] == "true" }

func (k *Cluster) readParams(d contract.Desired) (clusterParams, error) {
	appName, err := operator.AppName(d)
	p := clusterParams{appName: appName, cloudOnly: k.cloudOnly(d)}
	if err != nil {
		return p, err
	}
	if p.size, err = operator.ControlPlaneSize(d); err != nil {
		return p, err
	}
	if err = refuseRouteKeeper(d, p.size); err != nil {
		return p, err
	}
	if p.serverTypes, err = requestedServerTypes(d); err != nil {
		return p, err
	}
	if p.signers, err = k.readSigners(d); err != nil {
		return p, err
	}
	if p.hosting = HostsPlatform(d); p.hosting {
		if p.recipient, err = readRecipient(d.Params[ParamRecipient]); err != nil {
			return p, err
		}
	}
	if p.bucket, err = readBackupBucket(d, p.hosting); err != nil {
		return p, err
	}
	if !p.cloudOnly {
		number, err := robotServerNumber(d)
		p.robotServer = number
		if err != nil {
			return p, err
		}
	}
	p.cloud, err = k.readPool(d)
	return p, err
}

// refuseRouteKeeper refuses a routeKeeper it cannot read, and one asked for on a control plane of size servers that has
// no second gateway to move the outgoing traffic to.
func refuseRouteKeeper(d contract.Desired, size int) error {
	switch value := d.Params[ParamRouteKeeper]; {
	case value == "" || value == "false":
		return nil
	case value != "true":
		return handler.Refuse("invalid-param", `routeKeeper is %q, and it takes "true" or "false"`, value)
	case size == 1:
		return handler.Refuse("invalid-param",
			`routeKeeper is "true" on a cluster in one location, and the route keeper needs a second gateway to move the outgoing traffic to; run a control plane of 3 servers, or set routeKeeper to "false"`)
	}
	return nil
}

// readPool reads the Cloud pool, refusing on a cluster with no dedicated server one that can shrink to no worker,
// since its apps run on the pool alone.
func (k *Cluster) readPool(d contract.Desired) (pools.CloudPool, error) {
	pool, err := readCloudPool(d)
	if err == nil && k.cloudOnly(d) && pool.Min < 1 {
		return pool, handler.Refuse("invalid-param",
			`params["cloudPoolMin"] is %q, and a cluster with no dedicated server runs its apps on the Cloud pool alone, so the pool keeps at least 1 worker`,
			d.Params["cloudPoolMin"])
	}
	return pool, err
}

// readServerTypes reads one type or an ordered, comma-separated list, refusing any type the cluster does not run on.
func readServerTypes(raw string) ([]string, error) {
	var types []string
	for _, t := range strings.Split(raw, ",") {
		t = strings.TrimSpace(t)
		if !slices.Contains(controlplane.ServerTypes, t) {
			return nil, handler.Refuse("invalid-param", `params["serverType"] is %q, and %q is not a type the cluster runs on: it runs on %s`,
				raw, t, strings.Join(controlplane.ServerTypes, ", "))
		}
		types = append(types, t)
	}
	return types, nil
}

// ConnectionRobotServers is the Hetzner connection's field listing, comma-separated, the dedicated servers its Robot
// login may be used for.
const ConnectionRobotServers = "robot_servers"

func robotServerNumber(d contract.Desired) (int64, error) {
	raw := d.Params[ParamRobotServer]
	if raw == "" {
		return 0, handler.Refuse("missing-param",
			`the dedicated server's number is required: params["%s"] is empty, and the cluster's worker runs on that Robot server`, ParamRobotServer)
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 {
		return 0, handler.Refuse("invalid-param", `params["%s"] is %q, and a Robot server number is a positive whole number`, ParamRobotServer, raw)
	}
	return n, nil
}

func (k *Cluster) robotLogin(d contract.Desired) (*robot.Client, error) {
	user, password := d.Secrets["hetzner"]["robot_user"], d.Secrets["hetzner"]["robot_password"]
	if user == "" || password == "" {
		return nil, handler.Refuse("missing-robot-access",
			"the Hetzner connection holds no Robot login: secrets.hetzner.robot_user or robot_password is empty, so the dedicated server cannot be adopted; add the Robot webservice login to the connection and retry")
	}
	if err := k.refuseUnlistedServer(d); err != nil {
		return nil, err
	}
	return k.cfg.RobotClient(user, password), nil
}

// refuseUnlistedServer refuses a request whose dedicated server the Hetzner connection's server list does not name,
// leaving a number that does not parse to its caller, which refuses it before any Robot call.
func (k *Cluster) refuseUnlistedServer(d contract.Desired) error {
	list := d.Instances["hetzner"].Config[ConnectionRobotServers]
	number, err := robotServerNumber(d)
	if err != nil || list == "" && !k.cfg.RobotServerListRequired {
		return nil
	}
	if list == "" {
		return handler.Refuse("missing-robot-server-list",
			"the Hetzner connection lists no dedicated server for its Robot login: %s is empty, and this block uses the login only for a server it names; add %d to it and retry", ConnectionRobotServers, number)
	}
	listed := slices.ContainsFunc(strings.Split(list, ","), func(entry string) bool {
		return strings.TrimSpace(entry) == strconv.FormatInt(number, 10)
	})
	if !listed {
		return handler.Refuse("robot-server-not-listed",
			"dedicated server %d is not in the Hetzner connection's %s (%s), so its Robot login is not used for that server; add the number to the list if the server is this cluster's, and retry", number, ConnectionRobotServers, list)
	}
	return nil
}

func subscriptionID(d contract.Desired) (string, error) {
	if !controlplane.ValidLabelValue(d.SubscriptionID) {
		return "", handler.Refuse("invalid-subscription",
			"the subscription id is not a valid Hetzner label value, so the cluster's resources cannot be labelled or found by it")
	}
	return d.SubscriptionID, nil
}

type ensureRequest struct {
	k            *Cluster
	token, subID string
	params       clusterParams
	gh           *githubAccess
	robot        *robot.Client
	secrets      []string
	d            contract.Desired
	// job is the Update's job on that Update's own call, and empty on every other.
	job string
	// minted receives the gateway CA the call's install mints, which the answer keeps as the block's own secret.
	minted *gateway.CA
	// dropsCA is set on a call whose answer cannot carry that CA, so its missing CA does not mean a cut-off install.
	dropsCA bool
	// reports are the call's node reports, read once for the plane's removals and the Cloud pool's scaling.
	reports *GatewayReports
	// awaited are the node reports the call's steps wait on, which the call asks the cluster for as it ends.
	awaited *report.Ask
	runners *components.RunnerInputs
	harbor  *components.HarborInputs
}

func (k *Cluster) readEnsureRequest(d contract.Desired) (ensureRequest, error) {
	req := ensureRequest{k: k, secrets: operator.RequestSecrets(d), d: d, minted: &gateway.CA{}, reports: k.reportsOf(d), awaited: &report.Ask{}}
	var err error
	if req.token, err = operator.HetznerToken(d); err != nil {
		return req, err
	}
	if req.subID, err = subscriptionID(d); err != nil {
		return req, err
	}
	if req.params, err = k.readParams(d); err != nil {
		return req, err
	}
	if err = k.refuseUndeclaredSize(req.params.size); err != nil {
		return req, err
	}
	if req.runners, err = k.runnersFor(d); err != nil {
		return req, err
	}
	if req.harbor, err = k.harborFor(d); err != nil {
		return req, err
	}
	if err = operator.RefuseUnreleasedTools(k.cfg.ToolsImage()); err != nil {
		return req, err
	}
	if !req.params.cloudOnly {
		if req.robot, err = k.robotLogin(d); err != nil {
			return req, err
		}
	}
	req.gh, err = k.dialGitHub(d, req.params.appName)
	return req, err
}

// plane installs the Robot worker, when the cluster has one, and keeps the gateway CA, in the one call the install
// renders them.
func (req ensureRequest) plane(ctx context.Context, api controlplane.API) controlplane.Plane {
	p := req.k.placeApps(req.k.NewPlane(api, req.subID, req.params.appName), req.d)
	p = withTelemetry(req.k.withReports(ctx, p, req.d, req.reports), req.d)
	p.Size, p.ServerTypes, p.RepoURL, p.Removals = req.params.size, req.params.serverTypes, req.gh.Repo.URL(), req.gh.removals()
	p.Runners, p.Harbor, p.Signers = req.runners, req.harbor, req.params.signers
	p.AwaitReport = req.awaitReport
	if req.params.hosting {
		p.Hosting = req.hosting()
	}
	p.Installed = func(_ context.Context, _ controlplane.Network, _ nodeconfig.Cluster, ca gateway.CA) error {
		*req.minted = ca
		return nil
	}
	p.KeepsGatewayCA = !req.dropsCA
	return p
}

func (req ensureRequest) ownSecrets() map[string]string {
	if req.minted == nil || len(req.minted.Key) == 0 {
		return nil
	}
	return ownSecrets(*req.minted)
}

type convergence struct {
	plane controlplane.Plane
	state controlplane.State
	// spares deletes each resource two calls made at the same moment, which state leaves out.
	spares []controlplane.Step
	req    ensureRequest
	repo   clusterrepo.Read
}

// Ensure takes one step that waits on Hetzner, so each call ends well inside the platform's two-minute verb timeout, and
// refuses before any change a cluster it cannot act on unambiguously, a repository without the subscription's mark, or
// a dedicated server it may not adopt. The network and the repository need no wait, so they come first. The handler
// calls EnsureResourcesOwning instead, which keeps the gateway CA an install mints.
func (k *Cluster) Ensure(ctx context.Context, d contract.Desired) error {
	_, err := k.ensure(ctx, d, true)
	return WaitOutRobotLimit(err)
}

// EnsureOwning is Ensure answering with the gateway CA an install minted, which the block keeps as its own secret, and
// without waiting out Robot's request limit.
func (k *Cluster) EnsureOwning(ctx context.Context, d contract.Desired) (map[string]string, error) {
	return k.ensure(ctx, d, false)
}

func (k *Cluster) ensure(ctx context.Context, d contract.Desired, dropsCA bool) (map[string]string, error) {
	req, err := k.readEnsureRequest(d)
	if err != nil {
		return nil, err
	}
	req.job, req.dropsCA = updateJob(ctx), dropsCA
	c, err := readConvergence(ctx, req.plane(ctx, k.cfg.CloudAPI(req.token)), req)
	if err != nil {
		return nil, err
	}
	if err := refusePredatingZones(c.state); err != nil {
		return nil, err
	}
	// An upgrade's own call must record what it replaces, which no later call can, so a spare waits for the next one.
	if len(c.spares) > 0 && !c.plane.Upgrading {
		return nil, c.spares[0].Take(ctx, k.cfg.Block, req.subID)
	}
	c.plane.ReplaceNodes = namedNodes(d.Replace)
	c.plane.Records = []controlplane.Record{pools.ReplaceWorkers(req.params.cloud, namedWorkers(d.Replace)), c.recordServerChange}
	network, err := c.plane.EnsureNetwork(ctx, c.state)
	if err != nil {
		return nil, err
	}
	if err := c.req.gh.Ensure(ctx, c.repo); err != nil {
		return nil, err
	}
	// A refused carriage still lets the plane's step run, so a cluster the release cannot reach yet can heal.
	due, carried := c.carryRelease(ctx)
	var refused *handler.Refused
	if carried = refusal(carried); carried != nil && !errors.As(carried, &refused) {
		return nil, carried
	}
	if c.plane.WorkerImageApplied, err = c.workerImageApplied(ctx); err != nil {
		return nil, err
	}
	c.plane.IngressTrust = c.ingressTrust
	s, ok, err := c.nextStep(ctx, network)
	if err != nil {
		return nil, err
	}
	if !ok && carried != nil {
		return nil, carried
	}
	if !ok {
		rolled, err := c.rollNodes(ctx, due, network)
		if err != nil {
			return nil, err
		}
		if err := refusal(c.buildWorkerImage(ctx, due, rolled)); err != nil {
			return nil, err
		}
		_, err = c.plane.IngressWait(ctx, c.state)
		return nil, err
	}
	err = refusal(s.Take(ctx, k.cfg.Block, req.subID))
	req.askForReports(ctx)
	return req.ownSecrets(), err
}

func readConvergence(ctx context.Context, plane controlplane.Plane, req ensureRequest) (convergence, error) {
	read, err := plane.Read(ctx)
	if err != nil {
		return convergence{}, err
	}
	st, spares := read.WithoutSpares(plane.API)
	if err := fillRunnerRoom(ctx, plane, req.d, st, req.reports); err != nil {
		return convergence{}, err
	}
	repo, err := req.gh.Read(ctx)
	if err != nil {
		return convergence{}, err
	}
	c := convergence{plane: awaitingWorker(plane, st), state: st, spares: spares, req: req, repo: repo}
	return c, c.refusal(ctx)
}

func (c convergence) refusal(ctx context.Context) error {
	if err := c.projectRefusal(); err != nil {
		return err
	}
	if err := c.plane.Refusal(c.state); err != nil {
		return refusal(err)
	}
	if err := c.req.gh.RefuseUnmarked(c.repo); err != nil {
		return err
	}
	if err := c.workerRefusal(ctx); err != nil {
		return err
	}
	if c.plane.Autoscaler != nil {
		if err := c.runnerFitRefusal(ctx); err != nil {
			return err
		}
		return c.autoscalerTypeRefusal(ctx)
	}
	return c.poolRefusal(ctx)
}

func (c convergence) nextStep(ctx context.Context, network controlplane.Network) (controlplane.Step, bool, error) {
	c.plane.WorkerStep = func(ctx context.Context) (controlplane.Step, bool, error) { return c.workersStep(ctx, network) }
	s, ok, err := c.plane.NextStep(ctx, c.state, network)
	return s, ok, refusal(err)
}

// workersStep is the dedicated server's next step, then a Cloud worker's next replacement stage, then the one that
// creates the Cloud pool's missing workers, which under the autoscaler the cluster orders itself.
func (c convergence) workersStep(ctx context.Context, network controlplane.Network) (controlplane.Step, bool, error) {
	if leftHelper(network.Labels) {
		return c.leftHelperStep(network)
	}
	if !c.workerDone(network) {
		return c.workerStep(ctx, network)
	}
	if s, ok, err := c.settledServerStep(ctx, network); err != nil || ok {
		return s, ok, err
	}
	if pools.ChangeUnderWay(c.state) {
		if replace, replaces, err := pools.ReplaceStep(ctx, c.plane, c.req.params.cloud); err != nil || replaces {
			return replace, replaces, err
		}
	}
	if c.plane.Autoscaler != nil {
		return controlplane.Step{}, false, nil
	}
	return c.poolStep(ctx)
}

// settledServerStep takes out a written worker's image server Job, then deletes its image server, and puts back a Robot
// resource it lost, and on a cluster whose request names no server releases the one its network records and deletes an
// image server left over.
func (c convergence) settledServerStep(ctx context.Context, network controlplane.Network) (controlplane.Step, bool, error) {
	if !c.req.params.cloudOnly {
		if out, outs, err := c.takeOutImageServerJobs(ctx, "written"); err != nil || outs {
			return out, outs, err
		}
		if step, ok := c.deleteImageServerStep(); ok {
			return step, true, nil
		}
		if step, ok := c.leftFirewallStep(); ok {
			return step, true, nil
		}
		step, ok, err := c.robotTarget().repairStep(ctx, network)
		if !ok || err != nil {
			return step, ok, err
		}
		return c.claimed(network, step), true, nil
	}
	if releaseAsked(network) {
		return c.releaseStep(ctx, network)
	}
	if step, ok := c.deleteImageServerStep(); ok {
		return step, true, nil
	}
	step, ok := c.leftFirewallStep()
	return step, ok, nil
}

// refusal answers the plane's refusal as the block framework's, keeping its class, unless another failure joins it.
func refusal(err error) error {
	var r *controlplane.Refusal
	if !errors.As(err, &r) || holdsMore(err, r) {
		return err
	}
	return handler.Refuse(r.Class, "%s", r.Message)
}

// holdsMore reports whether err holds a failure beside r, such as a failed withdrawal, which the next call retries.
func holdsMore(err error, r *controlplane.Refusal) bool {
	switch e := err.(type) {
	case *controlplane.Refusal:
		return e != r
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(e.Unwrap(), func(inner error) bool { return holdsMore(inner, r) })
	case interface{ Unwrap() error }:
		return holdsMore(e.Unwrap(), r)
	}
	return true
}
