package robotcluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"github.com/mitstack-eu/talos-cluster-kit/operator/clusterrepo"
	"github.com/mitstack-eu/talos-cluster-kit/pools"
)

// observers judge every declared resource by the labels, names and topics it carries, never by a recorded identity,
// so an unsubscribe of a subscription the engine never recorded still settles from what the providers hold.
func (k *Cluster) Observers() map[string]handler.Observer {
	gw := controlplane.GatewayLocation
	out := map[string]handler.Observer{
		ResourceNetwork:                      labelledObserver{k: k, kind: "network", list: func(st controlplane.State) []int64 { return controlplane.IDs(st.Networks, networkID) }},
		ResourceFirewall:                     labelledObserver{k: k, kind: "firewall", list: func(st controlplane.State) []int64 { return controlplane.IDs(st.Firewalls, firewallID) }},
		Located(ResourceAPILoadBalancer, gw): labelledObserver{k: k, kind: gw + " API load balancer", list: loadBalancersIn(controlplane.RoleAPI, gw), outputs: loadBalancerOutputs(controlplane.RoleAPI, gw, exposurePrivate)},
		ResourceRepository:                   clusterrepo.RepositoryObserver{Dial: k.dialRepository, Check: deployKeyCheck},
		ResourceSeedCommit:                   clusterrepo.SeedObserver{Dial: k.dialRepository},
		k.cfg.ClusterType:                    operator.ObserverFunc(k.clusterWithRoll),
		ResourceCloudWorker:                  cloudWorkerObserver{k: k},
		ResourceDedicatedServer:              dedicatedServerObserver{robotObserver{k: k, judge: judgeDedicatedServer}},
		ResourceVSwitch:                      robotObserver{k: k, judge: judgeVSwitch},
		ResourceRobotFirewall:                robotObserver{k: k, judge: judgeRobotFirewall},
	}
	for _, loc := range controlplane.Locations {
		out[Located(ResourceIngressLoadBalancer, loc)] = labelledObserver{k: k, kind: loc + " ingress load balancer", list: loadBalancersIn(controlplane.RoleIngress, loc), outputs: ingressOutputs(loc)}
		out[Located(ResourceNode, loc)] = labelledObserver{k: k, kind: loc + " node", list: func(st controlplane.State) []int64 {
			return controlplane.IDs(controlplane.ServersIn(st.Servers[controlplane.RoleNode], loc), controlplane.ServerID)
		}}
		out[Located(ResourceGateway, loc)] = gatewayObserver{k: k, loc: loc}
	}
	if k.cfg.Registry != "" {
		out[k.cfg.Registry] = registryObserver{k: k}
	}
	return out
}

func Located(resource, loc string) string { return resource + "-" + loc }

func networkID(n controlplane.Network) int64 { return n.ID }

func firewallID(f controlplane.Firewall) int64 { return f.ID }

type labelledObserver struct {
	k    *Cluster
	kind string
	list func(controlplane.State) []int64
	// outputs, when set, are the present resource's outputs, of which an empty one is dropped.
	outputs func(controlplane.State) map[string]string
}

func (o labelledObserver) ObserveResource(ctx context.Context, r contract.ResourceRef) (contract.Observation, error) {
	p, refused, ok := o.k.hetznerReader(r.Desired)
	if !ok {
		return refused, nil
	}
	st, err := p.Read(ctx)
	if err != nil {
		return contract.Observation{}, err
	}
	obs := judgeLabelled(o.kind, o.list(st))
	if obs.State == contract.Present && o.outputs != nil {
		obs.Outputs = withoutEmpty(o.outputs(st))
	}
	return obs, nil
}

func judgeLabelled(kind string, ids []int64) contract.Observation {
	switch len(ids) {
	case 0:
		return contract.Observation{State: contract.Absent, StatusDetail: "no " + kind + " carries this subscription's labels"}
	case 1:
		return contract.Observation{State: contract.Present, StatusDetail: fmt.Sprintf("%s %d carries this subscription's labels", kind, ids[0])}
	default:
		return operator.Unknown(controlplane.DuplicatesDetail(kind, ids))
	}
}

// The outputs a port scan from outside reads: a resource's public address, and whether that address should answer.
const (
	outputPublicIP  = "publicIp"
	outputExposure  = "exposure"
	exposurePublic  = "public"
	exposurePrivate = "private"
)

func loadBalancersIn(r controlplane.Role, loc string) func(controlplane.State) []int64 {
	return func(st controlplane.State) []int64 {
		return controlplane.IDs(controlplane.LoadBalancersIn(st.LoadBalancers[r], loc), controlplane.LoadBalancerID)
	}
}

func loadBalancerOutputs(r controlplane.Role, loc, exposure string) func(controlplane.State) map[string]string {
	return func(st controlplane.State) map[string]string {
		lb := controlplane.LoadBalancersIn(st.LoadBalancers[r], loc)[0]
		return map[string]string{outputPublicIP: lb.AssignedPublicIPv4, outputExposure: exposure}
	}
}

// gatewayObserver reads a location's gateway as labelledObserver does, and gives a check from outside the cluster its
// addresses, its mitstack.dev/gateway-list label as imageList, which is one digest of the list and any egress port
// beyond 443 and says whether the gateway knows several load balancers, and the public CA certificate the nodes trust it
// under, never the CA's key.
type gatewayObserver struct {
	k   *Cluster
	loc string
}

func (o gatewayObserver) ObserveResource(ctx context.Context, r contract.ResourceRef) (contract.Observation, error) {
	p, refused, ok := o.k.hetznerReader(r.Desired)
	if !ok {
		return refused, nil
	}
	st, err := p.Read(ctx)
	if err != nil {
		return contract.Observation{}, err
	}
	// A gateway and the successor built to take its address read as the one that holds it.
	gw, one := st.GatewayIn(o.loc)
	ids := []int64{gw.ID}
	if !one {
		ids = controlplane.IDs(controlplane.ServersIn(st.Servers[controlplane.RoleGateway], o.loc), controlplane.ServerID)
	}
	obs := judgeLabelled(o.loc+" gateway", ids)
	if obs.State != contract.Present {
		return obs, nil
	}
	network, _ := st.Network()
	privateIP := gw.PrivateIPs[network.ID]
	if address := controlplane.GatewayAddresses[o.loc]; gw.Holds(network.ID, address) {
		privateIP = address
	}
	obs.Outputs = withoutEmpty(map[string]string{
		outputPublicIP:  gw.PublicIPv4,
		"privateIp":     privateIP,
		"imageList":     gw.Labels[controlplane.KeyGatewayList],
		"caCertificate": r.Desired.OwnSecrets[OwnGatewayCACert],
	})
	return obs, nil
}

// withoutEmpty drops each output that holds no value, so a reader that needs an output finds it missing rather than blank.
func withoutEmpty(outputs map[string]string) map[string]string {
	maps.DeleteFunc(outputs, func(_, v string) bool { return v == "" })
	return outputs
}

// robotObserver reads the worker's Robot resources, which carry the subscription in their name.
type robotObserver struct {
	k     *Cluster
	judge func(t robotTarget, st robotState) contract.Observation
}

func (o robotObserver) ObserveResource(ctx context.Context, r contract.ResourceRef) (contract.Observation, error) {
	t, refused, ok := o.k.robotReader(ctx, r.Desired)
	if !ok {
		return refused, nil
	}
	st, err := t.read(ctx)
	switch {
	case robot.ErrorCode(err) == "SERVER_NOT_FOUND":
		return contract.Observation{State: contract.Absent, StatusDetail: fmt.Sprintf("Robot holds no dedicated server %d", t.server)}, nil
	case errors.Is(err, robot.ErrRateLimited):
		return operator.Unknown(robotLimitDetail), nil
	case err != nil:
		return contract.Observation{}, err
	}
	return o.judge(t, st), nil
}

// causeInstallFailed is the cause the platform's catalogue lists for hetzner.dedicated-server, word for word.
const causeInstallFailed = "the install in the rescue system failed or did not finish in time"

// dedicatedServerObserver also reads the cluster network's record of the install, since Robot shows a server whose
// install failed as it shows any other.
type dedicatedServerObserver struct{ robotObserver }

func (o dedicatedServerObserver) ObserveResource(ctx context.Context, r contract.ResourceRef) (contract.Observation, error) {
	obs, err := o.robotObserver.ObserveResource(ctx, r)
	if err != nil || obs.State != contract.Present {
		return obs, err
	}
	p, refused, ok := o.k.hetznerReader(r.Desired)
	if !ok {
		return refused, nil
	}
	st, err := p.Read(ctx)
	if err != nil {
		return contract.Observation{}, err
	}
	for _, n := range st.Networks {
		if workerProgress(n) == WorkerFailed {
			obs.Unhealthy = &contract.Unhealthy{Cause: causeInstallFailed, Detail: fmt.Sprintf("the install of dedicated server %s failed at %s, and the operator's log says why",
				cmpOr(n.Labels[KeyWorkerServer], r.Desired.Params[ParamRobotServer]), workerProgressAt(n))}
		}
	}
	return obs, nil
}

func judgeDedicatedServer(t robotTarget, st robotState) contract.Observation {
	if st.server.Name != t.name {
		return contract.Observation{State: contract.Absent, StatusDetail: fmt.Sprintf("dedicated server %d is named %q, not %s", t.server, st.server.Name, t.name)}
	}
	return contract.Observation{State: contract.Present, StatusDetail: fmt.Sprintf("dedicated server %d in %s is named %s", t.server, st.server.DC, t.name)}
}

func judgeVSwitch(t robotTarget, st robotState) contract.Observation {
	switch {
	case st.vswitches == 0:
		return contract.Observation{State: contract.Absent, StatusDetail: "no uncancelled vSwitch is named " + t.name}
	case st.vswitches > 1:
		return operator.Unknown(fmt.Sprintf("%d vSwitches are named %s, and a later subscribe keeps vSwitch %d and cancels each unused one beside it, or refuses while another is in use or holds the cluster network's subnet",
			st.vswitches, t.name, st.vswitch.ID))
	case !st.onSwitch:
		return operator.Unknown(fmt.Sprintf("vSwitch %d does not carry dedicated server %d", st.vswitch.ID, t.server))
	}
	return contract.Observation{State: contract.Present, StatusDetail: fmt.Sprintf("vSwitch %d on VLAN %d carries dedicated server %d", st.vswitch.ID, st.vswitch.VLAN, t.server)}
}

func judgeRobotFirewall(t robotTarget, st robotState) contract.Observation {
	switch {
	case st.server.Name != t.name:
		return contract.Observation{State: contract.Absent, StatusDetail: fmt.Sprintf("dedicated server %d is not named %s, so its firewall is not the cluster's", t.server, t.name)}
	case !HoldsWorkerRules(st.firewall, t.firewall()):
		return operator.Unknown(fmt.Sprintf("the firewall of dedicated server %d is %s and does not admit the cluster's network", t.server, st.firewall.Status))
	}
	return contract.Observation{State: contract.Present, StatusDetail: fmt.Sprintf("the firewall of dedicated server %d is active and admits the cluster's network", t.server)}
}

// robotReader reads the server the request names, or for a request that names none the unwritten one the cluster network
// records. It answers Absent for a cluster with neither, and Unknown for a request the worker's Robot resources cannot be
// read with, or one that names no server while the network records a written one.
func (k *Cluster) robotReader(ctx context.Context, d contract.Desired) (robotTarget, contract.Observation, bool) {
	server := d.Params[ParamRobotServer]
	if k.cloudOnly(d) {
		var none contract.Observation
		if server, none = k.recordedServer(ctx, d); server == "" {
			return robotTarget{}, none, false
		}
	}
	if !controlplane.ValidLabelValue(d.SubscriptionID) {
		return robotTarget{}, operator.Unknown("the subscription id is not a valid label value, so the worker's Robot names cannot be formed"), false
	}
	t, err := k.recordedTarget(d, server)
	if err != nil {
		return robotTarget{}, operator.Unknown("the dedicated server cannot be read: " + operator.RefusalDetail(err)), false
	}
	return t, contract.Observation{}, true
}

// recordedServer is the number of the unwritten server the cluster network records, or the reading of a cluster with no
// server to read in Robot.
func (k *Cluster) recordedServer(ctx context.Context, d contract.Desired) (string, contract.Observation) {
	p, refused, ok := k.hetznerReader(d)
	if !ok {
		return "", refused
	}
	networks, err := p.ReadNetworks(ctx)
	if err != nil {
		return "", operator.Unknown("the cluster network cannot be read, so whether it records a dedicated server is not known: " + err.Error())
	}
	for _, n := range networks {
		if server := unwrittenServer(n.Labels); server != "" {
			return server, contract.Observation{}
		}
		if detail := serverDropped(n); detail != "" {
			return "", operator.Unknown(detail)
		}
	}
	return "", contract.Observation{State: contract.Absent, StatusDetail: "the cluster has no dedicated server, as its request names none"}
}

func deployKeyCheck(ctx context.Context, d contract.Desired, a *clusterrepo.Access) ([]string, error) {
	if !HostsPlatform(d) {
		return nil, nil
	}
	keys, err := (&githubAccess{Access: a}).listDeployKeys(ctx)
	if err != nil {
		return nil, err
	}
	return deployKeyProblems(a.Repo.FullName(), keys), nil
}

// hetznerReader answers Unknown, before any call, for a request the subscription's Cloud resources cannot be read with.
func (k *Cluster) hetznerReader(d contract.Desired) (controlplane.Plane, contract.Observation, bool) {
	token := d.Secrets["hetzner"]["api_token"]
	if token == "" {
		return controlplane.Plane{}, operator.Unknown("no Hetzner token on this call (secrets.hetzner.api_token is empty), so the cluster cannot be read"), false
	}
	if !controlplane.ValidLabelValue(d.SubscriptionID) {
		return controlplane.Plane{}, operator.Unknown("the subscription id is not a valid Hetzner label value, so the cluster's resources cannot be found by it"), false
	}
	return k.readPlane(k.cfg.CloudAPI(token), d), contract.Observation{}, true
}

// Observe reads the whole cluster: present once it stands as the block makes it and every node runs the release's
// machine configuration, absent once no labelled resource or marked repository is left, unknown naming what is missing
// in between.
func (k *Cluster) Observe(ctx context.Context, d contract.Desired) (contract.Observation, error) {
	return k.observeCluster(ctx, d)
}

func (k *Cluster) observeCluster(ctx context.Context, d contract.Desired) (contract.Observation, error) {
	p, refused, ok := k.hetznerReader(d)
	if !ok {
		return refused, nil
	}
	reports := k.reportsOf(d)
	read, err := p.Read(ctx)
	if err != nil {
		return contract.Observation{}, err
	}
	st, spares := read.WithoutSpares(p.API)
	p = awaitingWorker(p, st)
	repo, err := k.observeRepo(ctx, d)
	if err != nil {
		return contract.Observation{}, err
	}
	if repo.gh != nil {
		p.Removals = repo.gh.removals()
	}
	types, typesErr := requestedServerTypes(d)
	p.ServerTypes = types
	signers, signersErr := k.readSigners(d)
	p.Signers = signers
	if st.Empty() && repo.Absent() {
		return contract.Observation{
			State:        contract.Absent,
			StatusDetail: "no server, load balancer, firewall, network or snapshot carries this subscription's labels, and " + repo.Describe(),
		}, nil
	}
	if typesErr != nil {
		return operator.Unknown("the request's server types cannot be read: " + operator.RefusalDetail(typesErr)), nil
	}
	if signersErr != nil {
		return operator.Unknown("the request's signer list cannot be read: " + operator.RefusalDetail(signersErr)), nil
	}
	if p.Runners, err = k.runnersFor(d); err != nil {
		return operator.Unknown("the cluster's runner services cannot be named: " + operator.RefusalDetail(err)), nil
	}
	if p.Harbor, err = k.harborFor(d); err != nil {
		return operator.Unknown("the cluster's Harbor cannot be named: " + operator.RefusalDetail(err)), nil
	}
	if p, err = k.judgingGateways(ctx, p, d, st, reports); err != nil {
		return roomUnread(err)
	}
	problems := p.Problems(ctx, st)
	if len(spares) > 0 {
		problems = append([]string{takesStep(spares[0])}, problems...)
	}
	if pools.ChangeUnderWay(st) {
		if pool, err := readCloudPool(d); err != nil {
			problems = append(problems, "the Cloud worker change the network records cannot be judged, since "+operator.RefusalDetail(err))
		} else {
			problems = append(problems, pools.ReplacementProblems(ctx, p, pool)...)
		}
	}
	if repo.State != clusterrepo.Present {
		problems = append(problems, repo.Describe())
	}
	worker := p.Name("worker")
	if k.cloudOnly(d) {
		worker = ""
		if network, ok := st.Network(); ok {
			if dropped := serverDropped(network); releaseAsked(network) {
				problems = append(problems, releaseDetail(network))
			} else if dropped != "" {
				problems = append(problems, dropped)
			}
		}
	} else if network, ok := st.Network(); ok && workerProgress(network) != WorkerWritten {
		problems = append(problems, workerDetail(network))
	}
	if len(problems) == 0 {
		if problem := k.reportProblem(ctx, d, p, st, worker); problem != "" {
			problems = append(problems, problem)
		}
	}
	var recovery map[string]string
	var recoveryGap, hosting string
	if len(problems) == 0 && HostsPlatform(d) {
		if recovery, recoveryGap, err = repo.gh.hostingOutputs(ctx); err != nil {
			return contract.Observation{}, err
		}
	}
	if len(problems) == 0 {
		// The release still reads back beside a gap, since the release carries the CronJobs that commit a file the gap
		// can name.
		var problem string
		if hosting, problem, err = readRelease(ctx, d, p, st, repo, worker, reports); err != nil {
			return contract.Observation{}, err
		}
		for _, found := range []string{recoveryGap, problem} {
			if found != "" {
				problems = append(problems, found)
			}
		}
	}
	left, refuses, wait, err := k.stepLeft(ctx, d, st, spares, repo, p)
	if errors.Is(err, robot.ErrRateLimited) {
		problems = append(problems, robotLimitDetail)
	} else if err != nil {
		return contract.Observation{}, err
	}
	if wait != "" {
		problems = append(problems, wait)
	}
	if len(problems) > 0 || left != "" {
		outputs, gap := enrolment(st, repo)
		if gap != "" {
			problems = append(problems, gap)
		}
		// A refusal leads, since the subscribe that would clear the drift read beside it is refused.
		if refuses {
			problems = append([]string{left}, problems...)
		} else if len(problems) == 0 {
			problems = append(problems, left)
		}
		obs := operator.Unknown(strings.Join(problems, "; "))
		obs.Outputs, obs.Redrive = outputs, left != ""
		return obs, nil
	}
	outputs, detail := p.Outputs(st)
	outputs["clusterRepoUrl"] = repo.URL
	maps.Copy(outputs, recovery)
	if worker != "" {
		detail += ", the Robot worker is written"
	}
	detail += ", and the newest node report reads every node Ready"
	if hosting != "" {
		detail += ", and " + hosting
	}
	if notes := p.RunnerRoomNotes(); notes != "" {
		detail += "; " + notes
	}
	if p.Autoscaler != nil {
		size, err := autoscalerSize(ctx, p, st, reports)
		if err != nil {
			return contract.Observation{}, err
		}
		if size != "" {
			detail += "; " + size
		}
	}
	// The platform keeps a status line's first 300 bytes alone, so what a person has to do leads it.
	unjudged, err := p.UnjudgedGateways(ctx, st)
	if err != nil {
		return contract.Observation{}, err
	}
	for _, leads := range []string{sharedProjectNote(p, st), p.RunnerCapacity(), unjudged} {
		if leads != "" {
			detail = leads + "; " + detail
		}
	}
	obs := contract.Observation{State: contract.Present, Outputs: outputs, StatusDetail: detail}
	var found []condition
	cause, why, err := p.Unhealthy(ctx, st)
	if err != nil {
		return contract.Observation{}, err
	}
	if cause != "" {
		found = append(found, condition{cause: cause, detail: why, down: true})
	}
	held, err := poolConditions(ctx, d, p, st, reports)
	switch {
	case err != nil && cause == "":
		return contract.Observation{}, err
	case err != nil:
		found[0].detail += "; what else is wrong is unknown: " + err.Error()
	}
	found = append(found, held...)
	if cause, why := missingSnapshotBucket(d); cause != "" {
		found = append(found, condition{cause: cause, detail: why})
	}
	nameConditions(&obs, found)
	return obs, nil
}

// roomUnread reads the cluster unknown on a refused Cloud pool, and fails the observe on any other error.
func roomUnread(err error) (contract.Observation, error) {
	var refused *handler.Refused
	if !errors.As(err, &refused) {
		return contract.Observation{}, err
	}
	return operator.Unknown("the runners' room cannot be read: " + operator.RefusalDetail(err)), nil
}

func workerDetail(network controlplane.Network) string {
	switch workerProgress(network) {
	case WorkerReading:
		return "the Robot worker's hardware read has run since " + workerProgressAt(network)
	case WorkerRead:
		return "the Robot worker's hardware was read at " + workerProgressAt(network) + ", and its image server is being ordered"
	case WorkerRunning:
		return "the Robot worker's install has run since " + workerProgressAt(network)
	case WorkerLost:
		return "the Robot worker's install was lost with the operator's process at " + workerProgressAt(network) +
			", and a node report listing the worker, or one 15 minutes after that leaving it out, tells whether the worker joined"
	case WorkerFailed:
		return "the Robot worker's install failed at " + workerProgressAt(network)
	}
	return "the Robot worker's install has not begun"
}

// readRelease reads the release's component set back once main holds it as stated, then which nodes run the release's
// machine configuration, and names the wait while main differs and no subscribe can commit the set until every
// gateway serves the release.
func readRelease(ctx context.Context, d contract.Desired, p controlplane.Plane, st controlplane.State, repo repoObservation, worker string, reports *GatewayReports) (applied, problem string, err error) {
	if p.GatewayCA == nil || repo.gh == nil {
		// A plane without the kept gateway CA renders no node report, and so has carried no release.
		return "", "", nil
	}
	bucket, err := readBackupBucket(d, HostsPlatform(d))
	if err != nil {
		return "", "", err
	}
	held, err := repo.gh.k.releaseOf(ctx, withSnapshots(p, bucket), st, HostsPlatform(d), repo.gh.Repo)
	if err != nil {
		return "", "", err
	}
	token, err := operator.HetznerToken(d)
	if err != nil {
		return "", "", err
	}
	held, wait, err := heldWithAutoscalerToken(ctx, p, held, token, reports, repo.gh)
	if err != nil || wait != "" {
		return "", wait, err
	}
	due, err := repo.gh.releaseChanges(ctx, held)
	if err != nil {
		return "", "", err
	}
	if len(due.changes) == 0 {
		if applied, problem, err = repo.gh.readBack(ctx, d, held); err != nil {
			return "", "", err
		}
		r, err := readRollout(ctx, p, st, repo.gh, held.release, worker)
		if problem != "" {
			if err != nil {
				// stepLeft reads the same rollout and answers its refusal or failure, so the read-back problem stands
				// alone here.
				return "", problem, nil
			}
			return "", r.heldWith(problem), nil
		}
		var refused *handler.Refused
		if err = refusal(err); errors.As(err, &refused) {
			return "", "the release's machine configuration rollout is refused with " + refused.Class + ": " + refused.Detail, nil
		}
		if err != nil || r.problem != "" {
			return "", r.problem, err
		}
		return "every node runs the release's machine configuration, and " + applied, "", nil
	}
	waits, err := carriageWaits(ctx, p, st)
	if err != nil || !waits {
		return "", "", err
	}
	return "", repo.gh.Repo.FullName() + "'s main does not hold the release's component set as stated, and the carriage waits until every gateway serves this release", nil
}

func takesStep(s controlplane.Step) string { return "the next subscribe takes the step to " + s.What }

// stepLeft names the step a subscribe sent now would take, or the refusal it would answer and whether it is one, read
// from what Hetzner, Robot and GitHub hold, is empty when none is left so the engine re-drives subscribe only once the
// step in flight has finished, and returns as wait why the carriage or an ingress load balancer waits on a node report,
// which no subscribe brings.
func (k *Cluster) stepLeft(ctx context.Context, d contract.Desired, st controlplane.State, spares []controlplane.Step, repo repoObservation, p controlplane.Plane) (left string, refuses bool, wait string, err error) {
	var refused *handler.Refused
	req, err := k.readEnsureRequest(d)
	if errors.As(err, &refused) {
		// A request the subscribe refuses before reading the cluster asks for none, since its subscribe was refused already,
		// but an ingress load balancer that stays empty for it still says so.
		p.IngressTrust = func(context.Context) (string, error) { return refusalLeft(refused), nil }
		wait, err = p.IngressWait(ctx, st)
		return "", false, wait, err
	}
	if err != nil || repo.State == clusterrepo.Unknown {
		return "", false, "", nil
	}
	// The observe's own access holds the listing of main the read-back took, and its runners the room it read.
	req.gh, req.runners = repo.gh, p.Runners
	c := convergence{plane: awaitingWorker(req.plane(ctx, k.cfg.CloudAPI(req.token)), st), state: st, req: req, repo: repo.Read}
	network, ok := st.Network()
	if err := c.refusal(ctx); errors.Is(err, robot.ErrRateLimited) {
		return "", false, "", err
	} else if errors.As(err, &refused) {
		return refusalLeft(refused), true, "", nil
	} else if err == nil && len(spares) > 0 {
		return takesStep(spares[0]), false, "", nil
	} else if !ok || !c.repo.Exists {
		return "the next subscribe creates the cluster's missing network or repository", false, "", nil
	} else if err != nil {
		return "", false, "", err
	}
	// As ensure does, a refused or waiting carriage leaves the plane's next step to run before it.
	due, left, err := c.carriageLeft(ctx)
	var carried *handler.Refused
	if err = refusal(err); !errors.As(err, &carried) && (err != nil || left != "") {
		return left, false, "", err
	}
	if c.plane.WorkerImageApplied, err = c.workerImageApplied(ctx); err != nil {
		return "", false, "", err
	}
	c.plane.IngressTrust = c.ingressTrust
	s, ok, err := c.nextStep(ctx, network)
	switch {
	case errors.As(err, &refused):
		return refusalLeft(refused), true, due.wait, nil
	case err != nil:
		return "", false, "", err
	case ok:
		return takesStep(s), false, due.wait, nil
	case carried != nil:
		return refusalLeft(carried), true, "", nil
	case due.wait != "":
		return "", false, due.wait, nil
	}
	// As ensure does, the worker image is built only once the rollout has settled.
	r, left, refuses, err := c.rolloutLeft(ctx, due, network)
	if err != nil || left != "" {
		return left, refuses, "", err
	}
	left, refuses, wait, err = c.workerImageLeft(ctx, due, r.settled())
	if err != nil || left != "" || wait != "" {
		return left, refuses, wait, err
	}
	wait, err = c.plane.IngressWait(ctx, st)
	return "", false, wait, err
}

func (c convergence) rolloutLeft(ctx context.Context, due carriage, network controlplane.Network) (nodeRollout, string, bool, error) {
	r, err := c.rolloutDue(ctx, due, network)
	var refused *handler.Refused
	if err = refusal(err); errors.As(err, &refused) {
		return nodeRollout{}, refusalLeft(refused), true, nil
	} else if err != nil {
		return nodeRollout{}, "", false, err
	}
	for _, content := range r.changes {
		if content != nil {
			return r, "the next subscribe commits the release's machine configuration rollout to " + c.req.gh.Repo.FullName(), false, nil
		}
	}
	if r.rerun {
		return r, "the next subscribe takes out of " + c.req.gh.Repo.FullName() + " a machine configuration rollout whose Job completed without reaching a node, so it runs again", false, nil
	}
	if len(r.changes) > 0 {
		return r, "the next subscribe takes out of " + c.req.gh.Repo.FullName() + " a machine configuration rollout no node waits on", false, nil
	}
	return r, "", false, nil
}

func refusalLeft(r *handler.Refused) string {
	return "the next subscribe refuses with " + r.Class + ": " + r.Detail
}

// carriageLeft names each file the next subscribe writes or removes, as ensure carries the release before the plane's
// next step, and none while every change it would carry waits on a node report.
func (c convergence) carriageLeft(ctx context.Context) (carriage, string, error) {
	due, err := c.releaseDue(ctx)
	landing := due.landing()
	if err != nil || len(landing) == 0 {
		return due, "", err
	}
	return due, due.left(landing, c.req.gh.Repo.FullName()), nil
}

// enrolment gives a cluster not yet present the values a node's enrolment is judged against, once the gateway carries
// its digest and the marked repository exists, so the platform holds them before any node can report.
func enrolment(st controlplane.State, repo repoObservation) (map[string]string, string) {
	digest, gap := st.EnrolmentDigest()
	if digest == "" || repo.State != clusterrepo.Present {
		return nil, gap
	}
	return map[string]string{"enrolmentTokenSha256": digest, "clusterRepoUrl": repo.URL}, ""
}

type repoObservation struct {
	clusterrepo.Observation
	gh *githubAccess
}

// observeRepo leaves the repository unknown, with no GitHub call, when the request cannot name it or reach GitHub.
func (k *Cluster) observeRepo(ctx context.Context, d contract.Desired) (repoObservation, error) {
	obs, err := clusterrepo.Observe(ctx, d, k.dialRepository)
	repo := repoObservation{Observation: obs}
	if obs.Access != nil {
		repo.gh = &githubAccess{Access: obs.Access, k: k}
	}
	return repo, err
}
