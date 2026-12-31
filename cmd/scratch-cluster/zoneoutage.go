package main

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/callhold"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

const (
	outageStateFile = "zone-outage-off.json"
	builtFile       = "built-commits.json"
	defaultRoute    = "0.0.0.0/0"
	// entrancesEvery is how many reads pass between two looks for a new entrance, since each look spends a call of the
	// account's rate limit.
	entrancesEvery = 30
	// silentReads is how many reads in a row go unanswered at an outage's end before the page or the API counts as gone.
	silentReads = 3
	// newerCluster is the class of the refusal an older kit gives a cluster that holds more than it knows.
	newerCluster = "ambiguous-cluster"
	everyOutage  = "the outage of each location, of each control-plane node and of " + apiBalancer
)

// outageTimes are the check's rhythm and its limits.
type outageTimes struct {
	every, readLimit, slow time.Duration
	// outgoing is the pause between two calls of a pod to the outside.
	outgoing                  time.Duration
	retry                     time.Duration
	firstAnswer               time.Duration
	entranceOff, apiOff       time.Duration
	outageAtLeast, outageMost time.Duration
	recoverMost, settleMost   time.Duration
	// silence is how long the platform waits for a node report before it sends a health check, and repairMost how much
	// longer the outbound route may take to lead off a lost gateway.
	silence, repairMost time.Duration
	// keeperMost is how long a route keeper inside the cluster may take to lead the outbound route off a lost gateway.
	keeperMost time.Duration
	// routeOutageMost bounds the outage of the location whose gateway holds the outbound route.
	routeOutageMost time.Duration
}

var scratchOutageTimes = outageTimes{
	every: time.Second, readLimit: 10 * time.Second, slow: 2 * time.Second, outgoing: 200 * time.Millisecond,
	retry: time.Second, firstAnswer: 5 * time.Minute,
	entranceOff: 2 * time.Minute, apiOff: 10 * time.Minute,
	// Kubernetes moves a lost node's pods after 5 minutes by default, so an outage lasts long enough to read the move.
	outageAtLeast: 3 * time.Minute, outageMost: 12 * time.Minute,
	recoverMost: 30 * time.Minute, settleMost: 10 * time.Minute,
	silence: 3 * report.Interval, repairMost: 5 * time.Minute, keeperMost: 3 * time.Minute, routeOutageMost: 30 * time.Minute,
}

// checkOutageFlags refuses the combinations of the three outage flags no run can take.
func checkOutageFlags(in inputs) []string {
	var refusals []string
	asked := outageRunArgs(in)
	if len(asked) > 1 {
		refusals = append(refusals, "-update-readings reads an Update, -zone-outage-check an Update and the loss of each location, "+
			"and -way-back-check the way back, so a run takes one of them")
	}
	if len(asked) > 0 && !in.everyLocation {
		refusals = append(refusals, "-update-readings, -zone-outage-check and -way-back-check need a worker in each location, "+
			"so they take -every-location beside them")
	}
	return append(refusals, checkReplaceFlag(in)...)
}

func outageRunArgs(in inputs) []string {
	var args []string
	if in.updateReadings {
		args = append(args, "-update-readings")
	}
	if in.zoneOutage {
		args = append(args, "-zone-outage-check")
	}
	if in.wayBack {
		args = append(args, "-way-back-check")
	}
	return args
}

// builtCommits are the commit the run's cluster last stood at and the one a run last began to build on it.
type builtCommits struct {
	Stands string `json:"stands"`
	Began  string `json:"began"`
}

// noUpdateTo says why a run to commit is no whole Update, and is empty when it is one.
func (b builtCommits) noUpdateTo(commit string) string {
	switch {
	case b.Stands == "":
		return "no earlier run left a standing cluster to update"
	case b.Stands == commit:
		return "the cluster already stands at " + commit
	case b.Began == commit:
		return "an earlier run already began this Update, so its first part went unread"
	}
	return ""
}

// beginUpdate begins the reads outage asks for and then records that the run builds commit, so a run stopped for want of a
// reading leaves the whole Update to the next one.
func beginUpdate(ctx context.Context, dir, commit string, outage *zoneOutage) error {
	file := filepath.Join(dir, builtFile)
	before, err := readJSON[builtCommits](file)
	if err != nil {
		return err
	}
	if err := outage.start(ctx, before); err != nil {
		return err
	}
	return writeJSON(file, builtCommits{Stands: before.Stands, Began: commit})
}

func standsAt(dir, commit string) error {
	return writeJSON(filepath.Join(dir, builtFile), builtCommits{Stands: commit, Began: commit})
}

// outageResults prints each reading as it comes and keeps those that fail the run.
type outageResults struct {
	mu       sync.Mutex
	say      func(string, ...any)
	problems []string
}

func (r *outageResults) reading(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.say(format, args...)
}

func (r *outageResults) failed(format string, args ...any) {
	r.keep("FAILED: ", fmt.Sprintf(format, args...))
}

func (r *outageResults) notTaken(what, why string) {
	r.keep("NOT TAKEN: ", what+": "+why)
}

func (r *outageResults) keep(mark, problem string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.say("%s", mark+problem)
	r.problems = append(r.problems, mark+problem)
}

func (r *outageResults) err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.problems) == 0 {
		return nil
	}
	return fmt.Errorf("the outage readings hold %d problems:\n  %s", len(r.problems), strings.Join(r.problems, "\n  "))
}

// zoneOutage reads what a cluster's visitors and its own pods notice of an Update, of a lost entrance and of a lost
// location; a nil one belongs to a run that asked for none of it.
type zoneOutage struct {
	in   inputs
	hc   *hcloud.Client
	gh   gitHub
	open func(context.Context) (*access, error)
	// openNode reads the API at one control-plane node's address, past the API load balancer.
	openNode func(ctx context.Context, address string) (*access, error)
	dial     func(ctx context.Context, network, address string) (net.Conn, error)
	// publicRoots verify Harbor's own certificate; nil takes the workstation's.
	publicRoots *x509.CertPool
	times       outageTimes
	dir         string
	results     outageResults

	a       *access
	page    pageCertificate
	watched *watch
	boots   map[string]string
	// pull takes one image from Harbor as a visitor of the first entrance; nil on a run without Harbor.
	pull func(context.Context) error
	// began is set once the reads of an Update run, so a run that failed before them never reads as a way back.
	began                    bool
	updateBegan, updateEnded time.Time
	// replacing is nil on a run that replaces no Cloud worker.
	replacing *replacing
	// others are the project's servers that are not the run's, as the run found them; nil until it listed them.
	others map[int64]otherServer
}

func newZoneOutage(in inputs, hc *hcloud.Client, dir string) *zoneOutage {
	if len(outageRunArgs(in)) == 0 {
		return nil
	}
	return &zoneOutage{in: in, hc: hc, gh: newGitHub(in), dir: dir, times: scratchOutageTimes, results: outageResults{say: say},
		open:     func(ctx context.Context) (*access, error) { return openAccess(ctx, in) },
		openNode: func(ctx context.Context, address string) (*access, error) { return openNodeAccess(ctx, in, address) },
		dial:     (&net.Dialer{}).DialContext}
}

func utc(at time.Time) string { return at.UTC().Format("15:04:05") + " UTC" }

func utcTenths(at time.Time) string { return at.UTC().Format("15:04:05.0") + " UTC" }

func seconds(d time.Duration) string { return fmt.Sprintf("%.1fs", d.Seconds()) }

// resume switches on what a killed run left off, before anything reads or waits for the cluster, and then notes the
// project's other servers.
func (z *zoneOutage) resume(ctx context.Context) (err error) {
	if z == nil {
		return nil
	}
	if err := z.switchOn(ctx); err != nil {
		return fmt.Errorf("switching on what an earlier outage left off: %w", err)
	}
	z.others, err = z.otherServers(ctx)
	return err
}

func cannotRead(why string) error {
	return errors.New("the run stopped before its first call to the kit, since it cannot take the reads during a whole Update: " + why)
}

// start begins the reads of an Update before the kit's first call, and fails when one of them cannot be taken. A worker's
// replacement that an earlier run began goes on without them, since the cluster stands short of the worker until it ends.
func (z *zoneOutage) start(ctx context.Context, built builtCommits) error {
	if z == nil {
		return nil
	}
	if err := z.openReplacement(ctx, built); err != nil {
		return err
	}
	err := z.startReads(ctx, built)
	if err != nil && z.replacing != nil && z.replacing.underWay {
		z.results.notTaken("the reads while "+z.in.replace+" is replaced", err.Error())
		err = nil
	}
	if err == nil && z.replacing != nil && z.a != nil {
		z.followReplacement(ctx)
	}
	return err
}

func (z *zoneOutage) startReads(ctx context.Context, built builtCommits) error {
	why := built.noUpdateTo(z.in.commit)
	stands := built.Stands == z.in.commit
	switch {
	case why == "":
	case stands && z.in.zoneOutage:
		z.results.reading("no Update to read, since %s, so the run takes the outages alone", why)
		return nil
	case stands && z.in.updateReadings:
		z.results.reading("%s, so what follows is what this run's settings change", why)
	default:
		return cannotRead(why + ". A run without -update-readings, -zone-outage-check and -way-back-check builds the cluster to its end")
	}
	a, err := z.open(ctx)
	if err != nil {
		return err
	}
	z.a = z.fresh(a)
	z.a.tunnel = a.tunnel
	if err := z.putPage(ctx); err != nil {
		return err
	}
	if z.in.wayBack {
		if err := z.deleteAddedEntrances(ctx); err != nil {
			return err
		}
	}
	if z.boots, err = z.bootIDs(ctx); err != nil {
		return err
	}
	if z.in.harbor {
		if z.pull, err = z.harborPull(ctx); err != nil {
			return cannotRead(err.Error())
		}
		if err := z.pull(ctx); err != nil {
			return cannotRead("Harbor served no image: " + err.Error())
		}
	}
	z.watched = z.startWatch(ctx)
	silent := z.watched.awaitAnswered(ctx, time.Time{}, z.times.firstAnswer)
	if silent == "" {
		silent = z.awaitOutgoingCalls(ctx)
	}
	if silent != "" {
		z.watched.stop()
		z.watched = nil
		return cannotRead(silent)
	}
	// A reader logs the millisecond each call began in.
	z.began, z.updateBegan = true, time.Now().Truncate(time.Millisecond)
	z.results.reading("reading the page and the API every %s and the outside from a pod in each location every %s from %s, while the cluster goes from %s to %s",
		z.times.every, z.times.outgoing, utc(z.updateBegan), built.Stands, z.in.commit)
	return nil
}

// updated ends the reads of the Update and judges them: a failed page read fails the run, a slow one is printed.
func (z *zoneOutage) updated(ctx context.Context) {
	if z == nil {
		return
	}
	if z.updateEnded.IsZero() {
		z.updateEnded = time.Now()
	}
	z.stopFollowing()
	if z.watched != nil {
		z.watched.stop()
		z.pull = nil
		z.sayBoots(ctx)
		for _, what := range z.watched.names() {
			lines, unanswered := describeReads(what, sinceFirstAnswer(z.watched.of(what, time.Time{})), z.times.slow)
			for _, line := range lines {
				z.results.reading("during the Update, %s", line)
			}
			if unanswered > 0 && strings.HasPrefix(what, pageReads) && !z.in.wayBack {
				z.results.failed("%d reads of %s went unanswered during the Update", unanswered, what)
			}
		}
		z.watched = nil
		z.readOutgoingCalls(ctx)
		z.readKeepers(ctx)
	}
	if z.a != nil {
		z.a.close()
		z.a = nil
	}
}

// end folds the readings into the run's result. On the way back, the older kit's refusal of the newer cluster is a
// reading too, and every other error fails the run.
func (z *zoneOutage) end(ctx context.Context, result error) error {
	if z == nil {
		return result
	}
	z.updated(ctx)
	z.compareOthers(ctx)
	if z.in.wayBack && z.began {
		var refused *handler.Refused
		switch {
		case result == nil:
			z.results.reading("the way back ended with the cluster standing at %s", z.in.commit)
		case errors.As(result, &refused) && refused.Class == newerCluster:
			z.results.reading("the way back ended with the older kit's refusal: %v", result)
			result = nil
		}
	}
	return errors.Join(result, z.results.err(), z.closeReplacement(ctx))
}

// check takes one entrance out and puts it back, then the API load balancer, each control-plane node and each location in
// turn, on a cluster that stands.
func (z *zoneOutage) check(ctx context.Context, a *access, stood bool, kit kitCalls) {
	if z == nil || !z.in.zoneOutage {
		return
	}
	if !stood {
		z.results.notTaken(everyOutage, "the cluster did not stand")
		return
	}
	z.a = z.fresh(a)
	defer func() { z.a = nil }()
	if err := z.putPage(ctx); err != nil {
		z.results.notTaken(everyOutage, err.Error())
		return
	}
	// After an Update the readers change to the new release's image, one node after another.
	if silent := z.awaitOutgoingCalls(ctx); silent != "" {
		z.results.notTaken("what the pods read before the first loss", silent)
	}
	z.awaitSettled(ctx)
	z.readSpread(ctx, "after the Update", true)
	z.readGatewayPorts(ctx, "gateway-port-"+newMark(), controlplane.GatewayLocation, "", "after the Update")
	if !z.measureEntrance(ctx) {
		z.results.notTaken(everyOutage, "the check stopped, since the web entrance it took out is not on again")
		return
	}
	steps, err := z.losses(ctx)
	if err != nil {
		z.results.notTaken(everyOutage, err.Error())
		return
	}
	for i, step := range steps {
		if !z.measureOutage(ctx, step, kit) {
			for _, left := range steps[i+1:] {
				z.results.notTaken("the outage of "+left.name, "the check stopped at "+step.name+", which did not end with a whole cluster")
			}
			return
		}
	}
}

// newMark ends the name of each object one reading makes, so no reading passes on an earlier one's.
func newMark() string { return strconv.FormatInt(time.Now().UnixNano(), 36) }

// entrance is one ingress load balancer of the run's cluster, with what a visitor knows it by.
type entrance struct {
	id           int64
	location     string
	address      netip.Addr
	address6     string
	names        string
	publicSideOn bool
}

func (e entrance) known() string {
	address := "no address"
	if e.address.IsValid() {
		address = e.address.String()
	}
	return address + ", " + e.address6 + " and " + e.names
}

func (z *zoneOutage) entrances(ctx context.Context) ([]entrance, error) {
	selector := clusterSelector(z.in) + "," + controlplane.KeyRole + "=" + string(controlplane.RoleIngress)
	balancers, err := z.hc.LoadBalancer.AllWithOpts(ctx, hcloud.LoadBalancerListOpts{ListOpts: hcloud.ListOpts{LabelSelector: selector}})
	if err != nil {
		return nil, fmt.Errorf("reading the cluster's web entrances: %w", err)
	}
	var found []entrance
	for _, lb := range balancers {
		if lb.Location == nil || !z.in.label.ownsHetznerResource(lb.Labels) {
			continue
		}
		address, _ := netip.AddrFromSlice(lb.PublicNet.IPv4.IP)
		found = append(found, entrance{id: lb.ID, location: lb.Location.Name, address: address.Unmap(),
			address6: lb.PublicNet.IPv6.IP.String(), publicSideOn: lb.PublicNet.Enabled,
			names: strings.TrimSpace("the reverse names " + lb.PublicNet.IPv4.DNSPtr + " " + lb.PublicNet.IPv6.DNSPtr)})
	}
	slices.SortFunc(found, func(a, b entrance) int { return strings.Compare(a.location, b.location) })
	return found, nil
}

// deleteAddedEntrances deletes the entrances outside the gateways' first location, which the older commit never made.
func (z *zoneOutage) deleteAddedEntrances(ctx context.Context) error {
	found, err := z.entrances(ctx)
	if err != nil {
		return err
	}
	var deleted []string
	for _, e := range found {
		if e.location == controlplane.GatewayLocation {
			continue
		}
		if _, err := z.hc.LoadBalancer.Delete(ctx, &hcloud.LoadBalancer{ID: e.id}); err != nil {
			return fmt.Errorf("deleting the web entrance in %s: %w", e.location, err)
		}
		deleted = append(deleted, e.location)
	}
	if len(deleted) == 0 {
		z.results.notTaken("the way back with the added entrances deleted", "the cluster has none")
		return nil
	}
	z.results.reading("deleted the web entrances in %s", strings.Join(deleted, " and "))
	return nil
}

// switchedOff is what the check switched off, kept on disk so a later run switches on what a killed one left off.
type switchedOff struct {
	Location  string        `json:"location"`
	Servers   []int64       `json:"servers"`
	Entrances []int64       `json:"entrances"`
	API       *networkPlace `json:"api,omitempty"`
}

func (o switchedOff) nothing() bool { return len(o.Servers)+len(o.Entrances) == 0 && o.API == nil }

func (o switchedOff) String() string {
	parts := []string{fmt.Sprintf("%d servers", len(o.Servers)), fmt.Sprintf("%d web entrances", len(o.Entrances))}
	if o.API != nil {
		parts = append(parts, apiBalancer)
	}
	return strings.Join(parts, ", ")
}

func (z *zoneOutage) offFile() string { return filepath.Join(z.dir, outageStateFile) }

// partsIn are the run's cluster servers, entrances and API load balancer in location; the jump host and the stand-in
// carry the run's own label instead of the cluster's, and the readings go through them.
func (z *zoneOutage) partsIn(ctx context.Context, location string) (switchedOff, []*hcloud.Server, error) {
	off := switchedOff{Location: location}
	servers, err := z.hc.Server.AllWithOpts(ctx, hcloud.ServerListOpts{ListOpts: hcloud.ListOpts{LabelSelector: clusterSelector(z.in)}})
	if err != nil {
		return off, nil, fmt.Errorf("reading the cluster's servers: %w", err)
	}
	servers = slices.DeleteFunc(servers, func(s *hcloud.Server) bool {
		_, runsReadings := s.Labels[loopLabel]
		return runsReadings || !z.in.label.ownsHetznerResource(s.Labels) || s.Location == nil || s.Location.Name != location
	})
	for _, s := range servers {
		off.Servers = append(off.Servers, s.ID)
	}
	found, err := z.entrances(ctx)
	if err != nil {
		return off, nil, err
	}
	for _, e := range found {
		if e.location == location {
			off.Entrances = append(off.Entrances, e.id)
		}
	}
	api, stands, err := z.apiPlace(ctx)
	if stands == location {
		off.API = api
	}
	return off, servers, err
}

// switchOff refuses while the state file still names something, since writing over it would lose the one record of it.
func (z *zoneOutage) switchOff(ctx context.Context, off switchedOff) error {
	held, err := readJSON[switchedOff](z.offFile())
	if err != nil {
		return err
	}
	if !held.nothing() {
		return fmt.Errorf("%s still names what an earlier outage left off", z.offFile())
	}
	if err := writeJSON(z.offFile(), off); err != nil {
		return err
	}
	var actions []*hcloud.Action
	if off.API != nil {
		action, err := z.detach(ctx, off.API)
		if err != nil {
			return fmt.Errorf("taking %s off the network: %w", apiBalancer, err)
		}
		actions = append(actions, action)
	}
	for _, id := range off.Entrances {
		action, _, err := z.hc.LoadBalancer.DisablePublicInterface(ctx, &hcloud.LoadBalancer{ID: id})
		if err != nil {
			return fmt.Errorf("switching off the public side of the load balancer %d: %w", id, err)
		}
		actions = append(actions, action)
	}
	for _, id := range off.Servers {
		action, _, err := z.hc.Server.Poweroff(ctx, &hcloud.Server{ID: id})
		if err != nil {
			return fmt.Errorf("switching off the server %d: %w", id, err)
		}
		actions = append(actions, action)
	}
	return z.hc.Action.WaitFor(ctx, actions...)
}

// offPart is one thing the check switched off, with the read that tells whether it needs switching on and the call that
// does it.
type offPart struct {
	what  string
	isOff func(context.Context) (bool, error)
	on    func(context.Context) (*hcloud.Action, error)
}

func (z *zoneOutage) offParts(off switchedOff) []offPart {
	var parts []offPart
	if off.API != nil {
		parts = append(parts, offPart{"the network of " + apiBalancer, func(ctx context.Context) (bool, error) {
			lb, err := z.settledBalancer(ctx, off.API.Balancer)
			return lb != nil && !slices.ContainsFunc(lb.PrivateNet, func(on hcloud.LoadBalancerPrivateNet) bool {
				return on.Network != nil && on.Network.ID == off.API.Network
			}), err
		}, func(ctx context.Context) (*hcloud.Action, error) { return z.attach(ctx, off.API) }})
		// Hetzner takes such a target only once the balancer is on its network, which the part above comes first for.
		for _, selector := range off.API.Selectors {
			parts = append(parts, offPart{"the servers " + apiBalancer + " finds by " + selector, func(ctx context.Context) (bool, error) {
				lb, err := z.settledBalancer(ctx, off.API.Balancer)
				return lb != nil && !slices.Contains(privateSelectors(lb), selector), err
			}, func(ctx context.Context) (*hcloud.Action, error) {
				action, _, err := z.hc.LoadBalancer.AddLabelSelectorTarget(ctx, &hcloud.LoadBalancer{ID: off.API.Balancer},
					hcloud.LoadBalancerAddLabelSelectorTargetOpts{Selector: selector, UsePrivateIP: hcloud.Ptr(true)})
				return action, err
			}})
		}
	}
	for _, id := range off.Servers {
		parts = append(parts, offPart{fmt.Sprintf("the server %d", id), func(ctx context.Context) (bool, error) {
			server, err := z.settledServer(ctx, id)
			return server != nil && server.Status != hcloud.ServerStatusRunning, err
		}, func(ctx context.Context) (*hcloud.Action, error) {
			action, _, err := z.hc.Server.Poweron(ctx, &hcloud.Server{ID: id})
			return action, err
		}})
	}
	for _, id := range off.Entrances {
		parts = append(parts, offPart{fmt.Sprintf("the public side of the load balancer %d", id), func(ctx context.Context) (bool, error) {
			lb, err := z.settledBalancer(ctx, id)
			return lb != nil && !lb.PublicNet.Enabled, err
		}, func(ctx context.Context) (*hcloud.Action, error) {
			action, _, err := z.hc.LoadBalancer.EnablePublicInterface(ctx, &hcloud.LoadBalancer{ID: id})
			return action, err
		}})
	}
	return parts
}

// stillRunning asks for the actions a part must end first, since one being switched off reads on until its action ends.
var stillRunning = hcloud.ActionListOpts{Status: []hcloud.ActionStatus{hcloud.ActionStatusRunning}}

// settledServer reads the server once no action runs on it, and is nil when Hetzner no longer holds it.
func (z *zoneOutage) settledServer(ctx context.Context, id int64) (*hcloud.Server, error) {
	running, err := z.hc.Server.Action.AllFor(ctx, &hcloud.Server{ID: id}, stillRunning)
	if err == nil {
		err = z.hc.Action.WaitFor(ctx, running...)
	}
	if err != nil {
		return nil, err
	}
	server, _, err := z.hc.Server.GetByID(ctx, id)
	return server, err
}

// settledBalancer reads the load balancer once no action runs on it, and is nil when Hetzner no longer holds it.
func (z *zoneOutage) settledBalancer(ctx context.Context, id int64) (*hcloud.LoadBalancer, error) {
	running, err := z.hc.LoadBalancer.Action.AllFor(ctx, &hcloud.LoadBalancer{ID: id}, stillRunning)
	if err == nil {
		err = z.hc.Action.WaitFor(ctx, running...)
	}
	if err != nil {
		return nil, err
	}
	lb, _, err := z.hc.LoadBalancer.GetByID(ctx, id)
	return lb, err
}

// tryOn asks for every part that is off at once and returns those that did not come on, with why. One that Hetzner no
// longer holds has nothing to switch on.
func (z *zoneOutage) tryOn(ctx context.Context, parts []offPart) ([]offPart, error) {
	actions, errs := make([]*hcloud.Action, len(parts)), make([]error, len(parts))
	for i, part := range parts {
		off, err := part.isOff(ctx)
		if off && err == nil {
			actions[i], err = part.on(ctx)
		}
		errs[i] = err
	}
	var left []offPart
	var failures []error
	for i, part := range parts {
		err := errs[i]
		if err == nil && actions[i] != nil {
			err = z.hc.Action.WaitFor(ctx, actions[i])
		}
		if err != nil && !hcloud.IsError(err, hcloud.ErrorCodeNotFound) {
			left = append(left, part)
			failures = append(failures, fmt.Errorf("switching on %s: %w", part.what, err))
		}
	}
	return left, errors.Join(failures...)
}

// switchOn switches on all the state file names, trying again what fails until recoverMost has passed, and works on
// through an interrupt, since a run must not leave a cluster half off. The file stays while one part is not on.
func (z *zoneOutage) switchOn(ctx context.Context) error {
	off, err := readJSON[switchedOff](z.offFile())
	if err != nil || off.nothing() {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), z.times.recoverMost)
	defer cancel()
	left := z.offParts(off)
	var last error
	for round := 0; ; round++ {
		var failed error
		if left, failed = z.tryOn(ctx, left); failed == nil {
			return os.Remove(z.offFile())
		}
		if last == nil || ctx.Err() == nil {
			last = failed
			z.results.reading("not everything is on again, so the check keeps trying for up to %s: %v", z.times.recoverMost, failed)
		}
		if ended := askAgain(ctx, callhold.Grow(z.times.retry, longestAsk, round)); ended != nil {
			return fmt.Errorf("not on after %s: %w", z.times.recoverMost, last)
		}
	}
}

// measureEntrance takes the public side of one added entrance away for a while, puts it back, and reports whether
// everything the check switched off is on again.
func (z *zoneOutage) measureEntrance(ctx context.Context) bool {
	const what = "one web entrance taken out"
	found, err := z.entrances(ctx)
	if err != nil {
		z.results.notTaken(what, err.Error())
		return true
	}
	i := slices.IndexFunc(found, func(e entrance) bool { return e.location != controlplane.GatewayLocation && e.publicSideOn })
	if i < 0 {
		z.results.notTaken(what, "the cluster has no web entrance outside "+controlplane.GatewayLocation)
		return true
	}
	taken := found[i]
	w := z.startWatch(ctx)
	defer w.stop()
	if silent := w.awaitAnswered(ctx, time.Time{}, z.times.firstAnswer); silent != "" {
		z.results.notTaken(what, "before it was taken out, "+silent)
		return true
	}
	offAt := time.Now()
	err = z.switchOff(ctx, switchedOff{Location: taken.location, Entrances: []int64{taken.id}})
	if err == nil {
		err = askAgain(ctx, z.times.entranceOff)
	}
	if err == nil {
		z.readKept(ctx, taken, "while it was off")
	}
	backAt := time.Now()
	if err := z.switchOn(ctx); err != nil {
		z.results.failed("switching the entrance in %s on again: %v", taken.location, err)
		return false
	}
	if err != nil {
		z.results.notTaken(what, err.Error())
		return true
	}
	for _, port := range entrancePorts {
		reads := w.of(port.through(taken.location), offAt)
		through, back := answeredBetween(reads, offAt, backAt), firstAnswerAfter(reads, backAt)
		if through.IsZero() {
			z.results.reading("no visitor got through the entrance in %s over %s once it was off", taken.location, port.scheme)
		} else {
			z.results.reading("the entrance in %s still let a visitor in over %s %s after it was switched off",
				taken.location, port.scheme, seconds(through.Sub(offAt)))
		}
		if back.IsZero() {
			back = w.awaitAnswer(ctx, port.through(taken.location), backAt, z.times.firstAnswer)
		}
		if back.IsZero() {
			z.results.failed("the entrance in %s did not answer over %s within %s of being switched on again",
				taken.location, port.scheme, z.times.firstAnswer)
			continue
		}
		z.results.reading("the entrance in %s answered over %s %s after it was switched on again", taken.location, port.scheme,
			seconds(back.Sub(backAt)))
	}
	z.readKept(ctx, taken, "once it was on again")
	return true
}

// readKept fails the run on an entrance that no longer holds what visitors know it by, since an Update publishes the
// address Hetzner reads back, also while the public side is off.
func (z *zoneOutage) readKept(ctx context.Context, taken entrance, when string) {
	found, err := z.entrances(ctx)
	i := slices.IndexFunc(found, func(e entrance) bool { return e.id == taken.id })
	switch {
	case err != nil:
		z.results.notTaken("the address of the entrance in "+taken.location+" "+when, err.Error())
	case i < 0:
		z.results.failed("the entrance in %s was gone %s", taken.location, when)
	case found[i].known() != taken.known():
		z.results.failed("the entrance in %s had %s and %s reads %s", taken.location, taken.known(), when, found[i].known())
	default:
		z.results.reading("the entrance in %s kept %s %s", taken.location, taken.known(), when)
	}
}

// measureOutage switches off what l names, reads what goes on without it, switches it on again, and reports whether the
// cluster became whole.
func (z *zoneOutage) measureOutage(ctx context.Context, l loss, kit kitCalls) bool {
	what := "the outage of " + l.name
	refused := func(err error) bool {
		z.results.notTaken(what, err.Error())
		return false
	}
	if !l.alone() && len(l.off.Servers) == 0 {
		return refused(errors.New("the run has no server there"))
	}
	before, err := z.readParts(ctx)
	if err != nil {
		return refused(err)
	}
	remaining := before.zonesKept(l)
	if len(remaining) == 0 {
		return refused(errors.New("the cluster has no node anywhere else"))
	}
	var route netip.Addr
	var certificate string
	if !l.alone() {
		if route, err = z.routeGateway(ctx); err != nil {
			return refused(err)
		}
		if certificate, err = z.sealingCertificate(ctx); err != nil {
			return refused(err)
		}
	}
	w := z.startWatch(ctx)
	defer w.stop()
	if silent := w.awaitAnswered(ctx, time.Time{}, z.times.firstAnswer); silent != "" {
		return refused(errors.New("before it began, " + silent))
	}
	goBack := func() {}
	if l.off.API != nil {
		back, err := z.goAround(ctx, l, w)
		switch {
		case err == nil:
			goBack = back
		case l.alone():
			z.results.notTaken(what, err.Error())
			return true
		default:
			z.results.notTaken(apiBalancer+" off during "+what, err.Error())
			l.off.API = nil
		}
	}

	o := outage{z: z, loss: l, location: l.name, remaining: remaining, before: before, certificate: certificate,
		route: route, routeGone: gatewayAmong(l.servers, route), began: time.Now(), mark: newMark()}
	z.results.reading("switching off %s at %s: %s", l.name, utc(o.began), l.off)
	err = z.switchOff(ctx, l.off)
	if err == nil {
		o.read(ctx, w, kit)
		if !l.alone() {
			z.readSpread(ctx, "while "+l.name+" is off", false)
			o.readRedis(ctx)
		}
		o.readNodes(ctx)
		o.readVisitors(w)
		o.readFromPods(ctx)
	} else {
		z.results.notTaken(what, err.Error())
	}

	backAt := time.Now()
	z.results.reading("switching %s on again at %s", l.name, utc(backAt))
	err = z.switchOn(ctx)
	goBack()
	if err != nil {
		z.results.failed("switching %s on again: %v", l.name, err)
		return false
	}
	// A read that began before goBack may have passed the API load balancer by.
	throughAll := time.Now()
	if err := z.awaitWhole(ctx, before, kit.observe); err != nil {
		z.results.failed("the cluster did not become whole again after the outage of %s: %v", l.name, err)
		return false
	}
	if silent := w.awaitAnswered(ctx, throughAll, z.times.firstAnswer); silent != "" {
		z.results.failed("after the outage of %s, %s", l.name, silent)
		return false
	}
	z.results.reading("the cluster was whole again %s after %s was switched on", seconds(time.Since(backAt)), l.name)
	if o.routeGone {
		o.readOutboundGone(ctx)
	}
	z.awaitSettled(ctx)
	if !l.alone() {
		z.readSpread(ctx, "after "+l.name+" came back", false)
	}
	return true
}

// awaitWhole waits until every node that stood before is Ready and the kit reads the cluster present.
func (z *zoneOutage) awaitWhole(ctx context.Context, before clusterParts, observe func(context.Context) (contract.Observation, error)) error {
	ctx, cancel := context.WithTimeout(ctx, z.times.recoverMost)
	defer cancel()
	ready := map[string]bool{}
	missing := func() []string {
		var names []string
		for name := range before.zones {
			if !ready[name] {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		return names
	}
	if err := z.follow(ctx, "/api/v1/nodes", func(n kubeObject) bool {
		ready[n.Metadata.Name] = n.ready()
		return len(missing()) == 0
	}); err != nil {
		return fmt.Errorf("the nodes %s are not Ready: %w", strings.Join(missing(), ", "), err)
	}
	return z.awaitPresent(ctx, observe, func(ctx context.Context) <-chan time.Time { return followReports(ctx, z.in, z.results.reading) })
}

// awaitPresent asks the kit until it reads the cluster present, again at each node report that reports hands over and
// otherwise on the timer of a build, and prints what the kit answers each time that changes.
func (z *zoneOutage) awaitPresent(ctx context.Context, observe func(context.Context) (contract.Observation, error), reports func(context.Context) <-chan time.Time) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ready := time.Now()
	var last string
	var news <-chan time.Time
	for unanswered := 0; ; unanswered++ {
		// The ask about to start reads any report received before it.
		forgetReport(news)
		obs, err := observe(ctx)
		answer := fmt.Sprintf("the kit reads the cluster %s: %s", obs.State, obs.StatusDetail)
		switch {
		case err != nil:
			answer = "the kit cannot read the cluster: " + err.Error()
		case obs.State == contract.Present:
			answer = "the kit reads the cluster present"
		}
		if answer != last {
			last = answer
			z.results.reading("%s after every node was Ready, %s", seconds(time.Since(ready)), answer)
		}
		if err == nil && obs.State == contract.Present {
			return nil
		}
		if news == nil {
			news = reports(ctx)
		}
		if err := askAgainOnReport(ctx, askDelay(nil, false, unanswered, 0), news, z.results.reading); err != nil {
			return fmt.Errorf("at the last answer, %s: %w", last, err)
		}
	}
}

// routeGateway is the address the cluster's outbound route leads through, and the zero address when it has none.
func (z *zoneOutage) routeGateway(ctx context.Context) (netip.Addr, error) {
	networks, err := z.hc.Network.AllWithOpts(ctx, hcloud.NetworkListOpts{ListOpts: hcloud.ListOpts{LabelSelector: clusterSelector(z.in)}})
	if err != nil {
		return netip.Addr{}, fmt.Errorf("reading the cluster's outbound route: %w", err)
	}
	for _, network := range networks {
		if gateway, found := defaultRouteOf(network); found {
			return gateway, nil
		}
	}
	return netip.Addr{}, nil
}

func defaultRouteOf(network *hcloud.Network) (gateway netip.Addr, found bool) {
	for _, route := range network.Routes {
		if route.Destination != nil && route.Destination.String() == defaultRoute {
			address, _ := netip.AddrFromSlice(route.Gateway)
			return address.Unmap(), true
		}
	}
	return netip.Addr{}, false
}

func gatewayAmong(servers []*hcloud.Server, gateway netip.Addr) bool {
	return slices.ContainsFunc(servers, func(s *hcloud.Server) bool {
		return slices.ContainsFunc(s.PrivateNet, func(n hcloud.ServerPrivateNet) bool {
			address, _ := netip.AddrFromSlice(n.IP)
			return address.IsValid() && address.Unmap() == gateway
		})
	})
}

// timedRead is one read of the page or the API; its problem is empty when it was answered.
type timedRead struct {
	at      time.Time
	took    time.Duration
	problem string
}

// journal keeps every read under what it read.
type journal struct {
	mu    sync.Mutex
	reads map[string][]timedRead
	grown chan struct{}
}

func newJournal() *journal {
	return &journal{reads: map[string][]timedRead{}, grown: make(chan struct{})}
}

func (j *journal) add(what string, read timedRead) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.reads[what] = append(j.reads[what], read)
	close(j.grown)
	j.grown = make(chan struct{})
}

func (j *journal) grew() <-chan struct{} {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.grown
}

func (j *journal) names() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	names := make([]string, 0, len(j.reads))
	for what := range j.reads {
		names = append(names, what)
	}
	slices.Sort(names)
	return names
}

// of are the reads of what that started at from or later, in the order they started, since a slow one ends after its
// successors.
func (j *journal) of(what string, from time.Time) []timedRead {
	j.mu.Lock()
	defer j.mu.Unlock()
	var found []timedRead
	for _, read := range j.reads[what] {
		if !read.at.Before(from) {
			found = append(found, read)
		}
	}
	slices.SortStableFunc(found, func(a, b timedRead) int { return a.at.Compare(b.at) })
	return found
}

// sinceFirstAnswer leaves out the reads of an entrance before it first answered, since no visitor is sent there yet.
func sinceFirstAnswer(reads []timedRead) []timedRead {
	first := slices.IndexFunc(reads, func(r timedRead) bool { return r.problem == "" })
	if first < 0 {
		return reads
	}
	return reads[first:]
}

// answeredBetween is when the last read answered between from and to started, and the zero time when none was.
func answeredBetween(reads []timedRead, from, to time.Time) time.Time {
	var last time.Time
	for _, r := range reads {
		if r.problem == "" && r.at.After(from) && r.at.Before(to) {
			last = r.at
		}
	}
	return last
}

func firstAnswerAfter(reads []timedRead, from time.Time) time.Time {
	for _, r := range reads {
		if r.problem == "" && !r.at.Before(from) {
			return r.at
		}
	}
	return time.Time{}
}

// silentAtEnd tells a reading that stayed gone from one short miss.
func silentAtEnd(reads []timedRead) bool {
	if len(reads) < silentReads {
		return true
	}
	return !slices.ContainsFunc(reads[len(reads)-silentReads:], func(r timedRead) bool { return r.problem == "" })
}

// describeReads is a line of totals, then a line for each span of failed reads, up to the next answered one, and for each
// slow answer; it also counts the failed reads.
func describeReads(what string, reads []timedRead, slow time.Duration) (lines []string, unanswered int) {
	if len(reads) == 0 {
		return []string{what + " was never read"}, 0
	}
	var spans []string
	slowest := time.Duration(0)
	for i := 0; i < len(reads); i++ {
		r := reads[i]
		if r.problem == "" {
			slowest = max(slowest, r.took)
			if r.took > slow {
				spans = append(spans, fmt.Sprintf("%s answered slowly at %s, after %s", what, utcTenths(r.at), seconds(r.took)))
			}
			continue
		}
		next := i
		for next < len(reads) && reads[next].problem != "" {
			next++
		}
		until, end := "and was still silent at the last read", reads[next-1].at
		if next < len(reads) {
			until, end = "until "+utcTenths(reads[next].at), reads[next].at
		}
		spans = append(spans, fmt.Sprintf("%s went unanswered from %s %s, for %s and %d reads: %s",
			what, utcTenths(r.at), until, seconds(end.Sub(r.at)), next-i, r.problem))
		unanswered += next - i
		i = next - 1
	}
	total := fmt.Sprintf("%s: %d reads, %d unanswered, the slowest answer after %s", what, len(reads), unanswered, seconds(slowest))
	return append([]string{total}, spans...), unanswered
}

type entrancePort struct {
	scheme string
	port   string
}

// pageReads starts the name of every read of the page from outside.
const pageReads = "the page "

const (
	apiReads    = "the API from outside"
	harborPulls = "an image pull from Harbor"
)

var entrancePorts = []entrancePort{{"http", "80"}, {"https", "443"}}

func (p entrancePort) through(location string) string {
	return pageReads + "over " + p.scheme + " through " + location
}

func (p entrancePort) toPodsThrough(location string) string {
	return pageReads + "at its pods' addresses over " + p.scheme + " through " + location
}

// watch reads the page both ways through every entrance over both ports, and the API, once a second until it is stopped.
type watch struct {
	*journal
	z       *zoneOutage
	cancel  context.CancelFunc
	stopped chan struct{}
	// api is the way each next read of the API takes.
	api atomic.Pointer[access]

	mu   sync.Mutex
	open map[int64]entrance
	// looked is false until the entrances were read once.
	looked bool
}

// startWatch never waits for a read before the next one, so a slow answer delays no other read.
func (z *zoneOutage) startWatch(ctx context.Context) *watch {
	ctx, cancel := context.WithCancel(ctx)
	w := &watch{journal: newJournal(), z: z, cancel: cancel, stopped: make(chan struct{}), open: map[int64]entrance{}}
	w.api.Store(z.a)
	go func() {
		defer close(w.stopped)
		var reads sync.WaitGroup
		defer reads.Wait()
		for tick := 0; ; tick++ {
			if tick%entrancesEvery == 0 {
				reads.Go(func() { w.lookForEntrances(ctx) })
			}
			for _, e := range w.entrances() {
				for _, port := range entrancePorts {
					reads.Go(func() { w.record(ctx, port.through(e.location), func() error { return z.readPage(ctx, e, port) }) })
					reads.Go(func() {
						w.record(ctx, port.toPodsThrough(e.location), func() error { return z.readPageAt(ctx, e, port, "/"+podPage) })
					})
				}
			}
			reads.Go(func() { w.record(ctx, apiReads, func() error { return w.api.Load().get(ctx, "/readyz", nil) }) })
			if z.pull != nil {
				reads.Go(func() { w.record(ctx, harborPulls, func() error { return z.pull(ctx) }) })
			}
			if askAgain(ctx, z.times.every) != nil {
				return
			}
		}
	}()
	return w
}

func (w *watch) stop() {
	w.cancel()
	<-w.stopped
}

// record leaves out a read the watch's own end cut short.
func (w *watch) record(ctx context.Context, what string, read func() error) {
	r := timedRead{at: time.Now()}
	err := read()
	r.took = time.Since(r.at)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		r.problem = err.Error()
	}
	w.add(what, r)
}

// lookForEntrances adds the entrances it finds and drops none, since visitors keep an address they were given.
func (w *watch) lookForEntrances(ctx context.Context) {
	found, err := w.z.entrances(ctx)
	if err != nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.looked = true
	for _, e := range found {
		if e.publicSideOn && e.address.IsValid() {
			w.open[e.id] = e
		}
	}
}

func (w *watch) entrances() []entrance {
	w.mu.Lock()
	defer w.mu.Unlock()
	open := make([]entrance, 0, len(w.open))
	for _, e := range w.open {
		open = append(open, e)
	}
	return open
}

// awaitAnswered waits until the API, and the page both ways through each entrance, answered a read started at from or
// later, and says which did not within limit.
func (w *watch) awaitAnswered(ctx context.Context, from time.Time, limit time.Duration) string {
	late := time.After(limit)
	for {
		grew := w.grew()
		var silent []string
		w.mu.Lock()
		looked := w.looked
		w.mu.Unlock()
		wanted := []string{apiReads}
		for _, e := range w.entrances() {
			for _, port := range entrancePorts {
				wanted = append(wanted, port.through(e.location), port.toPodsThrough(e.location))
			}
		}
		if len(wanted) == 1 {
			silent = append(silent, "the page through any entrance")
		}
		for _, what := range wanted {
			reads := w.of(what, from)
			if firstAnswerAfter(reads, from).IsZero() {
				said := what
				if len(reads) > 0 {
					said += " (" + reads[len(reads)-1].problem + ")"
				}
				silent = append(silent, said)
			}
		}
		if looked && len(silent) == 0 {
			return ""
		}
		slices.Sort(silent)
		select {
		case <-grew:
			continue
		case <-ctx.Done():
		case <-late:
		}
		return "no answer came from " + strings.Join(silent, ", ")
	}
}

// awaitAnswer is when the first answered read of what started at from or later, and the zero time when none came within
// limit.
func (w *watch) awaitAnswer(ctx context.Context, what string, from time.Time, limit time.Duration) time.Time {
	late := time.After(limit)
	for {
		grew := w.grew()
		if at := firstAnswerAfter(w.of(what, from), from); !at.IsZero() {
			return at
		}
		select {
		case <-grew:
		case <-ctx.Done():
			return time.Time{}
		case <-late:
			return time.Time{}
		}
	}
}

// awaitJudgeable waits until each of the targets ended silentReads reads started at from or later.
func (w *watch) awaitJudgeable(ctx context.Context, targets []string, from time.Time) {
	for {
		grew := w.grew()
		if !slices.ContainsFunc(targets, func(what string) bool { return len(w.of(what, from)) < silentReads }) {
			return
		}
		select {
		case <-grew:
		case <-ctx.Done():
			return
		}
	}
}

// readPage fetches the page as a new visitor of e does, over a connection of its own.
func (z *zoneOutage) readPage(ctx context.Context, e entrance, port entrancePort) error {
	return z.readPageAt(ctx, e, port, "/")
}

func (z *zoneOutage) readPageAt(ctx context.Context, e entrance, port entrancePort, path string) error {
	ctx, cancel := context.WithTimeout(ctx, z.times.readLimit)
	defer cancel()
	client := z.visitor(e, z.page.roots)
	defer client.CloseIdleConnections()
	return expectPage(ctx, client, port.scheme+"://"+pageHost(z.in)+path)
}

// harborPull logs in with the account the cluster's own nodes pull with, and pulls the image Harbor's check keeps there.
func (z *zoneOutage) harborPull(ctx context.Context) (func(context.Context) error, error) {
	found, err := z.entrances(ctx)
	if err != nil {
		return nil, err
	}
	first := slices.IndexFunc(found, func(e entrance) bool { return e.location == controlplane.GatewayLocation })
	if first < 0 {
		return nil, errors.New("Harbor's name leads to the web entrance in " + controlplane.GatewayLocation + ", and the cluster has none")
	}
	e := found[first]
	host := harborHost(ingressBalancer{id: e.id, address: e.address})
	user, password, err := readPullLogin(ctx, z.a, host)
	if err != nil {
		return nil, fmt.Errorf("reading Harbor's pull account: %w", err)
	}
	r := registryClient{http: z.visitor(e, z.publicRoots), origin: "https://" + host, repository: "mitstack-check/probe", actions: "pull", user: user, password: password}
	return func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, z.times.readLimit)
		defer cancel()
		return r.pull(ctx, "check")
	}, nil
}

// fresh is a's API over a connection for each call, since a kept one may lead to a control-plane node that is off.
func (z *zoneOutage) fresh(a *access) *access {
	transport := a.kube.Transport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	return &access{base: a.base, kube: &http.Client{Timeout: z.times.readLimit, Transport: transport}}
}
