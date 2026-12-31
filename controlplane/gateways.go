package controlplane

// A gateway is immutable: a new list, a lost gateway or a failed one is answered by a new server at the same address,
// never by a change to a running one, and the network's default route moves to another gateway while one is down.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

// The causes a cluster reads unhealthy with, word for word as the catalogue type lists them under failures.
const (
	CauseSingleGateway       = "the cluster was built by an older release that cannot be upgraded in place; rebuild the cluster"
	CauseGatewayDown         = "a gateway the block powered back on after an outage does not serve, so the block replaces it from the same list once a node report reads the other gateways serving; read its console log for why it failed"
	CauseGatewayOverdue      = "a gateway runs past its deadline and the newest node report since its creation does not read it serving, so the block replaces it from the same list once a node report reads the other gateways serving; read its console log for why it failed"
	CauseGatewayFailedAgain  = "a gateway the block built from the same list to replace one that failed has failed too, so the block leaves it; read its console log, and upgrade to a release with a new list to replace it"
	CauseEarlierGatewayDown  = "a server the block powered back on after an outage does not serve; read its console log and replace it with an upgrade"
	CauseIngressInterfaceOff = "an ingress load balancer's public interface is off, so no visitor reaches the cluster through it; turn it on in Hetzner's console"
)

// KeyGatewayUpgrade on the network names the list an upgrade replaces the gateways with, so a re-drive carries the
// replacement on and a lost gateway's rebuild starts none.
const KeyGatewayUpgrade = "mitstack.dev/gateway-upgrade"

// KeyGatewayFailed on the network, followed by a location, names the failed gateway the plane deleted there until the
// location has its successor, which carries it as KeyGatewayReplaces, so a second failure there reads as a repeat.
const (
	KeyGatewayFailed   = "mitstack.dev/gateway-failed-"
	KeyGatewayReplaces = "mitstack.dev/gateway-replaces"
)

// GatewayUpgradeBound is the longest an upgrade takes to replace every gateway in turn when none fails, which a block's
// settle budget must cover: per location, two report intervals for the others' reading, one for a report since the
// loss, and the replacement's deadline, by which a report reads it serving. Beside those it holds the route keepers'
// deadline twice, since they move the route to the first location that serves, so an upgrade takes at most two moves.
var GatewayUpgradeBound = time.Duration(len(Locations))*(gateway.Deadline+3*report.Interval) + 2*handoverDeadline

// GatewayReading is what the newest node report received since a given time read of one gateway's mirror.
type GatewayReading struct {
	// Read is false when no report since then reads the gateway at all.
	Read, Serving bool
	// At is when the reading was taken, as report.GatewayReadAt gives it, and no removal rests on a reading without one.
	At time.Time
	// FailedBefore is when the outside probe took its newest reading at least ReadingsApart before this one, when it and
	// each one since found the gateway not serving, else zero.
	FailedBefore time.Time
	// ServedSince is whether any kept report received since then reads the gateway serving, and true too once the kept
	// reports no longer reach back that far, since none of them can then show that it never served.
	ServedSince bool
	// Detail names the report's receivedAt and, when the gateway does not serve, why.
	Detail string
}

// failedTwice is what a gateway that runs is judged failed on, since one reading can come from an outage already over.
func (r GatewayReading) failedTwice() bool { return !r.FailedBefore.IsZero() }

// judged is the reading's detail with the two times it rests on, when it rests on two.
func (r GatewayReading) judged() string {
	if !r.failedTwice() {
		return r.Detail
	}
	return fmt.Sprintf("%s; the outside probe read it not serving twice in a row, at %s and %s", r.Detail, stampOf(r.FailedBefore), stampOf(r.At))
}

func (p Plane) reading(ctx context.Context, gw Server, since time.Time) (GatewayReading, error) {
	return p.readingAt(ctx, gatewayAddressOf(gw), since)
}

func (p Plane) readingAt(ctx context.Context, address string, since time.Time) (GatewayReading, error) {
	if p.ReadGateway == nil {
		return GatewayReading{Detail: "the block reads no node report"}, nil
	}
	return p.ReadGateway(ctx, address, since)
}

func gatewayAddressOf(gw Server) string { return GatewayAddresses[gw.Location] }

// gatewayExtraImages are the images every gateway mirrors beside its keyless set.
func (p Plane) gatewayExtraImages() ([]components.Image, error) {
	tools, err := components.ParseImage(toolsImage())
	if err != nil {
		return nil, fmt.Errorf("the tools image: %w", err)
	}
	// A cluster can come to need the controller later, for its route keeper or a worker it awaits, and that replaces no
	// gateway.
	sealedSecrets, err := components.ParseImage(components.SealedSecretsImage())
	if err != nil {
		return nil, fmt.Errorf("the Sealed Secrets image: %w", err)
	}
	extra := []components.Image{tools, sealedSecrets}
	if p.Runners != nil {
		runnerImages, err := p.Runners.Images()
		if err != nil {
			return nil, err
		}
		registry, err := components.ParseImage(components.ImageCacheImage)
		if err != nil {
			return nil, fmt.Errorf("the image cache's registry: %w", err)
		}
		extra = append(extra, append(runnerImages, registry)...)
	}
	if p.Runners != nil && p.Runners.IsolateJobs {
		installers, err := components.CrunInstallers()
		if err != nil {
			return nil, err
		}
		extra = append(extra, installers...)
	}
	if p.Harbor != nil {
		for _, ref := range components.HarborImages() {
			image, err := components.ParseImage(ref)
			if err != nil {
				return nil, fmt.Errorf("the Harbor image: %w", err)
			}
			extra = append(extra, image)
		}
	}
	if p.Autoscaler != nil {
		for _, ref := range components.AutoscalerImages() {
			image, err := components.ParseImage(ref)
			if err != nil {
				return nil, fmt.Errorf("the autoscaler's image: %w", err)
			}
			extra = append(extra, image)
		}
	}
	return extra, nil
}

// gatewayLists keeps each gateway list by its set and extra images, since reading the images out of every manifest takes
// the better part of a second and one call reads the list at several steps.
var gatewayLists sync.Map

func (p Plane) gatewayList() (gateway.List, error) {
	extra, err := p.gatewayExtraImages()
	if err != nil {
		return gateway.List{}, err
	}
	key := fmt.Sprint(p.Hosting != nil, p.Runners != nil, p.Telemetry.Resource != "", extra)
	if list, ok := gatewayLists.Load(key); ok {
		return list.(gateway.List), nil
	}
	list, err := gateway.NewList(p.servedSet(), extra...)
	if err != nil {
		return gateway.List{}, err
	}
	if p.Runners != nil {
		supplied, err := p.Runners.Images()
		if err != nil {
			return gateway.List{}, err
		}
		list = list.Supplied(supplied)
	}
	gatewayLists.Store(key, list)
	return list, nil
}

// everyIngressMark ends the KeyGatewayList label of a gateway that forwards port 80 to each location's ingress load
// balancer, so an upgrade replaces one built when the cluster had the first alone.
const everyIngressMark = ".each-lb"

// gatewayMark is the KeyGatewayList label of a gateway an upgrade leaves in place, which a stale gateway lacks.
func (p Plane) gatewayMark(list gateway.List) string {
	return p.markKnowing(list, len(p.NodeLocations()))
}

// markKnowing is the KeyGatewayList label of a gateway built from list that knows as many load balancers as ingress.
func (p Plane) markKnowing(list gateway.List, ingress int) string {
	mark := list.Mark(p.GatewayEgressPorts)
	if ingress > 1 && ingress == len(p.NodeLocations()) {
		mark += everyIngressMark
	}
	return mark
}

// ofThisList reports whether gw is built from the list mark names, whichever load balancers stood when it was built.
func ofThisList(gw Server, mark string) bool {
	return strings.TrimSuffix(gw.Labels[KeyGatewayList], everyIngressMark) == strings.TrimSuffix(mark, everyIngressMark)
}

func knowsEveryIngress(gw Server) bool {
	return strings.HasSuffix(gw.Labels[KeyGatewayList], everyIngressMark)
}

// zoneStep creates the gateway of a location that has none, once nodes run from a node report since the loss, attaches
// each gateway at its address, and takes the record of a loss off once the location has its gateway again.
func (p Plane) zoneStep(ctx context.Context, st State, s site) (Step, bool, error) {
	if st.SingleGateway() {
		return Step{}, false, nil
	}
	for _, loc := range p.NodeLocations() {
		if _, ok := st.GatewayIn(loc); !ok {
			if p.GatewayCA == nil {
				return Step{}, false, refuse("gateway-ca-unknown",
					"the gateway in %s is gone and the block holds no gateway CA to sign a new one's certificate with; unsubscribe and subscribe again to rebuild the cluster", loc)
			}
			if len(st.Servers[RoleNode]) > 0 {
				return p.rebuildStep(ctx, st, s, loc)
			}
			return Step{"create the gateway in " + loc + " from this release's list", func(ctx context.Context) error {
				return p.createGateway(ctx, st, s, loc, nil)
			}}, true, nil
		}
	}
	waiting := false
	for _, loc := range p.NodeLocations() {
		gw, _ := st.GatewayIn(loc)
		if gw.PrivateIPs[s.network.ID] != "" {
			continue
		}
		what := "attach the gateway in " + loc + " to the network at its fixed address before its first boot"
		attach := Step{what, func(ctx context.Context) error {
			return p.API.AttachServerToNetwork(ctx, gw.ID, s.network.ID, GatewayAddresses[loc])
		}}
		step, ok, err := p.onceIdle(ctx, gw, attach)
		if err != nil || ok {
			return step, ok, err
		}
		waiting = true
	}
	if waiting {
		return Step{}, false, nil
	}
	for _, loc := range p.NodeLocations() {
		if _, recorded := gatewayGoneAt(s.network, loc); recorded {
			return p.setGatewayGone(s.network, loc, nil), true, nil
		}
	}
	return Step{}, false, nil
}

// neverStartedStep powers on the first gateway Hetzner has never started.
func (p Plane) neverStartedStep(ctx context.Context, st State) (Step, bool, error) {
	for _, loc := range p.NodeLocations() {
		gw, ok := st.GatewayIn(loc)
		if !ok || gw.Status != ServerOff {
			continue
		}
		started, err := p.API.ServerStarted(ctx, gw.ID)
		if err != nil {
			return Step{}, false, err
		}
		if started {
			continue
		}
		powerOn := Step{"power on the gateway in " + loc, func(ctx context.Context) error {
			return p.API.PowerOnServer(ctx, gw.ID)
		}}
		step, ok, err := p.onceIdle(ctx, gw, powerOn)
		if err != nil || ok {
			return step, ok, err
		}
	}
	return Step{}, false, nil
}

// builtGatewayStep keeps the gateways of a cluster whose nodes exist, building a missing location's gateway, moving the
// route and powering a stopped gateway back on before it replaces one, since a replacement takes a location's gateway
// away and waits while any location lacks one. A cluster built with one gateway keeps it as it stands, and only its
// route moves.
func (p Plane) builtGatewayStep(ctx context.Context, st State, s site) (Step, bool, error) {
	if st.SingleGateway() {
		return p.routeStep(ctx, st, s)
	}
	for _, next := range []gatewayStep{
		p.keptListStep,
		p.successionStep,
		p.zoneStep,
		func(ctx context.Context, st State, _ site) (Step, bool, error) { return p.neverStartedStep(ctx, st) },
		p.routeStep,
		p.powerBackStep,
		p.failedStep,
		func(ctx context.Context, st State, s site) (Step, bool, error) {
			return handover{p, s.network}.end(ctx, st)
		},
		p.onceEveryLocationHasItsGateway(p.onceEveryIngressStands(p.replaceStep)),
		p.onceEveryLocationHasItsGateway(p.renewStep),
	} {
		if step, ok, err := next(ctx, st, s); err != nil || ok {
			return step, ok, err
		}
	}
	return Step{}, false, nil
}

// gatewayStep is one way the plane keeps a built cluster's gateways, which answers with the step it lacks, if any.
type gatewayStep func(ctx context.Context, st State, s site) (Step, bool, error)

// onceEveryLocationHasItsGateway holds a step that takes a location's gateway away while any location lacks one.
func (p Plane) onceEveryLocationHasItsGateway(next gatewayStep) gatewayStep {
	return func(ctx context.Context, st State, s site) (Step, bool, error) {
		if st.lacksGateway(p.NodeLocations()) {
			return Step{}, false, nil
		}
		return next(ctx, st, s)
	}
}

func runsAtItsAddress(gw Server, network Network) bool {
	return gw.Status == ServerRunning && gw.Holds(network.ID, gatewayAddressOf(gw))
}

// serving reports whether a gateway runs at its address and a report since its creation reads its mirror answering,
// so one no report has read does not serve, as waitingOn judges it, nor does one gone since that report.
func (p Plane) serving(ctx context.Context, gw Server, network Network) (bool, error) {
	if !runsAtItsAddress(gw, network) {
		return false, nil
	}
	r, err := p.reading(ctx, gw, gw.Created)
	if err != nil || !r.Read || !r.Serving {
		return false, err
	}
	gone, err := p.goneSince(ctx, gw, r.At)
	return err == nil && !gone, err
}

// readFailing reports whether a gateway is off its address, gone since a report read it serving, or read failing by a
// report since its creation, which alone make its route a problem, since a cluster sends its first report once it is built.
func (p Plane) readFailing(ctx context.Context, gw Server, network Network) (bool, error) {
	if !runsAtItsAddress(gw, network) {
		return true, nil
	}
	r, err := p.reading(ctx, gw, gw.Created)
	if err != nil || !r.Read {
		return false, err
	}
	if !r.Serving {
		return true, nil
	}
	return p.goneSince(ctx, gw, r.At)
}

// readingEarly is how much sooner than one interval after the last a scheduled reading or health check may come.
const readingEarly = time.Minute

// ReadingsApart is the least time between two readings that together show a gateway failed, so that a scheduled one and
// one the plane asked for beside it, which one short outage can both meet, count as one.
const ReadingsApart = report.Interval - readingEarly

// ReportSilence is how old a reading may grow before it alone no longer shows a gateway serving: three missed reports,
// less the time by which a health check may come early.
const ReportSilence = 3*report.Interval - readingEarly

// goneSince reports a gateway last read serving at read as gone once that is older than ReportSilence and Hetzner holds
// no recent sample of it, since reports also stop when the platform alone is unreachable.
func (p Plane) goneSince(ctx context.Context, gw Server, read time.Time) (bool, error) {
	now := p.now()
	if now.Sub(read) < ReportSilence {
		return false, nil
	}
	m, err := p.API.ServerMetrics(ctx, gw.ID, now.Add(-report.Interval), now)
	if err != nil {
		return false, fmt.Errorf("reading whether Hetzner still measures %s, which no node report names since %s: %w",
			gatewayName(gw), stampOf(read), err)
	}
	return len(m.Series[seriesCPU]) == 0, nil
}

func DefaultRouteOf(n Network) (Route, bool) {
	for _, r := range n.Routes {
		if r.Destination == DefaultRoute {
			return r, true
		}
	}
	return Route{}, false
}

func (st State) gatewayAt(address string) (Server, bool) {
	for loc, a := range GatewayAddresses {
		if a == address {
			return st.GatewayIn(loc)
		}
	}
	return Server{}, false
}

// routeTarget is the first gateway, in location order and other than skip, that serves.
func (p Plane) routeTarget(ctx context.Context, st State, network Network, skip string) (Server, bool, error) {
	for _, loc := range p.NodeLocations() {
		gw, ok := st.GatewayIn(loc)
		if !ok || GatewayAddresses[loc] == skip {
			continue
		}
		up, err := p.serving(ctx, gw, network)
		if err != nil || up {
			return gw, up, err
		}
	}
	return Server{}, false, nil
}

// routeStep adds the default route when it is missing and moves it off a gateway that does not serve.
func (p Plane) routeStep(ctx context.Context, st State, s site) (Step, bool, error) {
	route, has := DefaultRouteOf(s.network)
	if has {
		if gw, ok := st.gatewayAt(route.Gateway); ok {
			up, err := p.serving(ctx, gw, s.network)
			if err != nil || up {
				return Step{}, false, err
			}
		}
	}
	skip := route.Gateway
	if !has {
		leaving, _, ok, err := handover{p, s.network}.leaving()
		if err != nil {
			return Step{}, false, err
		}
		if ok {
			skip = leaving.String()
		}
	}
	target, ok, err := p.routeTarget(ctx, st, s.network, skip)
	if err == nil && !ok && !has {
		target, ok, err = p.routeTarget(ctx, st, s.network, "")
	}
	if err != nil || !ok {
		return Step{}, false, err
	}
	if !has {
		return Step{"add the network's default route via the gateway in " + target.Location, func(ctx context.Context) error {
			return p.routeVia(ctx, s.network, Route{}, target, "the network had none")
		}}, true, nil
	}
	return p.moveRoute(s.network, route, target, "the gateway at "+route.Gateway+" does not serve"), true, nil
}

func (p Plane) moveRoute(network Network, from Route, to Server, why string) Step {
	return Step{"move the network's default route from " + from.Gateway + " to the gateway in " + to.Location, func(ctx context.Context) error {
		return p.routeVia(ctx, network, from, to, why)
	}}
}

// routeVia leaves a route another caller set meanwhile to the next call, which judges the network afresh.
func (p Plane) routeVia(ctx context.Context, network Network, from Route, to Server, why string) error {
	address := gatewayAddressOf(to)
	route, err := RouteVia(ctx, p.API, network.ID, from, address)
	if errors.Is(err, ErrRouteUnlisted) {
		p.notify(ctx, "left the network's default route to another caller, since %v", err)
		return nil
	}
	if err != nil {
		return err
	}
	if route.Gateway != address {
		p.notify(ctx, "left the network's default route via %s, which another caller set before this one could route it via gateway %d in %s at %s",
			route.Gateway, to.ID, to.Location, address)
		return nil
	}
	p.notify(ctx, "routed the network's default route via gateway %d in %s at %s, since %s", to.ID, to.Location, address, why)
	return nil
}

// RouteAPI is the part of Hetzner's Cloud API that reads and changes a network's routes.
type RouteAPI interface {
	ListNetworks(ctx context.Context, labelSelector string) ([]Network, error)
	AddRoute(ctx context.Context, networkID int64, r Route) error
	DeleteRoute(ctx context.Context, networkID int64, r Route) error
}

// RouteVia replaces from, zero when the network has no default route, by one via gateway, deleting from first since
// Hetzner refuses a second default route, and returns the route the network then has, which another caller may have set.
func RouteVia(ctx context.Context, api RouteAPI, networkID int64, from Route, gateway string) (Route, error) {
	had := from != Route{}
	if had {
		if err := api.DeleteRoute(ctx, networkID, from); err != nil {
			return Route{}, fmt.Errorf("deleting the default route via %s: %w", from.Gateway, err)
		}
	}
	wanted := Route{Destination: DefaultRoute, Gateway: gateway}
	err := api.AddRoute(ctx, networkID, wanted)
	if err == nil {
		return wanted, nil
	}
	err = fmt.Errorf("adding the default route via %s: %w", gateway, err)
	networks, unread := api.ListNetworks(ctx, "")
	if unread != nil {
		return Route{}, fmt.Errorf("%w, and reading whether the network has another: %w", err, unread)
	}
	for _, n := range networks {
		if route, has := DefaultRouteOf(n); has && n.ID == networkID {
			return route, nil
		}
	}
	if overlapsRoute(err) {
		return Route{}, fmt.Errorf("%w: %w", ErrRouteUnlisted, err)
	}
	if had {
		return Route{}, fmt.Errorf("the default route via %s is deleted and the network has none until the next call adds it: %w", from.Gateway, err)
	}
	return Route{}, err
}

func poweredOnAt(gw Server) (time.Time, bool) {
	unix, err := strconv.ParseInt(gw.Labels[KeyPoweredOnAt], 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(unix, 0).UTC(), true
}

// powerOn is the plane's last power-on of a gateway, with the newest reading since, and open until a report reads the
// gateway serving after it: the outage it answered is over then, and the label it leaves behind says nothing of a later
// one.
type powerOn struct {
	at      time.Time
	reading GatewayReading
	open    bool
}

func (p Plane) lastPowerOn(ctx context.Context, gw Server) (powerOn, error) {
	at, ok := poweredOnAt(gw)
	if !ok {
		return powerOn{}, nil
	}
	r, err := p.reading(ctx, gw, at)
	return powerOn{at: at, reading: r, open: !r.Serving && !r.ServedSince}, err
}

// offAfterPowerOn reports a gateway that is off though the plane powered it back on in this outage: with no action
// Hetzner still runs on it, or gateway.Deadline after that power-on.
func (p Plane) offAfterPowerOn(ctx context.Context, gw Server, on powerOn) (bool, error) {
	if !on.open || gw.Status == ServerRunning {
		return false, nil
	}
	if !p.now().Before(on.at.Add(gateway.Deadline)) {
		return true, nil
	}
	busy, err := p.Busy(ctx, gw)
	return busy == "" && err == nil, err
}

// readBeforeStart says why the two readings r rests on do not count against gw, and is empty when both were taken after
// the last start Hetzner names, since a gateway that was off served nobody and that is no fault of its own.
func (p Plane) readBeforeStart(ctx context.Context, gw Server, r GatewayReading) string {
	command, at, err := p.API.LastPowerAction(ctx, gw.ID)
	if err != nil {
		return "when it last started cannot be read: " + err.Error()
	}
	// A running server older than the list, which names no start or stop of it, started before the list begins.
	if listed := p.now().Add(-actionsListed); command == "" && gw.Created.Before(listed) {
		command, at = startServerCommand, listed
	}
	switch {
	case !slices.Contains(startCommands, command):
		return "Hetzner lists no start of it, so nothing shows that its readings came after the last one"
	case !r.FailedBefore.After(at):
		return fmt.Sprintf("it last started at %s, and the outside probe has not read it twice since, %d minutes or more apart", stampOf(at), int(ReadingsApart.Minutes()))
	}
	return ""
}

// powerBackStep powers on a gateway that ran and is off. One already powered back on is powered on again only when a
// report read it serving after that, or when no kept report reaches back to it, since it may have served then.
func (p Plane) powerBackStep(ctx context.Context, st State, _ site) (Step, bool, error) {
	for _, loc := range p.NodeLocations() {
		gw, ok := st.GatewayIn(loc)
		if !ok || gw.Status != ServerOff {
			continue
		}
		on, err := p.lastPowerOn(ctx, gw)
		if err != nil {
			return Step{}, false, err
		}
		down, err := p.offAfterPowerOn(ctx, gw, on)
		if err != nil {
			return Step{}, false, err
		}
		if down {
			continue
		}
		powerBack := Step{"power the gateway in " + loc + " back on", func(ctx context.Context) error {
			return p.powerBack(ctx, gw)
		}}
		step, ok, err := p.onceIdle(ctx, gw, powerBack)
		if err != nil || ok {
			return step, ok, err
		}
	}
	return Step{}, false, nil
}

func (p Plane) powerBack(ctx context.Context, gw Server) error {
	command, at, err := p.API.LastPowerAction(ctx, gw.ID)
	if err != nil {
		return err
	}
	why := "it powered itself off, and Hetzner records no power action on it"
	switch command {
	case StopServerCommand, ShutdownServerCommand:
		why = fmt.Sprintf("Hetzner ran %s on it at %s", command, at.UTC().Format(time.RFC3339))
	case "":
	default:
		why = fmt.Sprintf("it powered itself off after Hetzner's %s at %s", command, at.UTC().Format(time.RFC3339))
	}
	labels := maps.Clone(gw.Labels)
	labels[KeyPoweredOnAt] = strconv.FormatInt(p.now().Unix(), 10)
	if err := p.API.SetServerLabels(ctx, gw.ID, labels); err != nil {
		return err
	}
	if err := p.API.PowerOnServer(ctx, gw.ID); err != nil {
		return err
	}
	p.notify(ctx, "powered gateway %d in %s back on, which was off since %s", gw.ID, gw.Location, why)
	return nil
}

type gatewayFailure struct {
	cause, what, reading string
	// unjudged is, for a gateway not read serving that has no cause, why it is not judged failed.
	unjudged string
}

// failure judges a gateway failed once it is off again after the plane powered it back on in this outage, or once it
// runs, after that power-on or past its deadline, and the outside probe read it not serving twice in a row since its
// last start; else its cause is empty.
func (p Plane) failure(ctx context.Context, gw Server) (gatewayFailure, error) {
	on, err := p.lastPowerOn(ctx, gw)
	if err != nil {
		return gatewayFailure{}, err
	}
	f := gatewayFailure{cause: CauseGatewayOverdue, what: missedDeadline(gw)}
	r := on.reading
	switch {
	case on.open:
		f = gatewayFailure{cause: CauseGatewayDown, what: fmt.Sprintf("was powered back on at %s and is %s", on.at.Format(time.RFC3339), gw.Status)}
	case !p.pastDeadline(gw):
		return gatewayFailure{}, nil
	default:
		if r, err = p.reading(ctx, gw, gw.Created); err != nil {
			return gatewayFailure{}, err
		}
	}
	f.reading = r.judged()
	switch {
	case r.Serving:
		return gatewayFailure{}, nil
	case gw.Status != ServerRunning:
		down, err := p.offAfterPowerOn(ctx, gw, on)
		if err != nil || down {
			return f, err
		}
		return gatewayFailure{unjudged: fmt.Sprintf("it is %s: %s", gw.Status, r.Detail)}, nil
	case !r.failedTwice():
		return gatewayFailure{unjudged: fmt.Sprintf("the outside probe has not read it not serving twice in a row, %d minutes or more apart: %s", int(ReadingsApart.Minutes()), r.Detail)}, nil
	}
	if why := p.readBeforeStart(ctx, gw, r); why != "" {
		return gatewayFailure{unjudged: why + ": " + r.Detail}, nil
	}
	return f, nil
}

// failedStep replaces the first gateway of this release's list that failed, from the same list at its address, unless
// it replaced one that failed, and ends the replacement of one a report reads serving again.
func (p Plane) failedStep(ctx context.Context, st State, s site) (Step, bool, error) {
	if st.lacksGateway(p.NodeLocations()) {
		return Step{}, false, nil
	}
	upgrade, err := p.replacement(st, s.network)
	if err != nil {
		return Step{}, false, err
	}
	for _, loc := range p.NodeLocations() {
		gw, _ := st.GatewayIn(loc)
		if !ofThisList(gw, upgrade.digest) {
			continue
		}
		f, err := p.failure(ctx, gw)
		switch {
		case err != nil:
			return Step{}, false, err
		case f.cause == "":
			// Ending a replacement the upgrade began would have the upgrade begin it anew on every call.
			if upgrade.active && gw.Labels[KeyGatewayList] != upgrade.digest {
				continue
			}
			if step, ok, err := p.endReplacementStep(ctx, gw, s.network, upgrade.digest); err != nil || ok {
				return step, ok, err
			}
		case gw.Labels[KeyGatewayReplaces] == "":
			return p.replaceGateway(ctx, st, s, removal{gw: gw, plan: upgrade.digest, why: "which " + f.what, keeper: "the block",
				record: func(ctx context.Context) error { return p.recordFailed(ctx, s.network, gw) }})
		}
	}
	return Step{}, false, nil
}

// replacedAsFailed reports whether failedStep replaces gw, which Unhealthy then names with the failure's own cause.
func (p Plane) replacedAsFailed(ctx context.Context, gw Server, digest string) (bool, error) {
	f, err := p.failure(ctx, gw)
	cause, _ := f.unhealthy(gw, digest, p.oneLocation())
	return cause != "" && cause == f.cause, err
}

// endReplacementStep ends the replacement of a gateway read serving again, so a later failure is judged afresh.
func (p Plane) endReplacementStep(ctx context.Context, gw Server, network Network, plan string) (Step, bool, error) {
	if _, began := RemovalBegan(gw, plan); !began {
		return Step{}, false, nil
	}
	up, err := p.serving(ctx, gw, network)
	if err != nil || !up {
		return Step{}, false, err
	}
	return Step{"end the replacement of the gateway in " + gw.Location + ", which a node report reads serving again", func(ctx context.Context) error {
		return p.API.SetServerLabels(ctx, gw.ID, EndRemoval(gw))
	}}, true, nil
}

func (p Plane) recordFailed(ctx context.Context, network Network, gw Server) error {
	labels := maps.Clone(network.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[KeyGatewayFailed+gw.Location] = strconv.FormatInt(gw.ID, 10)
	if err := p.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
		return fmt.Errorf("recording the failed gateway %d in %s on network %d: %w", gw.ID, gw.Location, network.ID, err)
	}
	return nil
}

// replacement is where an upgrade stands: the gateways built from an earlier list, and whether one is to replace them.
type replacement struct {
	digest  string
	stale   []Server
	current []Server
	active  bool
}

func (p Plane) replacement(st State, network Network) (replacement, error) {
	list, err := p.gatewayList()
	if err != nil {
		return replacement{}, err
	}
	digest := p.gatewayMark(list)
	r := replacement{digest: digest}
	for _, loc := range p.NodeLocations() {
		if gw, ok := st.GatewayIn(loc); ok && gw.Labels[KeyGatewayList] == digest {
			r.current = append(r.current, gw)
		} else if ok {
			r.stale = append(r.stale, gw)
		}
	}
	// An upgrade with no gateway to replace waits on none, so a cluster whose report names no gateway still settles.
	r.active = network.Labels[KeyGatewayUpgrade] == digest || p.Upgrading && len(r.stale) > 0
	return r, nil
}

// waitingOn is the first gateway built from this release's list that does not run at its address, or that no report
// has read serving since its creation. Its reading names the deadline of one running past it.
func (p Plane) waitingOn(ctx context.Context, r replacement, network Network) (Server, GatewayReading, bool, error) {
	for _, gw := range r.current {
		if gw.Status != ServerRunning || !gw.Holds(network.ID, gatewayAddressOf(gw)) {
			return gw, GatewayReading{Detail: fmt.Sprintf("it is %s and not yet running at %s", gw.Status, gatewayAddressOf(gw))}, true, nil
		}
		reading, err := p.reading(ctx, gw, gw.Created)
		if err != nil {
			return Server{}, GatewayReading{}, false, err
		}
		if !reading.Serving {
			if p.pastDeadline(gw) {
				reading.Detail += "; " + overdueDetail(gw)
			}
			return gw, reading, true, nil
		}
	}
	return Server{}, GatewayReading{}, false, nil
}

// gatewaysByList sorts each location's gateway by this release's list, and reports false for a cluster with no network
// or one built with a single gateway, which carries no list to sort by.
func (p Plane) gatewaysByList(st State) (replacement, Network, bool, error) {
	network, ok := st.Network()
	if !ok || st.SingleGateway() {
		return replacement{}, Network{}, false, nil
	}
	r, err := p.replacement(st, network)
	return r, network, err == nil, err
}

// GatewaysAwaitRelease is whether the cluster has yet to take this release's list: a location's gateway is built from
// an earlier list, or the cluster has no network or was built with a single gateway. A location that lost its gateway
// awaits nothing, since the plane builds its next gateway from this release's list.
func (p Plane) GatewaysAwaitRelease(st State) (bool, error) {
	r, _, sorted, err := p.gatewaysByList(st)
	return err == nil && (!sorted || len(r.stale) > 0), err
}

// StaleGateways are the locations, in NodeLocations order, whose gateway an upgrade deletes and creates again from this
// release's list, none for a cluster with no network or one gateway, refusing while keptListStep refuses that upgrade.
func (p Plane) StaleGateways(ctx context.Context, st State) ([]string, error) {
	r, network, _, err := p.gatewaysByList(st)
	if err != nil || len(r.stale) == 0 {
		return nil, err
	}
	p.Upgrading = true
	if _, _, err := p.keptListStep(ctx, st, site{network: network}); err != nil {
		return nil, err
	}
	var locs []string
	for _, gw := range r.stale {
		locs = append(locs, gw.Location)
	}
	return locs, nil
}

// GatewaysServeRelease is whether every location's gateway is built from this release's list, runs at its address and
// is read serving since its creation, so every image of the release is mirrored and a manifest naming one may reach the
// cluster.
func (p Plane) GatewaysServeRelease(ctx context.Context, st State) (bool, error) {
	r, network, sorted, err := p.gatewaysByList(st)
	if err != nil || !sorted || len(r.stale) > 0 || len(r.current) != len(p.NodeLocations()) {
		return false, err
	}
	_, _, waiting, err := p.waitingOn(ctx, r, network)
	return err == nil && !waiting, err
}

func gatewayDeadline(gw Server) time.Time { return gw.Created.Add(gateway.Deadline) }

func (p Plane) pastDeadline(gw Server) bool { return !p.now().Before(gatewayDeadline(gw)) }

func overdueDetail(gw Server) string { return gatewayName(gw) + " " + missedDeadline(gw) }

func missedDeadline(gw Server) string {
	return fmt.Sprintf("runs past its deadline at %s, %s after its creation, and the newest node report since its creation does not read it serving",
		gatewayDeadline(gw).UTC().Format(time.RFC3339), gateway.Deadline)
}

// recordGatewayList records the list the upgrade replaces the gateways with, once nodes exist, as builtGatewayStep keeps
// only such a cluster's gateways. It refuses the upgrade of a cluster built with one gateway, since no kept key can
// sign a gateway its nodes trust, and one whose replacement keptListStep refuses.
func (p Plane) recordGatewayList(ctx context.Context, st State, network Network, rec *upgradeRecord) error {
	if len(st.Servers[RoleNode]) == 0 {
		return nil
	}
	if st.SingleGateway() {
		return refuse("gateway-predates-zones",
			"the cluster's one gateway predates per-zone gateways and its CA key was never kept, so the upgrade cannot replace it; unsubscribe and subscribe again to rebuild the cluster")
	}
	if _, _, err := p.keptListStep(ctx, st, site{network: network}); err != nil {
		return err
	}
	r, err := p.replacement(st, network)
	if err != nil || len(r.stale) == 0 || network.Labels[KeyGatewayUpgrade] == r.digest {
		return err
	}
	rec.labels[KeyGatewayUpgrade] = r.digest
	// A renewal or an upgrade to another list may have used up the route keepers' time.
	if address := (handover{p, network}).withoutTime(); address != "" {
		rec.labels[KeyRouteLeaves] = address
	}
	rec.replaces = append(rec.replaces, "the gateways with this release's list")
	return nil
}

func (p Plane) nextToReplace(ctx context.Context, r replacement, network Network) (Server, error) {
	ordered, err := p.notServingFirst(ctx, r.stale, network)
	if err != nil {
		return Server{}, err
	}
	return ordered[0], nil
}

// notServingFirst puts the gateways that do not serve before those that do, each in the order given, since replacing
// one that does not serve takes nothing from the gateways that do.
func (p Plane) notServingFirst(ctx context.Context, gateways []Server, network Network) ([]Server, error) {
	var down, up []Server
	for _, gw := range gateways {
		serves, err := p.serving(ctx, gw, network)
		if err != nil {
			return nil, err
		}
		if serves {
			up = append(up, gw)
		} else {
			down = append(down, gw)
		}
	}
	return append(down, up...), nil
}

// replaceStep replaces a gateway built from an earlier list once every gateway built from this one serves and the
// plane's redundancy guard finds every other gateway read serving since its replacement began, moving the route first.
func (p Plane) replaceStep(ctx context.Context, st State, s site) (Step, bool, error) {
	r, err := p.replacement(st, s.network)
	if err != nil || !r.active {
		return Step{}, false, err
	}
	marked := s.network.Labels[KeyGatewayUpgrade] == r.digest
	if _, _, waiting, err := p.waitingOn(ctx, r, s.network); err != nil || waiting {
		return Step{}, false, err
	}
	if len(r.stale) == 0 && !marked {
		return Step{}, false, nil
	}
	served, err := p.lastServed(ctx, r)
	if err != nil {
		return Step{}, false, err
	}
	if len(r.stale) == 0 {
		return p.unmarkStep(s.network, served), true, nil
	}
	old, err := p.nextToReplace(ctx, r, s.network)
	if err != nil {
		return Step{}, false, err
	}
	step, ok, err := p.replaceGateway(ctx, st, s, removal{gw: old, plan: r.digest, why: "built from an earlier list", keeper: "the upgrade", served: served})
	var refused *Refusal
	if errors.As(err, &refused) && refused.Class == ClassRouteNotMoved {
		return handover{p, s.network}.refuseUpgrade(refused), true, nil
	}
	return step, ok, err
}

// removal is a gateway replaced for plan, why it goes and who keeps it, as its events say, and what to record first.
type removal struct {
	gw        Server
	plan, why string
	keeper    string
	// served is lastServed's event, which an upgrade's removal tells as it begins.
	served string
	record func(ctx context.Context) error
}

// replaceGateway has the route keepers move the route off a gateway, or moves it itself off one that failed or in a
// cluster without keepers, then deletes it once the guard reads the others serving since it began. It refuses on every
// call until then while Hetzner can order no successor or an ingress load balancer holds no address for it to know,
// since the location would stay without one.
func (p Plane) replaceGateway(ctx context.Context, st State, s site, r removal) (Step, bool, error) {
	old := r.gw
	if _, err := (&OrderableTypes{API: p.API}).First(ctx, string(RoleGateway), GatewayServerTypes, old.Location); err != nil {
		return Step{}, false, err
	}
	if _, err := p.ingressPublicAddresses(st, s.network); err != nil {
		return Step{}, false, err
	}
	if p.oneLocation() {
		if err := p.successorRefusal(ctx, s.network, r); err != nil {
			return Step{}, false, err
		}
		if r.record == nil {
			if step, ok, succeeds, err := p.beginSuccession(ctx, st, s, old); err != nil || succeeds {
				return step, ok, err
			}
		}
	}
	if route, ok := DefaultRouteOf(s.network); ok && route.Gateway == gatewayAddressOf(old) {
		target, ok, err := p.routeTarget(ctx, st, s.network, route.Gateway)
		if err != nil {
			return Step{}, false, err
		}
		if ok && r.record == nil {
			h := handover{p, s.network}
			if keepers, err := h.possible(ctx); err != nil {
				return Step{}, false, err
			} else if keepers {
				return h.begin(ctx, old)
			}
		}
		// With no gateway serving to take the route, the guard below holds the replacement and names why.
		if ok {
			return p.moveRoute(s.network, route, target, "the gateway in "+old.Location+" is to be replaced"), true, nil
		}
	}
	began, ok := RemovalBegan(old, r.plan)
	if !ok {
		return p.beginRemovalStep(r), true, nil
	}
	set, details, err := p.gatewaySet(ctx, st, s.network, began)
	if err != nil {
		return Step{}, false, err
	}
	if err := p.Guard.Allow(set, gatewayName(old), began); err != nil {
		if !redundant.Held(err) {
			return Step{}, false, err
		}
		p.notify(ctx, "%s keeps gateway %d in %s until the others serve: %s", r.keeper, old.ID, old.Location, err)
		return Step{}, false, nil
	}
	return p.deletionStep(r, began, describeServing(set, details, gatewayName(old))), true, nil
}

// successorRefusal refuses to delete the only gateway of a plane in one location while no successor could be built in
// its place, since its rebuild would refuse once the gateway is gone.
func (p Plane) successorRefusal(ctx context.Context, network Network, r removal) error {
	if !holdsIdentity(network) {
		return refuse(ClassGatewayLabelsLost,
			"%s keeps gateway %d in %s, the plane's only one, since neither network %d nor the gateway holds %s, so no successor could carry the cluster's identity; unsubscribe and subscribe again to rebuild the cluster",
			r.keeper, r.gw.ID, r.gw.Location, network.ID, strings.Join(missingIdentity(network), " or "))
	}
	unread, err := p.keptImagesUnread(ctx)
	if err != nil || unread == "" {
		return err
	}
	return refuse(ClassGatewayImagesUnread, "%s keeps gateway %d in %s, the plane's only one, since %s", r.keeper, r.gw.ID, r.gw.Location, unread)
}

func (p Plane) deletionStep(r removal, began time.Time, judged string) Step {
	old := r.gw
	return Step{"delete the gateway in " + old.Location + ", " + r.why, func(ctx context.Context) error {
		if r.record != nil {
			if err := r.record(ctx); err != nil {
				return err
			}
		}
		if err := p.API.DeleteServer(ctx, old.ID); err != nil {
			return fmt.Errorf("deleting the gateway %d in %s: %w", old.ID, old.Location, err)
		}
		event := fmt.Sprintf("deleted gateway %d in %s, %s, so one built from this release's list takes %s, judged by readings since %s: %s",
			old.ID, old.Location, r.why, gatewayAddressOf(old), began.Format(time.RFC3339), judged)
		if p.oneLocation() {
			event += "; " + outage
		}
		p.notify(ctx, "%s", event)
		return nil
	}}
}

// outage names what the cluster loses while a plane in one location replaces its only gateway, and for how long at most.
var outage = fmt.Sprintf("this begins an outage, since it is the plane's only gateway: the nodes pull no image and reach nothing outside the network until its successor serves, within %s of the successor's creation",
	gateway.Deadline)

func gatewayName(gw Server) string { return fmt.Sprintf("gateway %d in %s", gw.ID, gw.Location) }

// gatewaySet is every gateway with its newest reading since began, and a plane in one location asks for no redundancy,
// since no other gateway can serve while its only one is replaced.
func (p Plane) gatewaySet(ctx context.Context, st State, network Network, began time.Time) (redundant.Set, map[string]string, error) {
	minimum := redundant.AllButOne
	if p.oneLocation() {
		minimum = redundant.NoRedundancy
	}
	set, details := redundant.Set{Name: "gateways", Minimum: minimum}, map[string]string{}
	for _, loc := range p.NodeLocations() {
		gw, ok := st.GatewayIn(loc)
		if !ok {
			continue
		}
		member := redundant.Member{Name: gatewayName(gw)}
		if !runsAtItsAddress(gw, network) {
			member.Reading = &redundant.Reading{At: p.now(), Serving: false}
		} else if r, err := p.reading(ctx, gw, began); err != nil {
			return redundant.Set{}, nil, err
		} else if r.Read {
			member.Reading, details[member.Name] = &redundant.Reading{At: r.At, Serving: r.Serving}, r.Detail
		}
		set.Members = append(set.Members, member)
	}
	return set, details, nil
}

// describeServing names each member but removed with when and from which report the guard read it serving.
func describeServing(set redundant.Set, details map[string]string, removed string) string {
	var parts []string
	for _, m := range set.Members {
		if m.Name != removed && m.Reading != nil {
			parts = append(parts, fmt.Sprintf("%q read serving at %s (%s)", m.Name, m.Reading.At.UTC().Format(time.RFC3339), details[m.Name]))
		}
	}
	return strings.Join(parts, "; ")
}

func (p Plane) unmarkStep(network Network, served string) Step {
	return Step{"take the upgrade's mark off the network, since every gateway is built from this release's list and serves", func(ctx context.Context) error {
		labels := maps.Clone(network.Labels)
		delete(labels, KeyGatewayUpgrade)
		if err := p.API.SetNetworkLabels(ctx, network.ID, labels); err != nil {
			return err
		}
		if served != "" {
			p.notify(ctx, "%s", served)
		}
		return nil
	}}
}

// createGateway builds a location's gateway stopped and off the network, with a certificate the kept CA signs for its
// address, mirroring what k keeps beside the release's list, and with no first-node bootstrap, since only the install's
// first gateway bootstraps etcd.
func (p Plane) createGateway(ctx context.Context, st State, s site, loc string, k *keeping) error {
	return p.createGatewayAs(ctx, st, s, loc, k, nil)
}

func (p Plane) createGatewayAs(ctx context.Context, st State, s site, loc string, k *keeping, succ *succession) error {
	ingress, err := p.ingressPublicAddresses(st, s.network)
	if err != nil {
		return err
	}
	list, err := p.gatewayList()
	if err != nil {
		return err
	}
	if k != nil {
		list = list.Keeping(k.kept)
	}
	var standby netip.Addr
	if succ != nil {
		standby = netip.MustParseAddr(succ.standby)
	}
	rendered, err := p.renderGateway(loc, ingress, p.now(), *p.GatewayCA, list, nil, standby)
	if err != nil {
		return err
	}
	spec, err := p.gatewaySpec(ctx, &OrderableTypes{API: p.API}, loc, rendered, s, p.markKnowing(list, len(ingress)))
	if err != nil {
		return err
	}
	if succ != nil {
		spec.Labels[KeyGatewaySucceeds] = strconv.FormatInt(succ.of.ID, 10)
		if succ.of.Name == spec.Name {
			spec.Name = p.Name(Role(string(RoleGateway) + "-" + loc + "-next"))
		}
	}
	// The user data holds the key of a certificate issued in this call, so no other call's gateway carries its digest.
	mark := labelDigest(spec.UserData)
	spec.Labels[KeyMadeBy] = mark
	created, err := p.API.CreateServers(ctx, spec)
	if err != nil {
		return p.deleteMadeBy(ctx, mark, fmt.Errorf("creating the gateway in %s: %w", loc, err))
	}
	p.notify(ctx, "%s", rendered.certificate.event)
	if k != nil {
		p.notify(ctx, "%s", k.event(loc, list))
		address := GatewayAddresses[loc]
		if succ != nil {
			address = succ.standby
		}
		p.successorCreated(ctx, created[0], address)
	}
	return nil
}

func (p Plane) gatewaySpec(ctx context.Context, orderable *OrderableTypes, loc string, rendered renderedGateway, s site, digest string) (ServerSpec, error) {
	serverType, err := orderable.First(ctx, string(RoleGateway), GatewayServerTypes, loc)
	if err != nil {
		return ServerSpec{}, err
	}
	labels := p.Labels(RoleGateway)
	labels[KeyGatewayList] = digest
	labels[KeyGatewayCertExpires] = rendered.certificate.expiresLabel()
	if replaced := s.network.Labels[KeyGatewayFailed+loc]; replaced != "" {
		labels[KeyGatewayReplaces] = replaced
	}
	return ServerSpec{
		Name:        p.LocatedName(RoleGateway, loc),
		ServerType:  serverType,
		Location:    loc,
		Image:       gatewayImage,
		UserData:    rendered.userData,
		Labels:      labels,
		FirewallIDs: []int64{s.firewall.ID},
		PublicIPv4:  true,
		Stopped:     true,
	}, nil
}

// Unhealthy names the failure a cluster meets while it still serves, and what was seen; both are empty when it meets none.
func (p Plane) Unhealthy(ctx context.Context, st State) (cause, detail string, err error) {
	if st.SingleGateway() {
		gw, _ := st.SharedGateway()
		return CauseSingleGateway, fmt.Sprintf("gateway %d in %s carries no %s label, so it was built before a gateway ran in each location, and the block holds no CA key to sign another gateway's certificate with",
			gw.ID, gw.Location, KeyGatewayList), nil
	}
	list, err := p.gatewayList()
	if err != nil {
		return "", "", err
	}
	for _, loc := range p.NodeLocations() {
		gw, ok := st.GatewayIn(loc)
		if !ok {
			continue
		}
		f, err := p.failure(ctx, gw)
		if err != nil {
			return "", "", err
		}
		if cause, detail := f.unhealthy(gw, p.gatewayMark(list), p.oneLocation()); cause != "" {
			return cause, detail, nil
		}
	}
	if cause, detail := p.runnerRoomShort(); cause != "" {
		return cause, detail, nil
	}
	if cause, detail, err := p.runnerCacheDown(ctx); err != nil || cause != "" {
		return cause, detail, err
	}
	if cause, detail, err := p.kubeletsUnverified(ctx); err != nil || cause != "" {
		return cause, detail, err
	}
	// It comes last, since a person may have switched the interface off on purpose, and that must hide no other failure.
	cause, detail = st.ingressInterfaceOff()
	return cause, detail, nil
}

// UnjudgedGateways names each gateway past its deadline, or powered back on, that is not read serving and that
// Unhealthy does not judge failed, such as while the outside probe is stopped, with what a person can do about it, and
// is empty when there is none. It names no gateway of a cluster built with one, which nothing builds again.
func (p Plane) UnjudgedGateways(ctx context.Context, st State) (string, error) {
	if st.SingleGateway() {
		return "", nil
	}
	var notes []string
	for _, loc := range p.NodeLocations() {
		gw, ok := st.GatewayIn(loc)
		if !ok {
			continue
		}
		f, err := p.failure(ctx, gw)
		if err != nil {
			return "", err
		}
		if f.unjudged != "" {
			notes = append(notes, fmt.Sprintf("%s is not read serving and not judged failed; read its console log in Hetzner, and delete the server if it failed, and the block builds another at its address; %s",
				gatewayName(gw), f.unjudged))
		}
	}
	return strings.Join(notes, "; "), nil
}

// ingressInterfaceOff names each ingress load balancer whose public interface is off, which only a person switches.
func (st State) ingressInterfaceOff() (cause, detail string) {
	var off []string
	for _, loc := range Locations {
		if lb, ok := st.LoadBalancerIn(RoleIngress, loc); ok && !lb.PublicInterface {
			off = append(off, fmt.Sprintf("load balancer %d in %s", lb.ID, loc))
		}
	}
	if len(off) == 0 {
		return "", ""
	}
	return CauseIngressInterfaceOff, "the public interface is off on ingress " + strings.Join(off, " and ")
}

// unhealthy names a failed gateway's cause, with how its replacement stands or why the plane leaves it.
func (f gatewayFailure) unhealthy(gw Server, digest string, oneLocation bool) (cause, detail string) {
	detail = fmt.Sprintf("%s %s; %s", gatewayName(gw), f.what, f.reading)
	switch {
	case f.cause == "":
		return "", ""
	case !ofThisList(gw, digest) && f.cause == CauseGatewayDown:
		return CauseEarlierGatewayDown, detail
	case !ofThisList(gw, digest):
		return "", ""
	case gw.Labels[KeyGatewayReplaces] != "":
		return CauseGatewayFailedAgain, fmt.Sprintf("%s; it replaced gateway %s, which failed from the same list, so the block leaves it in place",
			detail, gw.Labels[KeyGatewayReplaces])
	}
	began, ok := RemovalBegan(gw, digest)
	switch {
	case ok && oneLocation:
		return f.cause, fmt.Sprintf("%s; the block began replacing it at %s, %s", detail, began.Format(time.RFC3339), shortOutage)
	case ok:
		return f.cause, fmt.Sprintf("%s; the block began replacing it at %s and deletes it once a node report received after then reads the other gateways serving",
			detail, began.Format(time.RFC3339))
	case oneLocation:
		return f.cause, detail + "; the block replaces it, " + shortOutage
	}
	return f.cause, detail + "; the block replaces it once a node report reads the other gateways serving"
}

var shortOutage = fmt.Sprintf("a short outage, since it is the plane's only gateway, that ends once its successor serves, within %s of the successor's creation", gateway.Deadline)
