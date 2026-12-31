package controlplane

// The interface offers no rebuild, resize, type change or user-data update, so a verb can never reconfigure a running server.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// API is every Hetzner Cloud call the plane makes; each list takes a label selector, and each delete treats a
// resource Hetzner no longer has as deleted.
type API interface {
	ListServers(ctx context.Context, labelSelector string) ([]Server, error)
	// CreateServers sends every create before it waits, and returns once Hetzner's actions for all of them have finished.
	CreateServers(ctx context.Context, specs ...ServerSpec) ([]Server, error)
	// AvailableServerTypes lists the server types Hetzner reads as orderable in location now, each with its disk.
	AvailableServerTypes(ctx context.Context, location string) ([]ServerType, error)
	// ServerTypes lists every server type Hetzner publishes, whether or not any location sells it now.
	ServerTypes(ctx context.Context) ([]ServerType, error)
	// ServerStarted reports whether Hetzner has finished powering the server on at least once.
	ServerStarted(ctx context.Context, id int64) (bool, error)
	// RunningAction names the command of the action Hetzner still runs on the server, empty when it runs none.
	RunningAction(ctx context.Context, id int64) (string, error)
	// GetServer reads the server as Hetzner holds it now, found false once it is gone.
	GetServer(ctx context.Context, id int64) (Server, bool, error)
	// AttachServerToNetwork with an empty ip lets Hetzner give the server the network's first free address.
	AttachServerToNetwork(ctx context.Context, serverID, networkID int64, ip string) error
	// DetachServerFromNetwork frees the server's address and alias addresses on the network.
	DetachServerFromNetwork(ctx context.Context, serverID, networkID int64) error
	// SetAliasIPs leaves ips as the server's only alias addresses on a network it is attached to.
	SetAliasIPs(ctx context.Context, serverID, networkID int64, ips []string) error
	PowerOnServer(ctx context.Context, id int64) error
	// PowerOffServer cuts the server's power as a lost server stops, and returns once Hetzner's action has finished.
	PowerOffServer(ctx context.Context, id int64) error
	DeleteServer(ctx context.Context, id int64) error
	ListNetworks(ctx context.Context, labelSelector string) ([]Network, error)
	CreateNetwork(ctx context.Context, spec NetworkSpec) (Network, error)
	// SetNetworkLabels replaces the network's labels with labels.
	SetNetworkLabels(ctx context.Context, id int64, labels map[string]string) error
	// AddRoute fails on a destination another route of the network holds, so a move deletes the old route first.
	AddRoute(ctx context.Context, networkID int64, r Route) error
	DeleteRoute(ctx context.Context, networkID int64, r Route) error
	// SetServerLabels replaces the server's labels with labels.
	SetServerLabels(ctx context.Context, id int64, labels map[string]string) error
	// LastPowerAction names the newest power action Hetzner finished on the server and when; empty when it finished none.
	LastPowerAction(ctx context.Context, id int64) (command string, at time.Time, err error)
	// AddVSwitchSubnet couples the vSwitch to the network through a subnet of ipRange and exposes the network's routes
	// to it, so a dedicated server on the vSwitch routes through the network's gateway. A vSwitch already coupled at
	// ipRange counts as coupled, so a retry finishes what an earlier call began.
	AddVSwitchSubnet(ctx context.Context, networkID, vswitchID int64, ipRange string) error
	// DeleteSubnet takes the subnet of ipRange off the network, which for a vSwitch's subnet also uncouples the vSwitch.
	DeleteSubnet(ctx context.Context, networkID int64, ipRange string) error
	DeleteNetwork(ctx context.Context, id int64) error
	ListFirewalls(ctx context.Context, labelSelector string) ([]Firewall, error)
	CreateFirewall(ctx context.Context, spec FirewallSpec) (Firewall, error)
	DeleteFirewall(ctx context.Context, id int64) error
	ListLoadBalancers(ctx context.Context, labelSelector string) ([]LoadBalancer, error)
	CreateLoadBalancer(ctx context.Context, spec LoadBalancerSpec) (LoadBalancer, error)
	// AttachLoadBalancerToNetwork returns once Hetzner's attach action has given the load balancer ip on the network.
	AttachLoadBalancerToNetwork(ctx context.Context, id, networkID int64, ip string) error
	DisableLoadBalancerPublicInterface(ctx context.Context, id int64) error
	AddLoadBalancerService(ctx context.Context, id int64, service Service) error
	// AddLoadBalancerTarget reaches every server labelSelector matches by its private address.
	AddLoadBalancerTarget(ctx context.Context, id int64, labelSelector string) error
	// AddLoadBalancerIPTarget reaches ip over the load balancer's network, which Hetzner allows for an address inside
	// one of that network's vSwitch subnets.
	AddLoadBalancerIPTarget(ctx context.Context, id int64, ip string) error
	RemoveLoadBalancerIPTarget(ctx context.Context, id int64, ip string) error
	RemoveLoadBalancerTarget(ctx context.Context, id int64, labelSelector string) error
	DeleteLoadBalancer(ctx context.Context, id int64) error
	ListSnapshots(ctx context.Context, labelSelector string) ([]Snapshot, error)
	// StartSnapshot returns once Hetzner has begun imaging the server's disk, which can outlast one call; the snapshot
	// reads creating until it is done.
	StartSnapshot(ctx context.Context, serverID int64, spec SnapshotSpec) (Snapshot, error)
	DeleteSnapshot(ctx context.Context, id int64) error
	// ServerMetrics reads the server's CPU and disk series from start to end, a point every MetricsStep.
	ServerMetrics(ctx context.Context, id int64, start, end time.Time) (Metrics, error)
}

// Metrics is each series Hetzner answers by its name, such as disk.0.bandwidth.write in bytes a second.
type Metrics struct {
	Step   time.Duration
	Series map[string][]MetricPoint
}

type MetricPoint struct {
	At    time.Time
	Value float64
}

// Server is a server as the plane reads it, with PrivateIPs and AliasIPs keyed by network id.
type Server struct {
	ID                                 int64
	Name, Location, ServerType, Status string
	Labels                             map[string]string
	PublicIPv4                         string
	PrivateIPs                         map[int64]string
	AliasIPs                           map[int64][]string
	FirewallIDs                        []int64
	ImageID                            int64
	Created                            time.Time
}

// ServerSpec is everything a caller sets on a server it creates. A server boots from Image by name, or from the
// snapshot ImageID names, and a stopped one waits for PowerOnServer.
type ServerSpec struct {
	Name, ServerType, Location string
	Image                      string
	ImageID                    int64
	UserData                   string
	Labels                     map[string]string
	NetworkIDs, FirewallIDs    []int64
	PublicIPv4                 bool
	Stopped                    bool
}

type Network struct {
	ID            int64
	Name, IPRange string
	Labels        map[string]string
	Routes        []Route
	// VSwitchSubnets maps the id of each vSwitch coupled to the network to its subnet's range.
	VSwitchSubnets        map[int64]string
	ExposeRoutesToVSwitch bool
	// InUse is whether a server or a load balancer is on the network.
	InUse bool
}

// Route sends Destination to Gateway, a server inside the network.
type Route struct {
	Destination, Gateway string
}

type NetworkSpec struct {
	Name, IPRange string
	Labels        map[string]string
	Subnet        Subnet
	Routes        []Route
}

type Subnet struct {
	NetworkZone, IPRange string
}

// Firewall is a firewall as the plane reads it; the plane creates its own with no rule.
type Firewall struct {
	ID        int64
	Name      string
	Labels    map[string]string
	RuleCount int
	Outbound  []netip.AddrPort
}

// FirewallSpec admits no inbound packet, and outbound only TCP to each Outbound address and port when it names any.
type FirewallSpec struct {
	Name     string
	Labels   map[string]string
	Outbound []netip.AddrPort
}

// LoadBalancer is a load balancer as the plane reads it, with PrivateIPs keyed by network id.
type LoadBalancer struct {
	ID              int64
	Name, Location  string
	Labels          map[string]string
	PublicInterface bool
	// AssignedPublicIPv4 is the IPv4 address Hetzner assigned the load balancer, whether or not its public interface is on.
	AssignedPublicIPv4 string
	PrivateIPs         map[int64]string
	Services           []Service
	TargetSelectors    []string
	TargetIPs          []string
}

// Service forwards a listen port to a port on each target over TCP.
type Service struct {
	ListenPort, DestinationPort int
	ProxyProtocol               bool
}

// LoadBalancerSpec creates a load balancer on NetworkID, when set, that reaches every server TargetSelector matches by
// its private address. The plane adds each of TargetIPs once the load balancer is on the network.
type LoadBalancerSpec struct {
	Name, Type, Location string
	Labels               map[string]string
	NetworkID            int64
	PublicInterface      bool
	Services             []Service
	TargetSelector       string
	TargetIPs            []string
}

// ServerType is a server type Hetzner can order in a location, with its disk and memory in GB and its vCPUs.
type ServerType struct {
	Name     string
	DiskGB   float64
	Cores    int
	MemoryGB float64
}

// Snapshot is an image of a server, whose DiskGB is the disk of the server it imaged; Hetzner creates a server from it
// only on a type whose disk is at least that large.
type Snapshot struct {
	ID          int64
	Description string
	Status      string
	Labels      map[string]string
	DiskGB      float64
	// MadeFrom is the server whose disk the snapshot holds, as Hetzner records it, or 0 when it names none.
	MadeFrom int64
}

type SnapshotSpec struct {
	Description string
	Labels      map[string]string
}

const (
	ServerOff         = string(hcloud.ServerStatusOff)
	ServerRunning     = string(hcloud.ServerStatusRunning)
	SnapshotAvailable = string(hcloud.ImageStatusAvailable)
	// startServerCommand is the command of the action Hetzner runs for a power-on, and for a create that starts the server.
	startServerCommand = "start_server"
	// StopServerCommand cuts a server's power and ShutdownServerCommand asks it to shut down, both from Hetzner's side.
	StopServerCommand     = "stop_server"
	ShutdownServerCommand = "shutdown_server"

	// rebootServerCommand asks a running server to restart, and resetServerCommand cuts its power and returns it.
	rebootServerCommand = "reboot_server"
	resetServerCommand  = "reset_server"

	healthCheckInterval = 15 * time.Second
	healthCheckTimeout  = 10 * time.Second
	healthCheckRetries  = 3

	MetricsStep = 60 * time.Second
)

// actionsListed is how far back Hetzner lists a server's actions, as its changelog of 20 July 2023 states.
const actionsListed = 90 * 24 * time.Hour

// startCommands are the actions after which a server boots.
var startCommands = []string{startServerCommand, rebootServerCommand, resetServerCommand}

// Endpoint is Hetzner's Cloud API, which a block never takes from a request.
const Endpoint = "https://" + components.CloudAPIHost + "/v1"

// Calls holds the two parts of how the adapter reaches Hetzner, both from its block: HTTP sends every call, and
// PollBackoff says how long to wait before each ask about an action, given how many asks came before it.
type Calls struct {
	HTTP        *http.Client
	PollBackoff func(retries int) time.Duration
}

// NewAPI calls Hetzner Cloud with token through calls, naming application in each request's user agent.
func NewAPI(token, application string, calls Calls) API {
	return NewAPIAt(Endpoint, token, application, calls)
}

// NewAPIAt calls the API at endpoint, which only a test's fake sets, and panics on calls missing either part, since
// hcloud-go would otherwise fall back to a client and a half-second schedule of its own.
func NewAPIAt(endpoint, token, application string, calls Calls) API {
	if calls.HTTP == nil {
		panic("controlplane: NewAPIAt needs its block's HTTP client, and the Calls it was handed hold none")
	}
	if calls.PollBackoff == nil {
		panic("controlplane: NewAPIAt needs its block's action-poll schedule, and the Calls it was handed hold none")
	}
	return &hcloudAPI{client: hcloud.NewClient(
		hcloud.WithToken(token),
		hcloud.WithEndpoint(endpoint),
		hcloud.WithApplication(application, ""),
		hcloud.WithHTTPClient(calls.HTTP),
		hcloud.WithPollOpts(hcloud.PollOpts{BackoffFunc: calls.PollBackoff}),
	), backoff: calls.PollBackoff}
}

// hcloudAPI waits for each Hetzner action a call starts until the call's deadline, and an action that outlives it still
// locks its server, which the plane reads through RunningAction before it acts on that server again.
type hcloudAPI struct {
	client  *hcloud.Client
	backoff func(retries int) time.Duration
}

// A 503 is repeated this often, and no later than this after the first, a third of the route keeper's lock.
const (
	unavailableRepeats = 5
	unavailableLimit   = 10 * time.Second
)

// repeated calls again while Hetzner answers with a 503, the one passing answer hcloud-go does not repeat itself.
func (a *hcloudAPI) repeated(ctx context.Context, call func() error) error {
	var until time.Time
	for repeats := 0; ; repeats++ {
		err := call()
		if repeats == unavailableRepeats || !unavailable(err) {
			return err
		}
		if repeats == 0 {
			until = time.Now().Add(unavailableLimit)
		}
		pause := a.backoff(repeats)
		if time.Now().Add(pause).After(until) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		case <-time.After(pause):
		}
	}
}

// written repeats a write only once stands has not read it carried out, and reads again when Hetzner refuses the repeat
// for a change under way, which can be the first write's own.
func (a *hcloudAPI) written(ctx context.Context, write func() error, stands func() (bool, error)) error {
	var failed error
	return a.repeated(ctx, func() error {
		if failed != nil {
			done, err := stands()
			if err != nil {
				return fmt.Errorf("%v, and reading whether it was carried out: %w", failed, err)
			}
			if done {
				return nil
			}
		}
		err := write()
		if failed != nil && (overlapsRoute(err) || hcloud.IsError(err, hcloud.ErrorCodeLocked)) {
			return fmt.Errorf("%w, and its repeat: %v", failed, err)
		}
		failed = err
		return err
	})
}

// unavailable reads the status from the text of an answer with no error body, since hcloud-go keeps it nowhere else.
func unavailable(err error) bool {
	return answeredStatus(err) == http.StatusServiceUnavailable ||
		errors.Is(err, hcloud.ErrStatusCode) && strings.Contains(err.Error(), fmt.Sprintf("%v %d", hcloud.ErrStatusCode, http.StatusServiceUnavailable))
}

// answeredStatus is the HTTP status of the error Hetzner answered, zero when err holds none.
func answeredStatus(err error) int {
	var apiErr hcloud.Error
	if !errors.As(err, &apiErr) || apiErr.Response() == nil || apiErr.Response().Response == nil {
		return 0
	}
	return apiErr.Response().StatusCode
}

func listOpts(labelSelector string) hcloud.ListOpts {
	return hcloud.ListOpts{LabelSelector: labelSelector}
}

func (a *hcloudAPI) ListServers(ctx context.Context, labelSelector string) ([]Server, error) {
	servers, err := a.client.Server.AllWithOpts(ctx, hcloud.ServerListOpts{ListOpts: listOpts(labelSelector)})
	if err != nil {
		return nil, fmt.Errorf("listing servers: %w", err)
	}
	out := make([]Server, 0, len(servers))
	for _, s := range servers {
		out = append(out, serverFromHcloud(s))
	}
	return out, nil
}

// CreateServers still waits on the servers already created when a later create is refused, so a rollback can delete them.
func (a *hcloudAPI) CreateServers(ctx context.Context, specs ...ServerSpec) ([]Server, error) {
	var created []Server
	var actions []*hcloud.Action
	var errs []error
	for _, spec := range specs {
		res, _, err := a.client.Server.Create(ctx, serverCreateOpts(spec))
		if err != nil {
			errs = append(errs, createServerError(spec, err))
			break
		}
		created = append(created, serverFromHcloud(res.Server))
		actions = append(append(actions, res.Action), res.NextActions...)
	}
	if err := a.waitFor(ctx, actions...); err != nil {
		errs = append(errs, fmt.Errorf("waiting for %d servers to be created: %w", len(created), err))
	}
	return created, errors.Join(errs...)
}

// RefusedByHetzner is whether err holds Hetzner answering a call with a 4xx other than 429, which the same call meets again.
func RefusedByHetzner(err error) bool {
	status := answeredStatus(err)
	return status >= 400 && status < 500 && status != http.StatusTooManyRequests
}

// ErrRouteUnlisted is Hetzner refusing a default route for another one it does not list, as while it still runs that
// one's add.
var ErrRouteUnlisted = errors.New("another default route stands at Hetzner, which lists none yet")

// overlapsRoute reads Hetzner's message too, since it answers a gateway it cannot route to with the same code.
func overlapsRoute(err error) bool {
	var apiErr hcloud.Error
	return errors.As(err, &apiErr) && apiErr.Code == hcloud.ErrorCodeInvalidInput && strings.Contains(apiErr.Message, "overlaps")
}

// createServerError refuses a create Hetzner cannot place now, naming its reason, since a retry of the same call fails alike.
func createServerError(spec ServerSpec, err error) error {
	if hcloud.IsError(err, hcloud.ErrorCodeResourceLimitExceeded) {
		return refuse("server-limit-reached",
			"Hetzner refused to create the server %s, of type %s in %s, since the project reached its server limit: %v; delete a server in the project or ask Hetzner to raise the limit, then subscribe again",
			spec.Name, spec.ServerType, spec.Location, err)
	}
	if hcloud.IsError(err, hcloud.ErrorCodeResourceUnavailable) || hcloud.IsError(err, hcloud.ErrorCodePlacementError) {
		return refuse("server-unavailable",
			"Hetzner cannot create the server %s, of type %s in %s, now: %v; subscribe again later",
			spec.Name, spec.ServerType, spec.Location, err)
	}
	return fmt.Errorf("creating server %s: %w", spec.Name, err)
}

func serverCreateOpts(spec ServerSpec) hcloud.ServerCreateOpts {
	opts := hcloud.ServerCreateOpts{
		Name:             spec.Name,
		ServerType:       &hcloud.ServerType{Name: spec.ServerType},
		Image:            &hcloud.Image{ID: spec.ImageID, Name: spec.Image},
		Location:         &hcloud.Location{Name: spec.Location},
		UserData:         spec.UserData,
		Labels:           spec.Labels,
		StartAfterCreate: hcloud.Ptr(!spec.Stopped),
		PublicNet:        &hcloud.ServerCreatePublicNet{EnableIPv4: spec.PublicIPv4, EnableIPv6: false},
	}
	for _, id := range spec.NetworkIDs {
		opts.Networks = append(opts.Networks, &hcloud.Network{ID: id})
	}
	for _, id := range spec.FirewallIDs {
		opts.Firewalls = append(opts.Firewalls, &hcloud.ServerCreateFirewall{Firewall: hcloud.Firewall{ID: id}})
	}
	return opts
}

func (a *hcloudAPI) AvailableServerTypes(ctx context.Context, location string) ([]ServerType, error) {
	types, err := a.client.ServerType.All(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing server types: %w", err)
	}
	var orderable []ServerType
	for _, t := range types {
		if slices.ContainsFunc(t.Locations, func(l hcloud.ServerTypeLocation) bool {
			return l.Available && l.Location != nil && l.Location.Name == location
		}) {
			orderable = append(orderable, serverTypeOf(t))
		}
	}
	return orderable, nil
}

func (a *hcloudAPI) ServerTypes(ctx context.Context) ([]ServerType, error) {
	types, err := a.client.ServerType.All(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing server types: %w", err)
	}
	published := make([]ServerType, 0, len(types))
	for _, t := range types {
		published = append(published, serverTypeOf(t))
	}
	return published, nil
}

func serverTypeOf(t *hcloud.ServerType) ServerType {
	return ServerType{Name: t.Name, DiskGB: float64(t.Disk), Cores: t.Cores, MemoryGB: float64(t.Memory)}
}

func (a *hcloudAPI) ServerStarted(ctx context.Context, id int64) (bool, error) {
	actions, err := a.client.Server.Action.AllFor(ctx, &hcloud.Server{ID: id},
		hcloud.ActionListOpts{Status: []hcloud.ActionStatus{hcloud.ActionStatusSuccess}})
	if err != nil {
		return false, fmt.Errorf("listing the finished actions of server %d: %w", id, err)
	}
	return slices.ContainsFunc(actions, func(a *hcloud.Action) bool { return a.Command == startServerCommand }), nil
}

func (a *hcloudAPI) RunningAction(ctx context.Context, id int64) (string, error) {
	actions, err := a.client.Server.Action.AllFor(ctx, &hcloud.Server{ID: id},
		hcloud.ActionListOpts{Status: []hcloud.ActionStatus{hcloud.ActionStatusRunning}})
	if err != nil {
		return "", fmt.Errorf("reading the actions Hetzner runs on server %d: %w", id, err)
	}
	if len(actions) == 0 {
		return "", nil
	}
	return actions[0].Command, nil
}

func (a *hcloudAPI) GetServer(ctx context.Context, id int64) (Server, bool, error) {
	s, _, err := a.client.Server.GetByID(ctx, id)
	switch {
	case err != nil:
		return Server{}, false, fmt.Errorf("reading server %d: %w", id, err)
	case s == nil:
		return Server{}, false, nil
	}
	return serverFromHcloud(s), true, nil
}

func (a *hcloudAPI) AttachServerToNetwork(ctx context.Context, serverID, networkID int64, ip string) error {
	action, _, err := a.client.Server.AttachToNetwork(ctx, &hcloud.Server{ID: serverID},
		hcloud.ServerAttachToNetworkOpts{Network: &hcloud.Network{ID: networkID}, IP: net.ParseIP(ip)})
	if err != nil {
		return fmt.Errorf("attaching server %d to network %d at %s: %w", serverID, networkID, ip, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("server %d to attach to network %d", serverID, networkID))
}

func (a *hcloudAPI) DetachServerFromNetwork(ctx context.Context, serverID, networkID int64) error {
	action, _, err := a.client.Server.DetachFromNetwork(ctx, &hcloud.Server{ID: serverID},
		hcloud.ServerDetachFromNetworkOpts{Network: &hcloud.Network{ID: networkID}})
	if err != nil {
		return fmt.Errorf("detaching server %d from network %d: %w", serverID, networkID, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("server %d to detach from network %d", serverID, networkID))
}

func (a *hcloudAPI) SetAliasIPs(ctx context.Context, serverID, networkID int64, ips []string) error {
	aliases := make([]net.IP, 0, len(ips))
	for _, ip := range ips {
		aliases = append(aliases, net.ParseIP(ip))
	}
	var action *hcloud.Action
	err := a.written(ctx, func() (err error) {
		action, _, err = a.client.Server.ChangeAliasIPs(ctx, &hcloud.Server{ID: serverID},
			hcloud.ServerChangeAliasIPsOpts{Network: &hcloud.Network{ID: networkID}, AliasIPs: aliases})
		return err
	}, func() (bool, error) {
		server, _, err := a.GetServer(ctx, serverID)
		return slices.Equal(slices.Sorted(slices.Values(server.AliasIPs[networkID])), slices.Sorted(slices.Values(ips))), err
	})
	if err != nil {
		return fmt.Errorf("setting the alias addresses of server %d on network %d to %v: %w", serverID, networkID, ips, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("server %d's alias addresses on network %d to change", serverID, networkID))
}

func (a *hcloudAPI) PowerOnServer(ctx context.Context, id int64) error {
	action, _, err := a.client.Server.Poweron(ctx, &hcloud.Server{ID: id})
	if err != nil {
		return fmt.Errorf("powering on server %d: %w", id, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("server %d to power on", id))
}

func (a *hcloudAPI) PowerOffServer(ctx context.Context, id int64) error {
	action, _, err := a.client.Server.Poweroff(ctx, &hcloud.Server{ID: id})
	if err != nil {
		return fmt.Errorf("powering off server %d: %w", id, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("server %d to power off", id))
}

func (a *hcloudAPI) DeleteServer(ctx context.Context, id int64) error {
	res, _, err := a.client.Server.DeleteWithResult(ctx, &hcloud.Server{ID: id})
	if hcloud.IsError(err, hcloud.ErrorCodeNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("deleting server %d: %w", id, err)
	}
	return a.wait(ctx, res.Action, fmt.Sprintf("server %d to be deleted", id))
}

func (a *hcloudAPI) wait(ctx context.Context, action *hcloud.Action, what string) error {
	if err := a.waitFor(ctx, action); err != nil {
		return fmt.Errorf("waiting for %s: %w", what, err)
	}
	return nil
}

func (a *hcloudAPI) waitFor(ctx context.Context, actions ...*hcloud.Action) error {
	return a.repeated(ctx, func() error { return a.client.Action.WaitFor(ctx, actions...) })
}

func (a *hcloudAPI) ListNetworks(ctx context.Context, labelSelector string) ([]Network, error) {
	networks, err := a.client.Network.AllWithOpts(ctx, hcloud.NetworkListOpts{ListOpts: listOpts(labelSelector)})
	if err != nil {
		return nil, fmt.Errorf("listing networks: %w", err)
	}
	out := make([]Network, 0, len(networks))
	for _, n := range networks {
		out = append(out, networkFromHcloud(n))
	}
	return out, nil
}

func (a *hcloudAPI) CreateNetwork(ctx context.Context, spec NetworkSpec) (Network, error) {
	ipRange, err := parseCIDR(spec.IPRange)
	if err != nil {
		return Network{}, err
	}
	subnetRange, err := parseCIDR(spec.Subnet.IPRange)
	if err != nil {
		return Network{}, err
	}
	opts := hcloud.NetworkCreateOpts{
		Name: spec.Name, IPRange: ipRange, Labels: spec.Labels,
		Subnets: []hcloud.NetworkSubnet{{
			Type: hcloud.NetworkSubnetTypeCloud, NetworkZone: hcloud.NetworkZone(spec.Subnet.NetworkZone), IPRange: subnetRange,
		}},
	}
	for _, r := range spec.Routes {
		route, err := hcloudRoute(r)
		if err != nil {
			return Network{}, err
		}
		opts.Routes = append(opts.Routes, route)
	}
	n, _, err := a.client.Network.Create(ctx, opts)
	if err != nil {
		return Network{}, fmt.Errorf("creating network %s: %w", spec.Name, err)
	}
	return networkFromHcloud(n), nil
}

func (a *hcloudAPI) SetNetworkLabels(ctx context.Context, id int64, labels map[string]string) error {
	if _, _, err := a.client.Network.Update(ctx, &hcloud.Network{ID: id}, hcloud.NetworkUpdateOpts{Labels: labels}); err != nil {
		return fmt.Errorf("labelling network %d: %w", id, err)
	}
	return nil
}

func (a *hcloudAPI) AddRoute(ctx context.Context, networkID int64, r Route) error {
	route, err := hcloudRoute(r)
	if err != nil {
		return err
	}
	var action *hcloud.Action
	err = a.written(ctx, func() (err error) {
		action, _, err = a.client.Network.AddRoute(ctx, &hcloud.Network{ID: networkID}, hcloud.NetworkAddRouteOpts{Route: route})
		return err
	}, func() (bool, error) {
		network, _, err := a.client.Network.GetByID(ctx, networkID)
		if err != nil || network == nil {
			return false, err
		}
		for _, stands := range networkFromHcloud(network).Routes {
			if stands.Destination == r.Destination && stands != r {
				return false, fmt.Errorf("another caller routed it via %s", stands.Gateway)
			}
			if stands == r {
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("adding the route %s via %s to network %d: %w", r.Destination, r.Gateway, networkID, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("network %d to route %s via %s", networkID, r.Destination, r.Gateway))
}

func (a *hcloudAPI) DeleteRoute(ctx context.Context, networkID int64, r Route) error {
	route, err := hcloudRoute(r)
	if err != nil {
		return err
	}
	action, _, err := a.client.Network.DeleteRoute(ctx, &hcloud.Network{ID: networkID}, hcloud.NetworkDeleteRouteOpts{Route: route})
	if err != nil {
		return fmt.Errorf("deleting the route %s via %s from network %d: %w", r.Destination, r.Gateway, networkID, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("network %d to drop the route %s via %s", networkID, r.Destination, r.Gateway))
}

func hcloudRoute(r Route) (hcloud.NetworkRoute, error) {
	destination, err := parseCIDR(r.Destination)
	if err != nil {
		return hcloud.NetworkRoute{}, err
	}
	return hcloud.NetworkRoute{Destination: destination, Gateway: net.ParseIP(r.Gateway)}, nil
}

func (a *hcloudAPI) SetServerLabels(ctx context.Context, id int64, labels map[string]string) error {
	if _, _, err := a.client.Server.Update(ctx, &hcloud.Server{ID: id}, hcloud.ServerUpdateOpts{Labels: labels}); err != nil {
		return fmt.Errorf("labelling server %d: %w", id, err)
	}
	return nil
}

func (a *hcloudAPI) LastPowerAction(ctx context.Context, id int64) (string, time.Time, error) {
	actions, err := a.client.Server.Action.AllFor(ctx, &hcloud.Server{ID: id},
		hcloud.ActionListOpts{Status: []hcloud.ActionStatus{hcloud.ActionStatusSuccess}})
	if err != nil {
		return "", time.Time{}, fmt.Errorf("listing the finished actions of server %d: %w", id, err)
	}
	var command string
	var at time.Time
	for _, action := range actions {
		power := slices.Contains(startCommands, action.Command) || slices.Contains([]string{StopServerCommand, ShutdownServerCommand}, action.Command)
		if power && action.Finished.After(at) {
			command, at = action.Command, action.Finished
		}
	}
	return command, at, nil
}

func (a *hcloudAPI) AddVSwitchSubnet(ctx context.Context, networkID, vswitchID int64, ipRange string) error {
	subnetRange, err := parseCIDR(ipRange)
	if err != nil {
		return err
	}
	network, _, err := a.client.Network.GetByID(ctx, networkID)
	if err != nil {
		return fmt.Errorf("reading network %d: %w", networkID, err)
	}
	if network == nil {
		return fmt.Errorf("coupling vSwitch %d to network %d: the network does not exist", vswitchID, networkID)
	}
	if networkFromHcloud(network).VSwitchSubnets[vswitchID] != ipRange {
		action, _, err := a.client.Network.AddSubnet(ctx, network, hcloud.NetworkAddSubnetOpts{Subnet: hcloud.NetworkSubnet{
			Type: hcloud.NetworkSubnetTypeVSwitch, NetworkZone: hcloud.NetworkZone(NetworkZone), IPRange: subnetRange, VSwitchID: vswitchID,
		}})
		if err != nil {
			return fmt.Errorf("coupling vSwitch %d to network %d at %s: %w", vswitchID, networkID, ipRange, err)
		}
		if err := a.wait(ctx, action, fmt.Sprintf("vSwitch %d to couple to network %d", vswitchID, networkID)); err != nil {
			return err
		}
	}
	if network.ExposeRoutesToVSwitch {
		return nil
	}
	if _, _, err := a.client.Network.Update(ctx, network, hcloud.NetworkUpdateOpts{ExposeRoutesToVSwitch: hcloud.Ptr(true)}); err != nil {
		return fmt.Errorf("exposing the routes of network %d to its vSwitch: %w", networkID, err)
	}
	return nil
}

func (a *hcloudAPI) DeleteSubnet(ctx context.Context, networkID int64, ipRange string) error {
	subnetRange, err := parseCIDR(ipRange)
	if err != nil {
		return err
	}
	action, _, err := a.client.Network.DeleteSubnet(ctx, &hcloud.Network{ID: networkID}, hcloud.NetworkDeleteSubnetOpts{Subnet: hcloud.NetworkSubnet{IPRange: subnetRange}})
	if err != nil {
		return fmt.Errorf("deleting subnet %s of network %d: %w", ipRange, networkID, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("network %d to delete subnet %s", networkID, ipRange))
}

func (a *hcloudAPI) DeleteNetwork(ctx context.Context, id int64) error {
	_, err := a.client.Network.Delete(ctx, &hcloud.Network{ID: id})
	if err != nil && !hcloud.IsError(err, hcloud.ErrorCodeNotFound) {
		return fmt.Errorf("deleting network %d: %w", id, err)
	}
	return nil
}

func (a *hcloudAPI) ListFirewalls(ctx context.Context, labelSelector string) ([]Firewall, error) {
	firewalls, err := a.client.Firewall.AllWithOpts(ctx, hcloud.FirewallListOpts{ListOpts: listOpts(labelSelector)})
	if err != nil {
		return nil, fmt.Errorf("listing firewalls: %w", err)
	}
	out := make([]Firewall, 0, len(firewalls))
	for _, fw := range firewalls {
		out = append(out, firewallOf(fw))
	}
	return out, nil
}

func firewallOf(fw *hcloud.Firewall) Firewall {
	out := Firewall{ID: fw.ID, Name: fw.Name, Labels: fw.Labels, RuleCount: len(fw.Rules)}
	for _, r := range fw.Rules {
		if r.Direction != hcloud.FirewallRuleDirectionOut || r.Protocol != hcloud.FirewallRuleProtocolTCP || r.Port == nil || len(r.DestinationIPs) != 1 {
			continue
		}
		port, err := strconv.ParseUint(*r.Port, 10, 16)
		addr, ok := netip.AddrFromSlice(r.DestinationIPs[0].IP)
		if ones, bits := r.DestinationIPs[0].Mask.Size(); err == nil && ok && ones == bits {
			out.Outbound = append(out.Outbound, netip.AddrPortFrom(addr.Unmap(), uint16(port)))
		}
	}
	return out
}

// CreateFirewall sends no inbound rule, so the firewall admits no inbound packet from the internet; an outbound rule
// makes Hetzner drop every outbound packet no rule admits.
func (a *hcloudAPI) CreateFirewall(ctx context.Context, spec FirewallSpec) (Firewall, error) {
	rules := []hcloud.FirewallRule{}
	for _, to := range spec.Outbound {
		addr := to.Addr().Unmap()
		rules = append(rules, hcloud.FirewallRule{
			Direction: hcloud.FirewallRuleDirectionOut, Protocol: hcloud.FirewallRuleProtocolTCP, Port: hcloud.Ptr(strconv.Itoa(int(to.Port()))),
			DestinationIPs: []net.IPNet{{IP: addr.AsSlice(), Mask: net.CIDRMask(addr.BitLen(), addr.BitLen())}},
		})
	}
	res, _, err := a.client.Firewall.Create(ctx, hcloud.FirewallCreateOpts{Name: spec.Name, Labels: spec.Labels, Rules: rules})
	if err != nil {
		return Firewall{}, fmt.Errorf("creating firewall %s: %w", spec.Name, err)
	}
	if err := a.waitFor(ctx, res.Actions...); err != nil {
		return Firewall{}, fmt.Errorf("waiting for firewall %s to be created: %w", spec.Name, err)
	}
	return firewallOf(res.Firewall), nil
}

func (a *hcloudAPI) DeleteFirewall(ctx context.Context, id int64) error {
	_, err := a.client.Firewall.Delete(ctx, &hcloud.Firewall{ID: id})
	if err != nil && !hcloud.IsError(err, hcloud.ErrorCodeNotFound) {
		return fmt.Errorf("deleting firewall %d: %w", id, err)
	}
	return nil
}

func (a *hcloudAPI) ListLoadBalancers(ctx context.Context, labelSelector string) ([]LoadBalancer, error) {
	lbs, err := a.client.LoadBalancer.AllWithOpts(ctx, hcloud.LoadBalancerListOpts{ListOpts: listOpts(labelSelector)})
	if err != nil {
		return nil, fmt.Errorf("listing load balancers: %w", err)
	}
	out := make([]LoadBalancer, 0, len(lbs))
	for _, lb := range lbs {
		out = append(out, loadBalancerFromHcloud(lb))
	}
	return out, nil
}

// CreateLoadBalancer gives every service a TCP health check on its destination port and every target its private address.
func (a *hcloudAPI) CreateLoadBalancer(ctx context.Context, spec LoadBalancerSpec) (LoadBalancer, error) {
	opts := hcloud.LoadBalancerCreateOpts{
		Name:             spec.Name,
		LoadBalancerType: &hcloud.LoadBalancerType{Name: spec.Type},
		Location:         &hcloud.Location{Name: spec.Location},
		Labels:           spec.Labels,
		PublicInterface:  hcloud.Ptr(spec.PublicInterface),
	}
	if spec.NetworkID != 0 {
		opts.Network = &hcloud.Network{ID: spec.NetworkID}
	}
	if spec.TargetSelector != "" {
		opts.Targets = []hcloud.LoadBalancerCreateOptsTarget{{
			Type:          hcloud.LoadBalancerTargetTypeLabelSelector,
			LabelSelector: hcloud.LoadBalancerCreateOptsTargetLabelSelector{Selector: spec.TargetSelector},
			UsePrivateIP:  hcloud.Ptr(true),
		}}
	}
	for _, s := range spec.Services {
		opts.Services = append(opts.Services, hcloud.LoadBalancerCreateOptsService{
			Protocol:        hcloud.LoadBalancerServiceProtocolTCP,
			ListenPort:      hcloud.Ptr(s.ListenPort),
			DestinationPort: hcloud.Ptr(s.DestinationPort),
			Proxyprotocol:   hcloud.Ptr(s.ProxyProtocol),
			HealthCheck: &hcloud.LoadBalancerCreateOptsServiceHealthCheck{
				Protocol: hcloud.LoadBalancerServiceProtocolTCP,
				Port:     hcloud.Ptr(s.DestinationPort),
				Interval: hcloud.Ptr(healthCheckInterval),
				Timeout:  hcloud.Ptr(healthCheckTimeout),
				Retries:  hcloud.Ptr(healthCheckRetries),
			},
		})
	}
	res, _, err := a.client.LoadBalancer.Create(ctx, opts)
	if err != nil {
		return LoadBalancer{}, fmt.Errorf("creating load balancer %s: %w", spec.Name, err)
	}
	if err := a.wait(ctx, res.Action, "load balancer "+spec.Name+" to be created"); err != nil {
		return LoadBalancer{}, err
	}
	return loadBalancerFromHcloud(res.LoadBalancer), nil
}

func (a *hcloudAPI) AttachLoadBalancerToNetwork(ctx context.Context, id, networkID int64, ip string) error {
	action, _, err := a.client.LoadBalancer.AttachToNetwork(ctx, &hcloud.LoadBalancer{ID: id},
		hcloud.LoadBalancerAttachToNetworkOpts{Network: &hcloud.Network{ID: networkID}, IP: net.ParseIP(ip)})
	if err != nil {
		return fmt.Errorf("attaching load balancer %d to network %d at %s: %w", id, networkID, ip, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("load balancer %d to attach to network %d", id, networkID))
}

func (a *hcloudAPI) DisableLoadBalancerPublicInterface(ctx context.Context, id int64) error {
	action, _, err := a.client.LoadBalancer.DisablePublicInterface(ctx, &hcloud.LoadBalancer{ID: id})
	if err != nil {
		return fmt.Errorf("disabling the public interface of load balancer %d: %w", id, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("load balancer %d's public interface to be disabled", id))
}

// AddLoadBalancerService checks the service's destination port on each target over TCP, as CreateLoadBalancer does.
func (a *hcloudAPI) AddLoadBalancerService(ctx context.Context, id int64, s Service) error {
	action, _, err := a.client.LoadBalancer.AddService(ctx, &hcloud.LoadBalancer{ID: id}, hcloud.LoadBalancerAddServiceOpts{
		Protocol:        hcloud.LoadBalancerServiceProtocolTCP,
		ListenPort:      hcloud.Ptr(s.ListenPort),
		DestinationPort: hcloud.Ptr(s.DestinationPort),
		Proxyprotocol:   hcloud.Ptr(s.ProxyProtocol),
		HealthCheck: &hcloud.LoadBalancerAddServiceOptsHealthCheck{
			Protocol: hcloud.LoadBalancerServiceProtocolTCP,
			Port:     hcloud.Ptr(s.DestinationPort),
			Interval: hcloud.Ptr(healthCheckInterval),
			Timeout:  hcloud.Ptr(healthCheckTimeout),
			Retries:  hcloud.Ptr(healthCheckRetries),
		},
	})
	if err != nil {
		return fmt.Errorf("adding the service on port %d to load balancer %d: %w", s.ListenPort, id, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("load balancer %d to serve port %d", id, s.ListenPort))
}

func (a *hcloudAPI) AddLoadBalancerTarget(ctx context.Context, id int64, labelSelector string) error {
	action, _, err := a.client.LoadBalancer.AddLabelSelectorTarget(ctx, &hcloud.LoadBalancer{ID: id},
		hcloud.LoadBalancerAddLabelSelectorTargetOpts{Selector: labelSelector, UsePrivateIP: hcloud.Ptr(true)})
	if err != nil {
		return fmt.Errorf("adding the target %s to load balancer %d: %w", labelSelector, id, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("load balancer %d to target %s", id, labelSelector))
}

func (a *hcloudAPI) AddLoadBalancerIPTarget(ctx context.Context, id int64, ip string) error {
	action, _, err := a.client.LoadBalancer.AddIPTarget(ctx, &hcloud.LoadBalancer{ID: id}, hcloud.LoadBalancerAddIPTargetOpts{IP: net.ParseIP(ip)})
	if err != nil {
		return fmt.Errorf("adding %s as a target of load balancer %d: %w", ip, id, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("load balancer %d to target %s", id, ip))
}

func (a *hcloudAPI) RemoveLoadBalancerIPTarget(ctx context.Context, id int64, ip string) error {
	action, _, err := a.client.LoadBalancer.RemoveIPTarget(ctx, &hcloud.LoadBalancer{ID: id}, net.ParseIP(ip))
	if err != nil {
		return fmt.Errorf("removing the target %s from load balancer %d: %w", ip, id, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("load balancer %d to stop targeting %s", id, ip))
}

func (a *hcloudAPI) RemoveLoadBalancerTarget(ctx context.Context, id int64, labelSelector string) error {
	action, _, err := a.client.LoadBalancer.RemoveLabelSelectorTarget(ctx, &hcloud.LoadBalancer{ID: id}, labelSelector)
	if err != nil {
		return fmt.Errorf("removing the target %s from load balancer %d: %w", labelSelector, id, err)
	}
	return a.wait(ctx, action, fmt.Sprintf("load balancer %d to stop targeting %s", id, labelSelector))
}

func (a *hcloudAPI) DeleteLoadBalancer(ctx context.Context, id int64) error {
	_, err := a.client.LoadBalancer.Delete(ctx, &hcloud.LoadBalancer{ID: id})
	if err != nil && !hcloud.IsError(err, hcloud.ErrorCodeNotFound) {
		return fmt.Errorf("deleting load balancer %d: %w", id, err)
	}
	return nil
}

func (a *hcloudAPI) ListSnapshots(ctx context.Context, labelSelector string) ([]Snapshot, error) {
	images, err := a.client.Image.AllWithOpts(ctx, hcloud.ImageListOpts{
		ListOpts: listOpts(labelSelector), Type: []hcloud.ImageType{hcloud.ImageTypeSnapshot},
	})
	if err != nil {
		return nil, fmt.Errorf("listing snapshots: %w", err)
	}
	out := make([]Snapshot, 0, len(images))
	for _, img := range images {
		out = append(out, snapshotFromHcloud(img))
	}
	return out, nil
}

func (a *hcloudAPI) StartSnapshot(ctx context.Context, serverID int64, spec SnapshotSpec) (Snapshot, error) {
	res, _, err := a.client.Server.CreateImage(ctx, &hcloud.Server{ID: serverID}, &hcloud.ServerCreateImageOpts{
		Type: hcloud.ImageTypeSnapshot, Description: hcloud.Ptr(spec.Description), Labels: spec.Labels,
	})
	if err != nil {
		return Snapshot{}, fmt.Errorf("creating a snapshot of server %d: %w", serverID, err)
	}
	return snapshotFromHcloud(res.Image), nil
}

func (a *hcloudAPI) DeleteSnapshot(ctx context.Context, id int64) error {
	_, err := a.client.Image.Delete(ctx, &hcloud.Image{ID: id})
	if err != nil && !hcloud.IsError(err, hcloud.ErrorCodeNotFound) {
		return fmt.Errorf("deleting snapshot %d: %w", id, err)
	}
	return nil
}

func (a *hcloudAPI) ServerMetrics(ctx context.Context, id int64, start, end time.Time) (Metrics, error) {
	m, _, err := a.client.Server.GetMetrics(ctx, &hcloud.Server{ID: id}, hcloud.ServerGetMetricsOpts{
		Types: []hcloud.ServerMetricType{hcloud.ServerMetricCPU, hcloud.ServerMetricDisk},
		Start: start, End: end, Step: int(MetricsStep.Seconds()),
	})
	if err != nil {
		return Metrics{}, fmt.Errorf("reading the metrics of server %d: %w", id, err)
	}
	out := Metrics{Step: time.Duration(m.Step * float64(time.Second)), Series: map[string][]MetricPoint{}}
	if out.Step <= 0 {
		out.Step = MetricsStep
	}
	for name, values := range m.TimeSeries {
		for _, v := range values {
			value, err := strconv.ParseFloat(v.Value, 64)
			if err != nil {
				return Metrics{}, fmt.Errorf("reading the %s metric of server %d: %w", name, id, err)
			}
			out.Series[name] = append(out.Series[name], MetricPoint{At: time.Unix(int64(v.Timestamp), 0).UTC(), Value: value})
		}
	}
	return out, nil
}

func parseCIDR(cidr string) (*net.IPNet, error) {
	_, ipNet, err := net.ParseCIDR(cidr)
	if err != nil {
		return nil, fmt.Errorf("parsing IP range %q: %w", cidr, err)
	}
	return ipNet, nil
}

func serverFromHcloud(s *hcloud.Server) Server {
	out := Server{ID: s.ID, Name: s.Name, Status: string(s.Status), Labels: s.Labels, PrivateIPs: map[int64]string{}, Created: s.Created}
	if s.Location != nil {
		out.Location = s.Location.Name
	}
	if s.ServerType != nil {
		out.ServerType = s.ServerType.Name
	}
	if s.Image != nil {
		out.ImageID = s.Image.ID
	}
	if s.PublicNet.IPv4.IP != nil && !s.PublicNet.IPv4.IsUnspecified() {
		out.PublicIPv4 = s.PublicNet.IPv4.IP.String()
	}
	for _, pn := range s.PrivateNet {
		if pn.Network == nil {
			continue
		}
		if pn.IP != nil {
			out.PrivateIPs[pn.Network.ID] = pn.IP.String()
		}
		for _, alias := range pn.Aliases {
			if out.AliasIPs == nil {
				out.AliasIPs = map[int64][]string{}
			}
			out.AliasIPs[pn.Network.ID] = append(out.AliasIPs[pn.Network.ID], alias.String())
		}
	}
	for _, fw := range s.PublicNet.Firewalls {
		if fw != nil {
			out.FirewallIDs = append(out.FirewallIDs, fw.Firewall.ID)
		}
	}
	return out
}

func networkFromHcloud(n *hcloud.Network) Network {
	out := Network{ID: n.ID, Name: n.Name, Labels: n.Labels, ExposeRoutesToVSwitch: n.ExposeRoutesToVSwitch, VSwitchSubnets: map[int64]string{},
		InUse: len(n.Servers)+len(n.LoadBalancers) > 0}
	for _, s := range n.Subnets {
		if s.Type == hcloud.NetworkSubnetTypeVSwitch && s.IPRange != nil {
			out.VSwitchSubnets[s.VSwitchID] = s.IPRange.String()
		}
	}
	if n.IPRange != nil {
		out.IPRange = n.IPRange.String()
	}
	for _, r := range n.Routes {
		route := Route{Gateway: r.Gateway.String()}
		if r.Destination != nil {
			route.Destination = r.Destination.String()
		}
		out.Routes = append(out.Routes, route)
	}
	return out
}

func loadBalancerFromHcloud(lb *hcloud.LoadBalancer) LoadBalancer {
	out := LoadBalancer{ID: lb.ID, Name: lb.Name, Labels: lb.Labels, PublicInterface: lb.PublicNet.Enabled, PrivateIPs: map[int64]string{}}
	if lb.Location != nil {
		out.Location = lb.Location.Name
	}
	if lb.PublicNet.IPv4.IP != nil {
		out.AssignedPublicIPv4 = lb.PublicNet.IPv4.IP.String()
	}
	for _, pn := range lb.PrivateNet {
		if pn.Network != nil && pn.IP != nil {
			out.PrivateIPs[pn.Network.ID] = pn.IP.String()
		}
	}
	for _, s := range lb.Services {
		out.Services = append(out.Services, Service{ListenPort: s.ListenPort, DestinationPort: s.DestinationPort, ProxyProtocol: s.Proxyprotocol})
	}
	for _, t := range lb.Targets {
		switch {
		case t.Type == hcloud.LoadBalancerTargetTypeLabelSelector && t.LabelSelector != nil:
			out.TargetSelectors = append(out.TargetSelectors, t.LabelSelector.Selector)
		case t.Type == hcloud.LoadBalancerTargetTypeIP && t.IP != nil:
			out.TargetIPs = append(out.TargetIPs, t.IP.IP)
		}
	}
	return out
}

func snapshotFromHcloud(img *hcloud.Image) Snapshot {
	out := Snapshot{ID: img.ID, Description: img.Description, Status: string(img.Status), Labels: img.Labels,
		DiskGB: float64(img.DiskSize)}
	if img.CreatedFrom != nil {
		out.MadeFrom = img.CreatedFrom.ID
	}
	return out
}
