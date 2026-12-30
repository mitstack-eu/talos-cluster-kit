// Package cloudtest holds a Hetzner Cloud project in memory behind controlplane.API, for the kit's tests and a block's.
package cloudtest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

// UserDataLimit is the most user data Hetzner's create-server reference accepts: "limited to 32KiB".
const UserDataLimit = 32 * 1024

// Fake holds every resource in memory and records each create, as a project would, answering each call as Hetzner did
// live. Its fields are for a test to read and set between calls.
type Fake struct {
	mu            sync.Mutex
	nextID        int64
	Servers       map[int64]*controlplane.Server
	UserData      map[int64]string
	Networks      map[int64]*controlplane.Network
	Firewalls     map[int64]*controlplane.Firewall
	LoadBalancers map[int64]*controlplane.LoadBalancer
	Snapshots     map[int64]*controlplane.Snapshot
	ServerSpecs   []controlplane.ServerSpec
	LBSpecs       []controlplane.LoadBalancerSpec
	NetworkSpecs  []controlplane.NetworkSpec
	// ImagedFrom is the server each snapshot was made of, whose UserData stays once it is deleted.
	ImagedFrom map[int64]controlplane.Server
	// NodesPerCreate holds how many nodes each server create made.
	NodesPerCreate []int
	now            func() time.Time
	// started and imaging hold when each server was powered on and each snapshot was started.
	started, imaging map[int64]time.Time
	// waits counts the calls the adapter waits on a Hetzner action for, and writes every call that changes something.
	waits, writes int
	reads         Reads
	// InstantBuild powers each builder off as it is powered on, and images each snapshot as it starts.
	InstantBuild bool
	// MirrorTakes is how long the gateway's mirror fills from its power-on; no builder powers itself off before then.
	MirrorTakes time.Duration
	// FailNext, when set, fails the next server list with it.
	FailNext error
	// FailDelete, when set, fails the next server delete with it.
	FailDelete error
	// FailDeleteOf, when set, fails the next delete of a server of that role with it.
	FailDeleteOf map[controlplane.Role]error
	// FailLabelsHolding fails the next network label write holding one of its keys with that key's error, once.
	FailLabelsHolding map[string]error
	// FailRunningAction and FailGetServer, when set, fail the next read of a server's running action, or of one server,
	// with it.
	FailRunningAction, FailGetServer error
	// FailCreate, when set, fails the next server create of that role with it.
	FailCreate map[controlplane.Role]error
	// LoseCreate, when set, answers the next server create of that role with it once the server is made.
	LoseCreate map[controlplane.Role]error
	// FailLBStep, when set, fails the next load balancer call of that name with it.
	FailLBStep map[string]error
	// LoadBalancerLimit, when set, is how many load balancers the project may hold before Hetzner refuses another.
	LoadBalancerLimit int
	// FailAttach, when set, fails the next attach of a server of that role with it once the attach has landed.
	FailAttach map[controlplane.Role]error
	// FailRoute, when set, fails the next route call of that name, "add" or "delete", with it.
	FailRoute map[string]error
	// BeforeAddRoute, when set, runs once before the next add of a route, as a caller whose own add comes first.
	BeforeAddRoute func(controlplane.Route)
	// UnlistedRoutes lists every network without its routes, as while Hetzner still runs an add, and FailNetworks, when
	// set, fails each list of the networks with it.
	UnlistedRoutes bool
	FailNetworks   error
	// SoldOut holds the server types no location can order, and SoldOutIn the types each location cannot.
	SoldOut   []string
	SoldOutIn map[string][]string
	// powerActions holds each server's power actions Hetzner finished, the newest last, of which its list no longer holds
	// the first forgottenActions; FailPowerActions, when set, fails every read of them.
	powerActions     map[int64][]powerAction
	forgottenActions map[int64]int
	FailPowerActions error
	// HoldNext, when set, keeps the next action of that command sent at a server of that role running past the caller's
	// wait, as an action Hetzner takes longer over than a call's deadline, until FinishAction or FailAction ends it.
	HoldNext map[controlplane.Role]string
	// running holds the action Hetzner still runs on each server, which locks the server against another, and sent the
	// command of every action each server was sent, the newest last.
	running map[int64]heldAction
	sent    map[int64][]string
	// EndAfterList, when it names a server, ends the action Hetzner still runs on it as a success right after the next
	// server list answers, as an action that ends between the plane's read and its step.
	EndAfterList map[int64]bool
	// Metrics answers each server's metrics read; FailMetrics, when set, fails every read, and MetricsReads records each one.
	Metrics      map[int64]controlplane.Metrics
	FailMetrics  error
	MetricsReads []MetricsRead
	// Unmeasured names each running gateway Hetzner holds no sample of, as one whose host is gone.
	Unmeasured map[int64]bool
}

type powerAction struct {
	command string
	at      time.Time
}

// heldAction is an action still running, with the network and address an attach joins, or the alias addresses a change
// leaves, once it ends.
type heldAction struct {
	command   string
	networkID int64
	ip        string
	aliases   []string
}

// The commands Hetzner names the actions the fake runs by.
const (
	StartServerCommand       = "start_server"
	AttachToNetworkCommand   = "attach_to_network"
	DetachFromNetworkCommand = "detach_from_network"
	ChangeAliasIPsCommand    = "change_alias_ips"
)

type MetricsRead struct {
	ID         int64
	Start, End time.Time
}

func New(now func() time.Time) *Fake {
	return &Fake{
		nextID: 1000, now: now,
		Servers: map[int64]*controlplane.Server{}, UserData: map[int64]string{}, Networks: map[int64]*controlplane.Network{},
		Firewalls: map[int64]*controlplane.Firewall{}, LoadBalancers: map[int64]*controlplane.LoadBalancer{},
		Snapshots: map[int64]*controlplane.Snapshot{}, ImagedFrom: map[int64]controlplane.Server{}, started: map[int64]time.Time{}, imaging: map[int64]time.Time{},
		FailCreate: map[controlplane.Role]error{}, FailLBStep: map[string]error{}, FailAttach: map[controlplane.Role]error{},
		Metrics: map[int64]controlplane.Metrics{}, FailRoute: map[string]error{}, powerActions: map[int64][]powerAction{}, forgottenActions: map[int64]int{},
		HoldNext: map[controlplane.Role]string{}, running: map[int64]heldAction{}, sent: map[int64][]string{},
		EndAfterList: map[int64]bool{}, Unmeasured: map[int64]bool{},
	}
}

// NextID is the id the project gives its next resource.
func (f *Fake) NextID() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.id()
}

func (f *Fake) id() int64 {
	f.nextID++
	return f.nextID
}

// write counts a call that changes the project, and one the adapter waits on.
func (f *Fake) write(waited bool) {
	f.writes++
	if waited {
		f.waits++
	}
}

// Writes counts every call that changed the project.
func (f *Fake) Writes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writes
}

// Waits counts the calls whose Hetzner action the adapter would wait on.
func (f *Fake) Waits() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.waits
}

// Reads counts calls that read the project by the controlplane.API method that made them, such as ListServers.
type Reads map[string]int

// read counts a call; the caller holds f.mu.
func (f *Fake) read(method string) {
	if f.reads == nil {
		f.reads = Reads{}
	}
	f.reads[method]++
}

// Reads is a copy of the counts so far, to pass to Since.
func (f *Fake) Reads() Reads {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.reads)
}

// Since is the reads made after before was counted, naming only the methods called since.
func (r Reads) Since(before Reads) Reads {
	since := Reads{}
	for method, n := range r {
		if made := n - before[method]; made > 0 {
			since[method] = made
		}
	}
	return since
}

// held reports whether a server or load balancer holds ip on the network, a server's alias addresses included.
func (f *Fake) held(networkID int64, ip string) bool {
	for _, s := range f.Servers {
		if s.PrivateIPs[networkID] == ip || slices.Contains(s.AliasIPs[networkID], ip) {
			return true
		}
	}
	for _, lb := range f.LoadBalancers {
		if lb.PrivateIPs[networkID] == ip {
			return true
		}
	}
	return false
}

// firstFree is the lowest address no one holds above the router's, which Hetzner gives a server joining with no address.
func (f *Fake) firstFree(networkID int64) string {
	for host := 2; ; host++ {
		if ip := fmt.Sprintf("10.0.0.%d", host); !f.held(networkID, ip) {
			return ip
		}
	}
}

// matches reads a selector of comma-separated key=value terms, the only form the plane sends.
func matches(labels map[string]string, selector string) bool {
	for _, term := range strings.Split(selector, ",") {
		key, value, _ := strings.Cut(term, "=")
		if labels[key] != value {
			return false
		}
	}
	return true
}

// selected holds a copy of each item selector selects, since a later call changes the item a caller still reads.
func selected[T any](items map[int64]*T, labels func(*T) map[string]string, copyOf func(T) T, selector string) []T {
	var out []T
	for _, id := range slices.Sorted(maps.Keys(items)) {
		if matches(labels(items[id]), selector) {
			out = append(out, copyOf(*items[id]))
		}
	}
	return out
}

func role(labels map[string]string) controlplane.Role {
	return controlplane.Role(labels[controlplane.KeyRole])
}

// builds reports whether a server builds an image, powering itself off once it is done.
func builds(labels map[string]string) bool {
	return role(labels) == controlplane.RoleBuilder || role(labels) == controlplane.RoleWorkerBuilder
}

func (f *Fake) ListServers(_ context.Context, sel string) ([]controlplane.Server, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("ListServers")
	if err := f.FailNext; err != nil {
		f.FailNext = nil
		return nil, err
	}
	servers := selected(f.Servers, func(s *controlplane.Server) map[string]string { return s.Labels }, copied, sel)
	for id := range f.EndAfterList {
		f.finish(id)
	}
	clear(f.EndAfterList)
	return servers, nil
}

// GetServer reads the server as Hetzner holds it now, found false once it is gone.
func (f *Fake) GetServer(_ context.Context, id int64) (controlplane.Server, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("GetServer")
	if err := f.FailGetServer; err != nil {
		f.FailGetServer = nil
		return controlplane.Server{}, false, err
	}
	s, ok := f.Servers[id]
	if !ok {
		return controlplane.Server{}, false, nil
	}
	return copied(*s), true, nil
}

// copied is the server with maps of its own, as each Hetzner answer is, so an action that ends later changes no copy read
// before.
func copied(s controlplane.Server) controlplane.Server {
	s.Labels, s.PrivateIPs = maps.Clone(s.Labels), maps.Clone(s.PrivateIPs)
	if s.AliasIPs != nil {
		aliases := make(map[int64][]string, len(s.AliasIPs))
		for network, ips := range s.AliasIPs {
			aliases[network] = slices.Clone(ips)
		}
		s.AliasIPs = aliases
	}
	return s
}

func copiedNetwork(n controlplane.Network) controlplane.Network {
	n.Labels, n.Routes, n.VSwitchSubnets = maps.Clone(n.Labels), slices.Clone(n.Routes), maps.Clone(n.VSwitchSubnets)
	return n
}

func copiedFirewall(fw controlplane.Firewall) controlplane.Firewall {
	fw.Labels, fw.Outbound = maps.Clone(fw.Labels), slices.Clone(fw.Outbound)
	return fw
}

func copiedLoadBalancer(lb controlplane.LoadBalancer) controlplane.LoadBalancer {
	lb.Labels, lb.PrivateIPs = maps.Clone(lb.Labels), maps.Clone(lb.PrivateIPs)
	lb.Services, lb.TargetSelectors, lb.TargetIPs = slices.Clone(lb.Services), slices.Clone(lb.TargetSelectors), slices.Clone(lb.TargetIPs)
	return lb
}

func copiedSnapshot(s controlplane.Snapshot) controlplane.Snapshot {
	s.Labels = maps.Clone(s.Labels)
	return s
}

// taken is whether a resource holds name, which Hetzner's reference promises to be unique among servers and among
// firewalls alone.
func taken[T any](all map[int64]*T, nameOf func(*T) string, name string) bool {
	return slices.ContainsFunc(slices.Collect(maps.Values(all)), func(have *T) bool { return nameOf(have) == name })
}

func (f *Fake) CreateServers(_ context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.write(true)
	nodes := 0
	for _, spec := range specs {
		if role(spec.Labels) == controlplane.RoleNode {
			nodes++
		}
	}
	f.NodesPerCreate = append(f.NodesPerCreate, nodes)
	var created []controlplane.Server
	for _, spec := range specs {
		if err := f.FailCreate[role(spec.Labels)]; err != nil {
			delete(f.FailCreate, role(spec.Labels))
			return created, err
		}
		if len(spec.UserData) > UserDataLimit {
			return created, fmt.Errorf("creating server %s: invalid input in field 'user_data' (invalid_input)", spec.Name)
		}
		if image := f.Snapshots[spec.ImageID]; image != nil {
			disk, ok := diskOf(spec.ServerType)
			if !ok {
				return created, fmt.Errorf("creating server %s: the fake lists no disk for server type %q", spec.Name, spec.ServerType)
			}
			if image.DiskGB > disk {
				return created, fmt.Errorf("creating server %s: image disk is bigger than server type disk (service_error)", spec.Name)
			}
		}
		if taken(f.Servers, func(s *controlplane.Server) string { return s.Name }, spec.Name) {
			return created, fmt.Errorf("creating server %s: server name is already used (uniqueness_error)", spec.Name)
		}
		for _, id := range spec.FirewallIDs {
			if f.Firewalls[id] == nil {
				return created, fmt.Errorf("creating server %s: firewall %d not found (not_found)", spec.Name, id)
			}
		}
		s := &controlplane.Server{
			ID: f.id(), Name: spec.Name, Location: spec.Location, ServerType: spec.ServerType, Status: controlplane.ServerRunning,
			Labels: maps.Clone(spec.Labels), PrivateIPs: map[int64]string{}, FirewallIDs: slices.Clone(spec.FirewallIDs),
			ImageID: spec.ImageID, Created: f.now(),
		}
		if spec.Stopped {
			s.Status = controlplane.ServerOff
		} else {
			f.started[s.ID] = f.now()
			f.powerActions[s.ID] = append(f.powerActions[s.ID], powerAction{"start_server", f.now()})
		}
		if spec.PublicIPv4 {
			s.PublicIPv4 = fmt.Sprintf("203.0.113.%d", s.ID%250)
		}
		for _, n := range spec.NetworkIDs {
			s.PrivateIPs[n] = f.firstFree(n)
		}
		f.Servers[s.ID], f.UserData[s.ID] = s, spec.UserData
		f.ServerSpecs = append(f.ServerSpecs, spec)
		if err := f.LoseCreate[role(spec.Labels)]; err != nil {
			delete(f.LoseCreate, role(spec.Labels))
			return created, err
		}
		created = append(created, *s)
	}
	return created, nil
}

func (f *Fake) AvailableServerTypes(_ context.Context, location string) ([]controlplane.ServerType, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("AvailableServerTypes")
	return slices.DeleteFunc(slices.Clone(serverTypes), func(t controlplane.ServerType) bool {
		return slices.Contains(f.SoldOut, t.Name) || slices.Contains(f.SoldOutIn[location], t.Name)
	}), nil
}

func (f *Fake) ServerTypes(context.Context) ([]controlplane.ServerType, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("ServerTypes")
	return slices.Clone(serverTypes), nil
}

// serverTypes is each server type the project sells with its disk, vCPUs and memory, as Hetzner's server types
// reference lists them.
var serverTypes = []controlplane.ServerType{
	{Name: "cx23", DiskGB: 40, Cores: 2, MemoryGB: 4}, {Name: "cx33", DiskGB: 80, Cores: 4, MemoryGB: 8},
	{Name: "cx43", DiskGB: 160, Cores: 8, MemoryGB: 16}, {Name: "cx53", DiskGB: 320, Cores: 16, MemoryGB: 32},
	{Name: "cpx22", DiskGB: 80, Cores: 2, MemoryGB: 4}, {Name: "cpx32", DiskGB: 160, Cores: 4, MemoryGB: 8},
	{Name: "cpx42", DiskGB: 320, Cores: 8, MemoryGB: 16}, {Name: "cpx52", DiskGB: 480, Cores: 12, MemoryGB: 24},
	{Name: "cpx62", DiskGB: 640, Cores: 16, MemoryGB: 32},
}

// diskOf is the disk of the server type name in GB, and false for a type the project does not sell.
func diskOf(name string) (float64, bool) {
	for _, t := range serverTypes {
		if t.Name == name {
			return t.DiskGB, true
		}
	}
	return 0, false
}

func (f *Fake) ServerStarted(_ context.Context, id int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("ServerStarted")
	_, ok := f.started[id]
	return ok, nil
}

// RunningAction names the command of the action Hetzner still runs on the server, empty when it runs none.
func (f *Fake) RunningAction(_ context.Context, id int64) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("RunningAction")
	if err := f.FailRunningAction; err != nil {
		f.FailRunningAction = nil
		return "", err
	}
	return f.running[id].command, nil
}

// locked refuses an action at a server that is gone or that Hetzner still runs one on, as Hetzner answers, and counts no write.
func (f *Fake) locked(doing string, id int64) error {
	if _, ok := f.Servers[id]; !ok {
		return fmt.Errorf("%s server %d: server not found (not_found)", doing, id)
	}
	if _, ok := f.running[id]; !ok {
		return nil
	}
	return fmt.Errorf("%s server %d: cannot perform operation because resource is locked (locked)", doing, id)
}

// send records an action sent at the server, and keeps it running past the caller's wait when HoldNext holds it,
// answering as the adapter does once the caller's deadline passes.
func (f *Fake) send(id int64, a heldAction) error {
	f.write(true)
	f.sent[id] = append(f.sent[id], a.command)
	r := role(f.Servers[id].Labels)
	if f.HoldNext[r] != a.command {
		return nil
	}
	delete(f.HoldNext, r)
	f.running[id] = a
	return fmt.Errorf("waiting for the %s action on server %d: %w", a.command, id, context.DeadlineExceeded)
}

// ActionsSent names the command of every action the server was sent and not refused as locked, the newest last.
func (f *Fake) ActionsSent(id int64) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sent[id])
}

// FinishAction ends the action the server still runs as Hetzner's success, which then takes its effect.
func (f *Fake) FinishAction(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finish(id)
}

// finish is FinishAction with f.mu held.
func (f *Fake) finish(id int64) {
	a := f.running[id]
	delete(f.running, id)
	switch a.command {
	case StartServerCommand:
		f.start(id)
	case controlplane.StopServerCommand:
		f.stop(id)
	case AttachToNetworkCommand:
		f.Servers[id].PrivateIPs[a.networkID] = a.ip
	case DetachFromNetworkCommand:
		f.detach(id, a.networkID)
	case ChangeAliasIPsCommand:
		f.setAliases(id, a.networkID, a.aliases)
	}
}

// FailAction ends the action the server still runs as Hetzner's error, which leaves the server as it was.
func (f *Fake) FailAction(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.running, id)
}

// AttachServerToNetwork answers as Hetzner did live, refusing a locked server, a server already on the network and an
// address held.
func (f *Fake) AttachServerToNetwork(_ context.Context, serverID, networkID int64, ip string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.locked("attaching", serverID); err != nil {
		return err
	}
	s := f.Servers[serverID]
	switch {
	case s.PrivateIPs[networkID] != "":
		return fmt.Errorf("attaching server %d to network %d: server already attached (server_already_attached)", serverID, networkID)
	case ip == "":
		ip = f.firstFree(networkID)
	case f.held(networkID, ip):
		return fmt.Errorf("attaching server %d to network %d at %s: IP not available (ip_not_available)", serverID, networkID, ip)
	}
	if err := f.send(serverID, heldAction{command: AttachToNetworkCommand, networkID: networkID, ip: ip}); err != nil {
		return err
	}
	s.PrivateIPs[networkID] = ip
	if err := f.FailAttach[role(s.Labels)]; err != nil {
		delete(f.FailAttach, role(s.Labels))
		return err
	}
	return nil
}

// DetachServerFromNetwork refuses a locked server and one not on the network, and frees the server's address and
// alias addresses there.
func (f *Fake) DetachServerFromNetwork(_ context.Context, serverID, networkID int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.locked("detaching", serverID); err != nil {
		return err
	}
	if f.Servers[serverID].PrivateIPs[networkID] == "" {
		return fmt.Errorf("detaching server %d from network %d: server not attached to network (not_found)", serverID, networkID)
	}
	if err := f.send(serverID, heldAction{command: DetachFromNetworkCommand, networkID: networkID}); err != nil {
		return err
	}
	f.detach(serverID, networkID)
	return nil
}

func (f *Fake) detach(id, networkID int64) {
	delete(f.Servers[id].PrivateIPs, networkID)
	delete(f.Servers[id].AliasIPs, networkID)
}

// SetAliasIPs refuses a locked server, one not on the network and an alias address another server or load balancer
// holds, and leaves the server holding ips alone as its alias addresses there.
func (f *Fake) SetAliasIPs(_ context.Context, serverID, networkID int64, ips []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.locked("changing the alias addresses of", serverID); err != nil {
		return err
	}
	s := f.Servers[serverID]
	if s.PrivateIPs[networkID] == "" {
		return fmt.Errorf("changing the alias addresses of server %d on network %d: server not attached to network (not_found)", serverID, networkID)
	}
	for _, ip := range ips {
		if !slices.Contains(s.AliasIPs[networkID], ip) && f.held(networkID, ip) {
			return fmt.Errorf("changing the alias addresses of server %d on network %d to %s: no subnet or IP is available (no_subnet_available)",
				serverID, networkID, ip)
		}
	}
	if err := f.send(serverID, heldAction{command: ChangeAliasIPsCommand, networkID: networkID, aliases: slices.Clone(ips)}); err != nil {
		return err
	}
	f.setAliases(serverID, networkID, ips)
	return nil
}

func (f *Fake) setAliases(id, networkID int64, ips []string) {
	s := f.Servers[id]
	if len(ips) == 0 {
		delete(s.AliasIPs, networkID)
		return
	}
	if s.AliasIPs == nil {
		s.AliasIPs = map[int64][]string{}
	}
	s.AliasIPs[networkID] = slices.Clone(ips)
}

func (f *Fake) PowerOnServer(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.locked("powering on", id); err != nil {
		return err
	}
	if err := f.send(id, heldAction{command: StartServerCommand}); err != nil {
		return err
	}
	f.start(id)
	return nil
}

// start is a finished start_server action's effect.
func (f *Fake) start(id int64) {
	s := f.Servers[id]
	s.Status, f.started[id] = controlplane.ServerRunning, f.now()
	f.powerActions[id] = append(f.powerActions[id], powerAction{StartServerCommand, f.now()})
	if f.InstantBuild && builds(s.Labels) {
		s.Status = controlplane.ServerOff
	}
}

func (f *Fake) PowerOffServer(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.Servers[id]; !ok {
		return fmt.Errorf("powering off server %d: server not found (not_found)", id)
	}
	if err := f.locked("powering off", id); err != nil {
		return err
	}
	if err := f.send(id, heldAction{command: controlplane.StopServerCommand}); err != nil {
		return err
	}
	f.stop(id)
	return nil
}

// stop is a finished stop_server action's effect.
func (f *Fake) stop(id int64) {
	f.Servers[id].Status = controlplane.ServerOff
	f.powerActions[id] = append(f.powerActions[id], powerAction{controlplane.StopServerCommand, f.now()})
}

func (f *Fake) SetServerLabels(_ context.Context, id int64, labels map[string]string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.Servers[id]
	if !ok {
		return fmt.Errorf("labelling server %d: not_found", id)
	}
	f.write(false)
	s.Labels = maps.Clone(labels)
	return nil
}

func (f *Fake) LastPowerAction(_ context.Context, id int64) (string, time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("LastPowerAction")
	if f.FailPowerActions != nil {
		return "", time.Time{}, f.FailPowerActions
	}
	actions := f.powerActions[id][f.forgottenActions[id]:]
	if len(actions) == 0 {
		return "", time.Time{}, nil
	}
	last := actions[len(actions)-1]
	return last.command, last.at, nil
}

// RanAt reports whether the server ran at a time, by the newest power action Hetzner had finished on it by then.
func (f *Fake) RanAt(id int64, at time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	ran := false
	for _, a := range f.powerActions[id] {
		if !a.at.After(at) {
			ran = a.command != controlplane.StopServerCommand
		}
	}
	return ran
}

// ResetServer stands in for a person's reset of a running server, which boots it again.
func (f *Fake) ResetServer(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.powerActions[id] = append(f.powerActions[id], powerAction{"reset_server", f.now()})
}

// ForgetPowerActions stands in for Hetzner's list of a server's actions once it no longer reaches back to the ones the
// server has had, which RanAt still knows.
func (f *Fake) ForgetPowerActions(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forgottenActions[id] = len(f.powerActions[id])
}

// StopServer stands in for a power-off from Hetzner's side, which Hetzner records as a stop_server action.
func (f *Fake) StopServer(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stop(id)
}

// AddRoute refuses a destination another route holds, and a gateway outside the network's range or at its first
// address, as Hetzner's add_route reference says it does.
func (f *Fake) AddRoute(_ context.Context, networkID int64, r controlplane.Route) error {
	if before := f.BeforeAddRoute; before != nil {
		f.BeforeAddRoute = nil
		before(r)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.Networks[networkID]
	switch {
	case !ok:
		return fmt.Errorf("adding a route to network %d: not_found", networkID)
	case f.FailRoute["add"] != nil:
		err := f.FailRoute["add"]
		delete(f.FailRoute, "add")
		return err
	case slices.ContainsFunc(n.Routes, func(have controlplane.Route) bool { return have.Destination == r.Destination }):
		return fmt.Errorf("adding the route %s to network %d: %w", r.Destination, networkID,
			hcloud.Error{Code: hcloud.ErrorCodeInvalidInput, Message: "ip range overlaps with existing subnetwork or route"})
	case !strings.HasPrefix(r.Gateway, "10.0.") || r.Gateway == "10.0.0.1":
		return fmt.Errorf("adding the route via %s to network %d: invalid gateway (invalid_input)", r.Gateway, networkID)
	}
	f.write(true)
	n.Routes = append(n.Routes, r)
	return nil
}

func (f *Fake) DeleteRoute(_ context.Context, networkID int64, r controlplane.Route) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.Networks[networkID]
	if !ok {
		return fmt.Errorf("deleting a route from network %d: not_found", networkID)
	}
	if err := f.FailRoute["delete"]; err != nil {
		delete(f.FailRoute, "delete")
		return err
	}
	i := slices.Index(n.Routes, r)
	if i < 0 {
		return fmt.Errorf("deleting the route %s via %s from network %d: route_not_found", r.Destination, r.Gateway, networkID)
	}
	f.write(true)
	n.Routes = slices.Delete(slices.Clone(n.Routes), i, i+1)
	return nil
}

func (f *Fake) ServerMetrics(_ context.Context, id int64, start, end time.Time) (controlplane.Metrics, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("ServerMetrics")
	f.MetricsReads = append(f.MetricsReads, MetricsRead{ID: id, Start: start, End: end})
	if f.FailMetrics != nil {
		return controlplane.Metrics{}, f.FailMetrics
	}
	if given, ok := f.Metrics[id]; ok {
		return given, nil
	}
	return f.measured(id, end), nil
}

// measured is the one CPU sample Hetzner would hold a minute before end of a gateway that runs, unless Unmeasured names it.
func (f *Fake) measured(id int64, end time.Time) controlplane.Metrics {
	m := controlplane.Metrics{Step: time.Minute}
	s := f.Servers[id]
	if s != nil && s.Status == controlplane.ServerRunning && role(s.Labels) == controlplane.RoleGateway && !f.Unmeasured[id] {
		m.Series = map[string][]controlplane.MetricPoint{"cpu": {{At: end.Add(-time.Minute), Value: 1}}}
	}
	return m
}

func (f *Fake) DeleteServer(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.FailDelete; err != nil {
		f.FailDelete = nil
		return err
	}
	if s := f.Servers[id]; s != nil {
		if err := f.FailDeleteOf[role(s.Labels)]; err != nil {
			delete(f.FailDeleteOf, role(s.Labels))
			return err
		}
	}
	f.write(true)
	delete(f.Servers, id)
	delete(f.running, id)
	return nil
}

func (f *Fake) ListNetworks(_ context.Context, sel string) ([]controlplane.Network, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("ListNetworks")
	if f.FailNetworks != nil {
		return nil, f.FailNetworks
	}
	return selected(f.Networks, func(n *controlplane.Network) map[string]string { return n.Labels }, func(n controlplane.Network) controlplane.Network {
		n = copiedNetwork(n)
		n.InUse = f.holdsAny(n.ID)
		if f.UnlistedRoutes {
			n.Routes = nil
		}
		return n
	}, sel), nil
}

// holdsAny reports whether a server or a load balancer is on the network.
func (f *Fake) holdsAny(networkID int64) bool {
	for _, s := range f.Servers {
		if s.PrivateIPs[networkID] != "" {
			return true
		}
	}
	for _, lb := range f.LoadBalancers {
		if lb.PrivateIPs[networkID] != "" {
			return true
		}
	}
	return false
}

func (f *Fake) CreateNetwork(_ context.Context, spec controlplane.NetworkSpec) (controlplane.Network, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.write(false)
	n := &controlplane.Network{
		ID: f.id(), Name: spec.Name, IPRange: spec.IPRange, Labels: maps.Clone(spec.Labels), Routes: spec.Routes,
		VSwitchSubnets: map[int64]string{},
	}
	f.Networks[n.ID] = n
	f.NetworkSpecs = append(f.NetworkSpecs, spec)
	return copiedNetwork(*n), nil
}

func (f *Fake) SetNetworkLabels(_ context.Context, id int64, labels map[string]string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.Networks[id]
	if !ok {
		return fmt.Errorf("labelling network %d: not_found", id)
	}
	for key, err := range f.FailLabelsHolding {
		if _, holds := labels[key]; holds {
			delete(f.FailLabelsHolding, key)
			return err
		}
	}
	f.write(false)
	n.Labels = maps.Clone(labels)
	return nil
}

// AddVSwitchSubnet takes a vSwitch already coupled at ipRange as coupled, and refuses another range for it or a range
// another vSwitch holds, as Hetzner does.
func (f *Fake) AddVSwitchSubnet(_ context.Context, networkID, vswitchID int64, ipRange string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.Networks[networkID]
	if !ok {
		return fmt.Errorf("coupling vSwitch %d to network %d: not_found", vswitchID, networkID)
	}
	if n.VSwitchSubnets[vswitchID] == ipRange {
		if !n.ExposeRoutesToVSwitch {
			f.write(false)
			n.ExposeRoutesToVSwitch = true
		}
		return nil
	}
	if _, ok := n.VSwitchSubnets[vswitchID]; ok || slices.Contains(slices.Collect(maps.Values(n.VSwitchSubnets)), ipRange) {
		return fmt.Errorf("coupling vSwitch %d to network %d at %s: vswitch_id_already_used or ip_range overlaps (invalid_input)", vswitchID, networkID, ipRange)
	}
	f.write(true)
	n.VSwitchSubnets[vswitchID], n.ExposeRoutesToVSwitch = ipRange, true
	return nil
}

// DeleteSubnet refuses a vSwitch subnet a load balancer still targets an address in, so a caller that leaves the target
// to a deleted subnet fails its test.
func (f *Fake) DeleteSubnet(_ context.Context, networkID int64, ipRange string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.Networks[networkID]
	if !ok || !slices.Contains(slices.Collect(maps.Values(n.VSwitchSubnets)), ipRange) {
		return fmt.Errorf("deleting subnet %s of network %d: not_found", ipRange, networkID)
	}
	for _, lb := range f.LoadBalancers {
		if slices.ContainsFunc(lb.TargetIPs, n.InVSwitchSubnet) {
			return fmt.Errorf("deleting subnet %s of network %d: load balancer %d targets an address in it", ipRange, networkID, lb.ID)
		}
	}
	f.write(true)
	maps.DeleteFunc(n.VSwitchSubnets, func(_ int64, r string) bool { return r == ipRange })
	return nil
}

func (f *Fake) DeleteNetwork(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.Networks, id)
	return nil
}

func (f *Fake) ListFirewalls(_ context.Context, sel string) ([]controlplane.Firewall, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("ListFirewalls")
	return selected(f.Firewalls, func(fw *controlplane.Firewall) map[string]string { return fw.Labels }, copiedFirewall, sel), nil
}

func (f *Fake) CreateFirewall(_ context.Context, spec controlplane.FirewallSpec) (controlplane.Firewall, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if taken(f.Firewalls, func(fw *controlplane.Firewall) string { return fw.Name }, spec.Name) {
		return controlplane.Firewall{}, fmt.Errorf("creating firewall %s: name is already used (uniqueness_error)", spec.Name)
	}
	// Hetzner answers the create of a firewall applied to nothing with its rules already set, so the adapter's wait polls nothing.
	f.write(false)
	fw := &controlplane.Firewall{ID: f.id(), Name: spec.Name, Labels: maps.Clone(spec.Labels), RuleCount: len(spec.Outbound), Outbound: slices.Clone(spec.Outbound)}
	f.Firewalls[fw.ID] = fw
	return copiedFirewall(*fw), nil
}

func (f *Fake) DeleteFirewall(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.Firewalls, id)
	return nil
}

func (f *Fake) ListLoadBalancers(_ context.Context, sel string) ([]controlplane.LoadBalancer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("ListLoadBalancers")
	return selected(f.LoadBalancers, func(lb *controlplane.LoadBalancer) map[string]string { return lb.Labels }, copiedLoadBalancer, sel), nil
}

func (f *Fake) CreateLoadBalancer(_ context.Context, spec controlplane.LoadBalancerSpec) (controlplane.LoadBalancer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.LoadBalancerLimit > 0 && len(f.LoadBalancers) >= f.LoadBalancerLimit {
		return controlplane.LoadBalancer{}, fmt.Errorf("resource_limit_exceeded: load balancer limit of %d", f.LoadBalancerLimit)
	}
	f.write(true)
	lb := &controlplane.LoadBalancer{
		ID: f.id(), Name: spec.Name, Location: spec.Location, Labels: maps.Clone(spec.Labels), PublicInterface: spec.PublicInterface,
		PrivateIPs: map[int64]string{}, Services: slices.Clone(spec.Services),
	}
	if spec.NetworkID != 0 {
		lb.PrivateIPs[spec.NetworkID] = f.firstFree(spec.NetworkID)
	}
	if spec.TargetSelector != "" {
		lb.TargetSelectors = []string{spec.TargetSelector}
	}
	lb.AssignedPublicIPv4 = fmt.Sprintf("198.51.100.%d", lb.ID%250)
	f.LoadBalancers[lb.ID] = lb
	f.LBSpecs = append(f.LBSpecs, spec)
	return copiedLoadBalancer(*lb), nil
}

// lbStep fails a load balancer call FailLBStep names, once, and otherwise returns the load balancer it acts on.
func (f *Fake) lbStep(step string, id int64) (*controlplane.LoadBalancer, error) {
	if err := f.FailLBStep[step]; err != nil {
		delete(f.FailLBStep, step)
		return nil, err
	}
	lb, ok := f.LoadBalancers[id]
	if !ok {
		return nil, fmt.Errorf("not_found: load balancer %d", id)
	}
	f.write(true)
	return lb, nil
}

// AttachLoadBalancerToNetwork assigns the requested address once the attach action finishes, and refuses a second attach as Hetzner does.
func (f *Fake) AttachLoadBalancerToNetwork(_ context.Context, id, networkID int64, ip string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	lb, err := f.lbStep("attach", id)
	if err != nil {
		return err
	}
	if len(lb.PrivateIPs) > 0 {
		return fmt.Errorf("load_balancer_already_attached: load balancer %d", id)
	}
	if f.held(networkID, ip) {
		return fmt.Errorf("attaching load balancer %d to network %d at %s: IP not available (ip_not_available)", id, networkID, ip)
	}
	lb.PrivateIPs[networkID] = ip
	return nil
}

// DisableLoadBalancerPublicInterface stops the load balancer serving its public address and keeps the one Hetzner assigned it.
func (f *Fake) DisableLoadBalancerPublicInterface(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	lb, err := f.lbStep("disable-public", id)
	if err != nil {
		return err
	}
	if len(lb.PrivateIPs) == 0 {
		return fmt.Errorf("load_balancer_not_attached_to_network: load balancer %d", id)
	}
	lb.PublicInterface = false
	return nil
}

func (f *Fake) AddLoadBalancerService(_ context.Context, id int64, service controlplane.Service) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	lb, err := f.lbStep("add-service", id)
	if err != nil {
		return err
	}
	for _, s := range lb.Services {
		if s.ListenPort == service.ListenPort {
			return fmt.Errorf("source_port_already_used: load balancer %d listens on %d", id, s.ListenPort)
		}
	}
	lb.Services = append(lb.Services, service)
	return nil
}

func (f *Fake) AddLoadBalancerTarget(_ context.Context, id int64, labelSelector string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	lb, err := f.lbStep("add-target", id)
	if err != nil {
		return err
	}
	if len(lb.PrivateIPs) == 0 {
		return fmt.Errorf("load_balancer_not_attached_to_network: load balancer %d", id)
	}
	if slices.Contains(lb.TargetSelectors, labelSelector) {
		return fmt.Errorf("target_already_defined: load balancer %d", id)
	}
	lb.TargetSelectors = append(lb.TargetSelectors, labelSelector)
	return nil
}

// AddLoadBalancerIPTarget refuses a private address outside every vSwitch subnet of the load balancer's networks, as
// Hetzner's load balancer FAQ says it does.
func (f *Fake) AddLoadBalancerIPTarget(_ context.Context, id int64, ip string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	lb, err := f.lbStep("add-ip-target", id)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(slices.Collect(maps.Keys(lb.PrivateIPs)), func(networkID int64) bool {
		n, ok := f.Networks[networkID]
		return ok && n.InVSwitchSubnet(ip)
	}) {
		return fmt.Errorf("invalid_input: %s is in no vSwitch subnet of a network load balancer %d is attached to", ip, id)
	}
	if slices.Contains(lb.TargetIPs, ip) {
		return fmt.Errorf("target_already_defined: load balancer %d", id)
	}
	lb.TargetIPs = append(lb.TargetIPs, ip)
	return nil
}

func (f *Fake) RemoveLoadBalancerIPTarget(_ context.Context, id int64, ip string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	lb, err := f.lbStep("remove-ip-target", id)
	if err != nil {
		return err
	}
	i := slices.Index(lb.TargetIPs, ip)
	if i < 0 {
		return fmt.Errorf("target_not_found: load balancer %d", id)
	}
	lb.TargetIPs = slices.Delete(lb.TargetIPs, i, i+1)
	return nil
}

func (f *Fake) RemoveLoadBalancerTarget(_ context.Context, id int64, labelSelector string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	lb, err := f.lbStep("remove-target", id)
	if err != nil {
		return err
	}
	i := slices.Index(lb.TargetSelectors, labelSelector)
	if i < 0 {
		return fmt.Errorf("target_not_found: load balancer %d", id)
	}
	lb.TargetSelectors = slices.Delete(lb.TargetSelectors, i, i+1)
	return nil
}

func (f *Fake) DeleteLoadBalancer(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.LoadBalancers, id)
	return nil
}

func (f *Fake) ListSnapshots(_ context.Context, sel string) ([]controlplane.Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.read("ListSnapshots")
	return selected(f.Snapshots, func(s *controlplane.Snapshot) map[string]string { return s.Labels }, copiedSnapshot, sel), nil
}

func (f *Fake) StartSnapshot(_ context.Context, serverID int64, spec controlplane.SnapshotSpec) (controlplane.Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.Servers[serverID] == nil || f.Servers[serverID].Status != controlplane.ServerOff {
		return controlplane.Snapshot{}, fmt.Errorf("server %d is not powered off", serverID)
	}
	if err := f.locked("imaging", serverID); err != nil {
		return controlplane.Snapshot{}, err
	}
	// A snapshot's disk is the disk of the server it images, which Hetzner reads back as the image's disk size.
	disk, ok := diskOf(f.Servers[serverID].ServerType)
	if !ok {
		return controlplane.Snapshot{}, fmt.Errorf("imaging server %d: the fake lists no disk for server type %q", serverID, f.Servers[serverID].ServerType)
	}
	f.write(false)
	snap := &controlplane.Snapshot{ID: f.id(), Description: spec.Description, Status: "creating", Labels: maps.Clone(spec.Labels),
		DiskGB: disk, MadeFrom: serverID}
	if f.InstantBuild {
		snap.Status = controlplane.SnapshotAvailable
	}
	f.Snapshots[snap.ID], f.imaging[snap.ID], f.ImagedFrom[snap.ID] = snap, f.now(), copied(*f.Servers[serverID])
	return copiedSnapshot(*snap), nil
}

func (f *Fake) DeleteSnapshot(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.write(false)
	delete(f.Snapshots, id)
	return nil
}

// Advance plays what Hetzner and the builders finish on their own: a builder powers itself off build after its
// power-on, unless build is zero, and no sooner than the gateway's mirror completes, and a snapshot is available
// image after it started.
func (f *Fake) Advance(build, image time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	complete, mirrored := f.mirrorCompleteAt()
	for id, s := range f.Servers {
		if builds(s.Labels) && s.Status == controlplane.ServerRunning && build > 0 && !f.now().Before(f.started[id].Add(build)) &&
			mirrored && !f.now().Before(complete) {
			s.Status = controlplane.ServerOff
		}
	}
	for id, snap := range f.Snapshots {
		if !f.now().Before(f.imaging[id].Add(image)) {
			snap.Status = controlplane.SnapshotAvailable
		}
	}
}

// MirrorCompleteAt is when the first location's gateway's mirror, which the builders fill from, completes, MirrorTakes
// after its power-on; with that gateway never powered on, the mirror is complete only when MirrorTakes is zero.
func (f *Fake) MirrorCompleteAt() (time.Time, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mirrorCompleteAt()
}

func (f *Fake) mirrorCompleteAt() (time.Time, bool) {
	for id, s := range f.Servers {
		if started, ok := f.started[id]; ok && role(s.Labels) == controlplane.RoleGateway && s.Location == controlplane.GatewayLocation {
			return started.Add(f.MirrorTakes), true
		}
	}
	return time.Time{}, f.MirrorTakes == 0
}

// Resources is every resource but the builders and the serving server, as text, so a later read shows any change to
// one made before.
func (f *Fake) Resources() map[int64]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[int64]string{}
	for id, s := range f.Servers {
		if !builds(s.Labels) && role(s.Labels) != controlplane.RoleServing {
			out[id] = fmt.Sprintf("%+v", *s)
		}
	}
	for id, n := range f.Networks {
		out[id] = fmt.Sprintf("%+v", *n)
	}
	for id, fw := range f.Firewalls {
		out[id] = fmt.Sprintf("%+v", *fw)
	}
	for id, lb := range f.LoadBalancers {
		out[id] = fmt.Sprintf("%+v", *lb)
	}
	return out
}

// Selected returns the servers selector matches.
func (f *Fake) Selected(t testing.TB, selector string) []controlplane.Server {
	t.Helper()
	servers, err := f.ListServers(context.Background(), selector)
	require.NoError(t, err)
	return servers
}

// LoadBalancerIn returns the one load balancer in loc that selector matches, failing unless exactly one does.
func (f *Fake) LoadBalancerIn(t testing.TB, selector, loc string) controlplane.LoadBalancer {
	t.Helper()
	all, err := f.ListLoadBalancers(context.Background(), selector)
	require.NoError(t, err)
	lbs := controlplane.LoadBalancersIn(all, loc)
	require.Len(t, lbs, 1, "load balancers in %s matching %s", loc, selector)
	return lbs[0]
}

// OnlyNetwork returns the one network selector matches, failing unless exactly one does.
func (f *Fake) OnlyNetwork(t testing.TB, selector string) controlplane.Network {
	t.Helper()
	networks, err := f.ListNetworks(context.Background(), selector)
	require.NoError(t, err)
	require.Len(t, networks, 1, "networks matching %s", selector)
	return networks[0]
}

// SpecFor is the first server spec created with role r.
func (f *Fake) SpecFor(t testing.TB, r controlplane.Role) controlplane.ServerSpec {
	t.Helper()
	for _, spec := range f.ServerSpecs {
		if role(spec.Labels) == r {
			return spec
		}
	}
	require.Failf(t, "no server created", "no server with role %s was created", r)
	return controlplane.ServerSpec{}
}

// PowerOff stands in for a server powering itself off, as the builder script's last step does.
func (f *Fake) PowerOff(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Servers[id].Status = controlplane.ServerOff
}

// GiveMetrics gives the server the series Hetzner would answer, a point a minute from a minute after its creation.
func (f *Fake) GiveMetrics(s controlplane.Server, series map[string][]float64) {
	m := controlplane.Metrics{Step: time.Minute, Series: map[string][]controlplane.MetricPoint{}}
	for name, values := range series {
		for i, v := range values {
			m.Series[name] = append(m.Series[name], controlplane.MetricPoint{At: s.Created.Add(time.Duration(i+1) * time.Minute), Value: v})
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Metrics[s.ID] = m
}

// Count is every resource the project holds.
func (f *Fake) Count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.Servers) + len(f.Networks) + len(f.Firewalls) + len(f.LoadBalancers) + len(f.Snapshots)
}
