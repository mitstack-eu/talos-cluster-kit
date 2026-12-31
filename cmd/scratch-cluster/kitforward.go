package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/callhold"
	"golang.org/x/net/proxy"
)

const (
	passedAPI = passedHost + ":443"
	// forwardDialLimit is as long as the system's transport gives a pod's own dial.
	forwardDialLimit = 30 * time.Second
	checkCallLimit   = 30 * time.Second
)

// runsOwn is the transport of the run's own calls to Hetzner while a kitForward carries the kit's; nil while none does.
var runsOwn atomic.Pointer[http.Transport]

// ownCalls sends the run's own calls past any kitForward, so the run can still read and repair a cluster whose route is gone.
type ownCalls struct{}

func (ownCalls) RoundTrip(req *http.Request) (*http.Response, error) {
	if transport := runsOwn.Load(); transport != nil {
		return transport.RoundTrip(req)
	}
	return http.DefaultTransport.RoundTrip(req)
}

// kitForward carries every call of the kit to Hetzner's API through the run's jump host and out by the cluster
// network's default route, as a pod's calls leave.
type kitForward struct {
	ssh    *exec.Cmd
	socks  proxy.ContextDialer
	api    netip.AddrPort
	routed *http.Transport
	// kitDials counts the connections opened for the kit, without the run's check call.
	kitDials atomic.Int64
	// ended closes once ssh has ended, after which every call through the forward fails, whatever the cluster does.
	ended chan struct{}
}

const (
	// asksInARow, firstPause and longestPause are how often and how soon an operator's caller asks again after a
	// temporary error.
	asksInARow   = 6
	firstPause   = time.Second
	longestPause = 15 * time.Second
)

// kitFailures decides whether a run asks the kit again after an ask failed, since an update may cut a call that the
// next one makes good. A run whose calls leave directly crosses no gateway, so its first failure ends it.
type kitFailures struct {
	through *kitForward
	inARow  int
}

func (k *kitFailures) answered() { k.inARow = 0 }

// next returns nil once it is time to ask again, and otherwise the error that ends the run.
func (k *kitFailures) next(ctx context.Context, err error) error {
	var refused *handler.Refused
	if k.through == nil || errors.As(err, &refused) {
		return err
	}
	if !k.through.stands() {
		return fmt.Errorf("the run's own ssh to the jump host ended, so this failure says nothing about the cluster; "+
			"rerun without -update-readings to finish the update: %w", err)
	}
	k.inARow++
	if k.inARow == asksInARow {
		return fmt.Errorf("the kit failed %d times in a row: %w", k.inARow, err)
	}
	pause := callhold.Grow(firstPause, longestPause, k.inARow-1)
	say("FAILED ask %d of at most %d in a row, asking again in %s: %v", k.inARow, asksInARow, pause, err)
	return askAgain(ctx, pause)
}

func checkCallsThroughClusterFlag(in inputs) []string {
	if in.callsThroughCluster && (in.teardown || in.recoveryPractice != "") {
		return []string{"-calls-through-cluster carries the kit's calls while it updates a cluster, so it takes no -teardown or -recovery-practice beside it"}
	}
	return nil
}

func refuseCallsThroughNoCluster(in inputs) error {
	if !in.callsThroughCluster {
		return nil
	}
	built, err := readJSON[builtCommits](filepath.Join(stateDir(in.label), builtFile))
	if err != nil {
		return err
	}
	if built.Stands == "" {
		return refuse("-calls-through-cluster sends the kit's calls through a cluster that stands, and no earlier run left a standing cluster under this label")
	}
	return nil
}

// callsThroughCluster is nil, which every method takes, for a run without the flag.
func callsThroughCluster(ctx context.Context, hc *hcloud.Client, in inputs) (*kitForward, error) {
	if !in.callsThroughCluster {
		return nil, nil
	}
	addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip4", passedHost)
	if err != nil {
		return nil, fmt.Errorf("finding the address the kit's calls go to: %w", err)
	}
	return openKitForward(ctx, hc, in, addresses[0].Unmap())
}

// openKitForward returns once a check call was answered through the network's default route, and the kit's calls then go
// to api alone, so no later DNS answer takes them to an address the jump host has no route for.
func openKitForward(ctx context.Context, hc *hcloud.Client, in inputs, api netip.Addr) (*kitForward, error) {
	network, err := findNetwork(ctx, hc, in)
	if err != nil {
		return nil, err
	}
	gateway, found := defaultRouteOf(network)
	if !found {
		return nil, errors.New("the cluster's network has no default route, so no call leaves through it; " +
			"rerun without -calls-through-cluster to repair the cluster first")
	}
	dir := stateDir(in.label)
	jump := jumpHost{keyFile: filepath.Join(dir, "access_ed25519"), knownHosts: filepath.Join(dir, "known_hosts")}
	public, err := keptSSHKey(jump.keyFile)
	if err != nil {
		return nil, err
	}
	if jump.address, err = ensureJumpHost(ctx, hc, in, network, public); err != nil {
		return nil, err
	}
	if err := routeByNetwork(ctx, jump, network, api); err != nil {
		return nil, err
	}
	f, err := startKitForward(ctx, jump, api)
	if err != nil {
		return nil, err
	}
	if err := f.checkCall(ctx, in, network.ID); err != nil {
		f.close()
		return nil, err
	}
	say("the kit's calls to %s leave through the cluster's network, whose default route goes to %s, and a check call was answered that way",
		passedHost, gateway)
	return f, nil
}

// routeByNetwork has the jump host send packets for api, and no others, to the cluster network's router, and refuses
// unless the jump host then reads that path.
func routeByNetwork(ctx context.Context, jump jumpHost, network *hcloud.Network, api netip.Addr) error {
	cloud := slices.IndexFunc(network.Subnets, func(s hcloud.NetworkSubnet) bool { return s.Type == hcloud.NetworkSubnetTypeCloud })
	if cloud < 0 {
		return errors.New("the cluster's network has no subnet for Cloud servers, so the jump host has no router on it")
	}
	router := network.Subnets[cloud].Gateway.String()
	// The blackhole takes over if the route to the router is ever lost, so a call then fails instead of leaving by the
	// jump host's public address.
	reading, err := output(ctx, "", "ssh", append(sshOptions(jump.keyFile, jump.knownHosts), "root@"+jump.address,
		fmt.Sprintf("ip route replace blackhole %[1]s/32 metric 4096 && ip route replace %[1]s/32 via %[2]s && ip -4 route get %[1]s", api, router))...)
	if err != nil {
		return fmt.Errorf("routing %s through the cluster's network on the jump host: %w", passedHost, err)
	}
	path := strings.Join(strings.Fields(reading), " ")
	say("on the jump host, ip route get %s reads: %s", api, path)
	source, err := netip.ParseAddr(wordAfter(path, "src"))
	if err != nil || wordAfter(path, "via") != router || !network.IPRange.Contains(source.AsSlice()) {
		return fmt.Errorf("the jump host does not send calls to %s from an address in %s to the network's router %s; it reads: %s",
			passedHost, network.IPRange, router, path)
	}
	return nil
}

func wordAfter(line, word string) string {
	words := strings.Fields(line)
	if i := slices.Index(words, word); i >= 0 && i+1 < len(words) {
		return words[i+1]
	}
	return ""
}

// startKitForward opens a SOCKS forward, which confirms a connection only once the far side has answered, so a dial
// through it hangs as a pod's does. It then puts the forward into the transport the kit's clients share.
func startKitForward(ctx context.Context, jump jumpHost, api netip.Addr) (*kitForward, error) {
	system, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, fmt.Errorf("the kit's clients share a %T, which cannot be sent through the cluster", http.DefaultTransport)
	}
	local, err := freeLocalAddress()
	if err != nil {
		return nil, err
	}
	dialer, err := proxy.SOCKS5("tcp", local, nil, proxy.Direct)
	if err != nil {
		return nil, err
	}
	f := &kitForward{socks: dialer.(proxy.ContextDialer), api: netip.AddrPortFrom(api, 443), routed: system.Clone(), ended: make(chan struct{})}
	if f.ssh, err = startForward(ctx, jump, "-D", local); err != nil {
		return nil, err
	}
	go func() {
		_ = f.ssh.Wait()
		close(f.ended)
	}()
	f.routed.Proxy = func(req *http.Request) (*url.URL, error) {
		if system.Proxy == nil || runsOwn.Load() != nil && req.URL.Hostname() == passedHost {
			return nil, nil
		}
		return system.Proxy(req)
	}
	f.routed.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if runsOwn.Load() != nil && address == passedAPI {
			f.kitDials.Add(1)
			return f.dial(ctx, network, address)
		}
		return system.DialContext(ctx, network, address)
	}
	runsOwn.Store(system)
	http.DefaultTransport = f.routed
	return f, nil
}

func (f *kitForward) dial(ctx context.Context, network, _ string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, forwardDialLimit)
	defer cancel()
	conn, err := f.socks.DialContext(ctx, "tcp", f.api.String())
	if err != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Addr: net.TCPAddrFromAddrPort(f.api), Err: err}
	}
	return conn, nil
}

func (f *kitForward) checkCall(ctx context.Context, in inputs, network int64) error {
	ctx, cancel := context.WithTimeout(ctx, checkCallLimit)
	defer cancel()
	transport := f.routed.Clone()
	transport.Proxy, transport.DialContext = nil, f.dial
	defer transport.CloseIdleConnections()
	hc := hcloud.NewClient(hcloud.WithToken(in.hetznerToken), hcloud.WithHTTPClient(&http.Client{Transport: transport}))
	read, _, err := hc.Network.GetByID(ctx, network)
	if err != nil {
		return fmt.Errorf("the check call to %s through the cluster's network: %w", passedHost, err)
	}
	if read == nil {
		return fmt.Errorf("the check call to %s through the cluster's network found no network %d", passedHost, network)
	}
	return nil
}

// checkKitUsesIt refuses a kit whose client does not share the system's transport, since its calls went out directly.
func (f *kitForward) checkKitUsesIt() error {
	if f == nil {
		return nil
	}
	if f.kitDials.Load() == 0 {
		return fmt.Errorf("none of the kit's calls to %s went through the cluster's network, so the update would prove nothing about them", passedHost)
	}
	say("the kit's own first calls went through the cluster's network")
	return nil
}

func (f *kitForward) stands() bool {
	select {
	case <-f.ended:
		return false
	default:
		return true
	}
}

// close sends the kit's later calls directly again and ends the forward's ssh.
func (f *kitForward) close() {
	if f == nil {
		return
	}
	runsOwn.Store(nil)
	f.routed.CloseIdleConnections()
	_ = f.ssh.Process.Kill()
	<-f.ended
}
