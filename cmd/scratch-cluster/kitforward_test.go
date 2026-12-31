// With -calls-through-cluster the kit's calls to Hetzner leave by the cluster's network or not at all, and the run's own calls leave directly.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/cloud"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	hetznerAPIHost = "api.hetzner.cloud"
	pinnedAPI      = "203.0.113.50"
	byTheNetwork   = pinnedAPI + " via 10.0.0.1 dev enp7s0 src 10.0.0.5 uid 0 \n    cache"
	defaultByGate  = `{"destination":"0.0.0.0/0","gateway":"10.0.0.4"}`
)

func networkJSON(routes string) string {
	return `{"id":3,"name":"net","ip_range":"10.0.0.0/16","routes":[` + routes + `],"subnets":[
		{"type":"cloud","ip_range":"10.0.0.0/24","network_zone":"eu-central","gateway":"10.0.0.1"}]}`
}

// clusterPath stands for the jump host, the gateways behind it and Hetzner's API, and records the calls that go past
// them; a direct call is answered, so one that slips out succeeds.
type clusterPath struct {
	api      *fakeHetzner
	server   *httptest.Server
	commands string
	blocked  atomic.Bool

	mu      sync.Mutex
	carried []string
	direct  int
}

// newClusterPath answers the jump host's reading of its route with route, and lets its forward stand unless refuses.
func newClusterPath(t *testing.T, route, routes string, refuses bool) *clusterPath {
	t.Helper()
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	require.NoError(t, os.MkdirAll(stateDir(label), 0o700))
	p := &clusterPath{api: newFakeHetzner(), commands: filepath.Join(t.TempDir(), "commands")}
	p.api.on("GET /networks", listOf("networks", networkJSON(routes)))
	p.api.on("GET /networks/3", ok(`{"network":`+networkJSON(routes)+`}`))
	p.api.on("GET /servers", listOf("servers", serverJSON(9, "mit7286-access", "mit7286")))
	p.serve(t)
	p.stubJumpHost(t, route, refuses)
	return p
}

// serve starts the API under Hetzner's name and has the process's direct dials to that name reach it.
func (p *clusterPath) serve(t *testing.T) {
	t.Helper()
	cert, key := certificatePair(t, hetznerAPIHost, time.Now().Add(48*time.Hour))
	pair, err := tls.X509KeyPair(cert, key)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(cert))
	p.server = httptest.NewUnstartedServer(p.api)
	p.server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	p.server.StartTLS()
	t.Cleanup(p.server.Close)

	system := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = system })
	transport := system.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == hetznerAPIHost+":443" {
			p.mu.Lock()
			p.direct++
			p.mu.Unlock()
			address = p.server.Listener.Addr().String()
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	http.DefaultTransport = transport
}

// stubJumpHost plays ssh: a command logs itself and reads route, and a forward stands once the test relays at its address.
func (p *clusterPath) stubJumpHost(t *testing.T, route string, refuses bool) {
	t.Helper()
	dir := t.TempDir()
	reading, asked, stands := filepath.Join(dir, "reading"), filepath.Join(dir, "asked"), filepath.Join(dir, "stands")
	require.NoError(t, os.WriteFile(reading, []byte(route), 0o600))
	pipes := map[string]*os.File{}
	for _, name := range []string{asked, stands} {
		require.NoError(t, syscall.Mkfifo(name, 0o600))
		pipe, err := os.OpenFile(name, os.O_RDWR, 0)
		require.NoError(t, err)
		t.Cleanup(func() { _ = pipe.Close() })
		pipes[name] = pipe
	}
	forward := `echo "$2" > ` + asked + "\n    read -r _ < " + stands + "\n    echo " + tunnelReady + "\n    exec sleep 600"
	if refuses {
		forward = "exit 255"
	}
	stubSSH(t, `case "$*" in
  *" -D "*)
    while [ "$1" != -D ]; do shift; done
    `+forward+` ;;
esac
echo "${!#}" >> `+p.commands+`
[ -s `+reading+` ] || { echo "Error: Nexthop has invalid gateway." >&2; exit 2; }
cat `+reading)
	go func() {
		address, err := bufio.NewReader(pipes[asked]).ReadString('\n')
		if err != nil {
			return
		}
		listener, err := net.Listen("tcp", strings.TrimSpace(address))
		if !assert.NoError(t, err, "relaying at the address the run gave ssh") {
			return
		}
		context.AfterFunc(t.Context(), func() { _ = listener.Close() })
		_, _ = io.WriteString(pipes[stands], "yes\n")
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go p.relay(conn)
		}
	}()
}

// relay answers one SOCKS5 connect to an IPv4 address as ssh does, only once the far side has connected.
func (p *clusterPath) relay(conn net.Conn) {
	defer conn.Close()
	greeting, request := make([]byte, 3), make([]byte, 10)
	if _, err := io.ReadFull(conn, greeting); err != nil {
		return
	}
	_, _ = conn.Write([]byte{5, 0})
	if _, err := io.ReadFull(conn, request); err != nil {
		return
	}
	target := netip.AddrPortFrom(netip.AddrFrom4([4]byte(request[4:8])), uint16(request[8])<<8|uint16(request[9]))
	p.mu.Lock()
	p.carried = append(p.carried, target.String())
	p.mu.Unlock()
	if p.blocked.Load() {
		_, _ = io.Copy(io.Discard, conn)
		return
	}
	far, err := net.Dial("tcp", p.server.Listener.Addr().String())
	if err != nil {
		return
	}
	defer far.Close()
	_, _ = conn.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})
	go p.pass(conn, far)
	p.pass(far, conn)
}

// pass drops what it reads once the gateways are blocked, and leaves both connections open.
func (p *clusterPath) pass(to, from net.Conn) {
	packet := make([]byte, 32<<10)
	for {
		n, err := from.Read(packet)
		if err != nil {
			return
		}
		if !p.blocked.Load() {
			_, _ = to.Write(packet[:n])
		}
	}
}

func (p *clusterPath) seen() (carried []string, direct int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string{}, p.carried...), p.direct
}

func (p *clusterPath) open(ctx context.Context, t *testing.T) (*kitForward, error) {
	t.Helper()
	forward, err := openKitForward(ctx, p.api.client(t), hetznerInputs(), netip.MustParseAddr(pinnedAPI))
	if err == nil {
		t.Cleanup(forward.close)
	}
	return forward, err
}

// kitCall sends one call to Hetzner by the client the kit's own operator uses.
func kitCall(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+hetznerAPIHost+"/v1/networks/3", nil)
	if err != nil {
		return err
	}
	resp, err := cloud.HTTPClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func TestOpenKitForward_CarriesTheKitsCallsToThePinnedAddressAndMovesNoOtherRoute(t *testing.T) {
	path := newClusterPath(t, byTheNetwork, defaultByGate, false)
	_, err := path.open(t.Context(), t)
	require.NoError(t, err)

	err = kitCall(t.Context())

	require.NoError(t, err, "the kit's call through the forward, under Hetzner's own certificate name")
	carried, direct := path.seen()
	assert.Equal(t, []string{pinnedAPI + ":443", pinnedAPI + ":443"}, carried, "the run's check call and then the kit's, by address and not by name")
	assert.Zero(t, direct, "calls to Hetzner that went out directly")
	commands, err := os.ReadFile(path.commands)
	require.NoError(t, err)
	assert.Equal(t, "ip route replace blackhole 203.0.113.50/32 metric 4096 && ip route replace 203.0.113.50/32 via 10.0.0.1 && "+
		"ip -4 route get 203.0.113.50\n", string(commands), "what the jump host ran, which leaves the route of the ssh session alone")
}

func TestOpenKitForward_HangsTheKitsCallsAndSendsNoneDirectlyOnceNothingPassesTheGateways(t *testing.T) {
	path := newClusterPath(t, byTheNetwork, defaultByGate, false)
	_, err := path.open(t.Context(), t)
	require.NoError(t, err)
	require.NoError(t, kitCall(t.Context()), "a call before the gateways stop, whose connection stays open")
	before, _ := path.seen()

	path.blocked.Store(true)

	for _, connection := range []string{"the connection that was open", "a new connection"} {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		err := kitCall(ctx)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded, "a call on %s waits until its own deadline", connection)
	}
	carried, direct := path.seen()
	assert.Greater(t, len(carried), len(before), "the second call tried a new connection through the forward")
	assert.Zero(t, direct, "calls to Hetzner that went out directly")
}

func TestOpenKitForward_LeavesTheRunsOwnCallsDirectSoItCanRepairABrokenCluster(t *testing.T) {
	path := newClusterPath(t, byTheNetwork, defaultByGate, false)
	_, err := path.open(t.Context(), t)
	require.NoError(t, err)
	before, _ := path.seen()
	path.blocked.Store(true)

	network, _, err := hetzner(hetznerInputs()).Network.GetByID(t.Context(), 3)

	require.NoError(t, err, "the run's own call while nothing passes the gateways")
	assert.Equal(t, "net", network.Name)
	carried, direct := path.seen()
	assert.Equal(t, before, carried, "the run's own call used the forward")
	assert.Equal(t, 1, direct, "the run's own calls that went out directly")
}

func TestKitForward_SendsTheKitsCallsDirectlyAgainAndEndsItsSSHOnceItCloses(t *testing.T) {
	path := newClusterPath(t, byTheNetwork, defaultByGate, false)
	forward, err := path.open(t.Context(), t)
	require.NoError(t, err)
	require.NoError(t, kitCall(t.Context()))
	before, _ := path.seen()

	forward.close()

	require.NoError(t, kitCall(t.Context()), "a call after the forward closed")
	carried, direct := path.seen()
	assert.Equal(t, before, carried, "a call used the closed forward")
	assert.Equal(t, 1, direct, "calls that went out directly after the close")
	assert.NotNil(t, forward.ssh.ProcessState, "the ssh that held the forward ended")
}

func TestOpenKitForward_RefusesAPathItCannotShowToLeaveThroughAGateway(t *testing.T) {
	for name, c := range map[string]struct {
		route, routes string
		refuses       bool
		apiAnswer     *hetznerAnswer
		refusal       string
	}{
		"the jump host sends the calls out by its own public address": {route: pinnedAPI + " via 172.31.1.1 dev eth0 src 198.51.100.9 uid 0",
			routes: defaultByGate, refusal: "via 172.31.1.1"},
		"the calls keep a public source address": {route: pinnedAPI + " via 10.0.0.1 dev enp7s0 src 198.51.100.9 uid 0",
			routes: defaultByGate, refusal: "src 198.51.100.9"},
		"the jump host drops the calls":     {route: "RTNETLINK answers: Invalid argument", routes: defaultByGate, refusal: "Invalid argument"},
		"the jump host refuses the route":   {routes: defaultByGate, refusal: "Nexthop has invalid gateway"},
		"the network has no default route":  {route: byTheNetwork, refusal: "no default route"},
		"the forward does not stand":        {route: byTheNetwork, routes: defaultByGate, refuses: true, refusal: "ended before its forward stood"},
		"Hetzner refuses the run's own key": {route: byTheNetwork, routes: defaultByGate, apiAnswer: &hetznerAnswer{http.StatusUnauthorized, `{"error":{"code":"unauthorized","message":"no"}}`}, refusal: "check call"},
	} {
		t.Run(name, func(t *testing.T) {
			path := newClusterPath(t, c.route, c.routes, c.refuses)
			if c.apiAnswer != nil {
				path.api.on("GET /networks/3", *c.apiAnswer)
			}

			_, err := path.open(t.Context(), t)

			require.ErrorContains(t, err, c.refusal, "openKitForward with the reading %q", c.route)
		})
	}
}

func TestOpenKitForward_RefusesAForwardWhoseCheckCallNobodyAnswers(t *testing.T) {
	path := newClusterPath(t, byTheNetwork, defaultByGate, false)
	path.blocked.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	_, err := path.open(ctx, t)

	require.ErrorContains(t, err, "check call", "a forward with nothing passing the gateways")
	_, direct := path.seen()
	assert.Zero(t, direct, "a check call that went out directly would pass for an answer")
}

func TestKitForward_RefusesAKitThatSentItNoCall(t *testing.T) {
	path := newClusterPath(t, byTheNetwork, defaultByGate, false)
	forward, err := path.open(t.Context(), t)
	require.NoError(t, err)

	unused := forward.checkKitUsesIt()
	require.NoError(t, kitCall(t.Context()))
	used := forward.checkKitUsesIt()

	assert.ErrorContains(t, unused, "none of the kit's calls", "only the run's own check call went through")
	assert.NoError(t, used, "the kit sent a call through the forward")
}

func TestStartForward_EndsWithinAMinuteOfLosingTheJumpHost(t *testing.T) {
	options := filepath.Join(t.TempDir(), "options")
	stubSSH(t, `echo "$*" > `+options+"\necho "+tunnelReady+"\nexec sleep 600")

	forward, err := startForward(t.Context(), jumpHost{address: "203.0.113.9"}, "-D", "127.0.0.1:1")

	require.NoError(t, err)
	defer endForward(forward)
	given, err := os.ReadFile(options)
	require.NoError(t, err)
	assert.Contains(t, string(given), "-o ServerAliveInterval=15 -o ServerAliveCountMax=4", "what ssh was started with")
}

func TestKitForward_KnowsWhenItsSSHHasEnded(t *testing.T) {
	path := newClusterPath(t, byTheNetwork, defaultByGate, false)
	forward, err := path.open(t.Context(), t)
	require.NoError(t, err)
	standing := forward.stands()

	require.NoError(t, forward.ssh.Process.Kill())
	<-forward.ended

	assert.True(t, standing, "the forward before its ssh ended")
	assert.False(t, forward.stands(), "the forward after its ssh ended")
}

func TestKitFailures_AsksAgainAfterATemporaryErrorAsAnOperatorsCallerDoes(t *testing.T) {
	temporary := fmt.Errorf("the kit's Ensure: %w", &net.OpError{Op: "dial", Err: errors.New("connection timed out")})
	synctest.Test(t, func(t *testing.T) {
		failures := kitFailures{through: &kitForward{ended: make(chan struct{})}}
		began := time.Now()
		var asked []time.Duration
		for range 5 {
			require.NoError(t, failures.next(t.Context(), temporary))
			asked = append(asked, time.Since(began))
		}

		last := failures.next(t.Context(), temporary)

		assert.Equal(t, []time.Duration{time.Second, 3 * time.Second, 7 * time.Second, 15 * time.Second, 30 * time.Second}, asked,
			"when the kit was asked again")
		require.ErrorIs(t, last, temporary, "the sixth failure in a row ends the run")
		assert.ErrorContains(t, last, "6 times in a row")
		failures.answered()
		assert.NoError(t, failures.next(t.Context(), temporary), "a failure after the kit answered counts as the first")
	})
}

func TestKitFailures_EndsTheRunAtOnceWhenAskingAgainProvesNothing(t *testing.T) {
	timeout := errors.New("connection timed out")
	ended := make(chan struct{})
	close(ended)
	for name, c := range map[string]struct {
		through *kitForward
		err     error
		says    string
	}{
		"a run whose calls leave directly":     {nil, timeout, "connection timed out"},
		"a refusal, which stands":              {&kitForward{ended: make(chan struct{})}, handler.Refuse("invalid-param", "no such type"), "no such type"},
		"a forward whose ssh ended, which cut": {&kitForward{ended: ended}, timeout, "says nothing about the cluster"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				began := time.Now()

				err := (&kitFailures{through: c.through}).next(t.Context(), c.err)

				require.ErrorIs(t, err, c.err)
				assert.ErrorContains(t, err, c.says)
				assert.Zero(t, time.Since(began), "the wait before the run ended")
			})
		})
	}
}

func TestRun_RefusesCallsThroughAClusterThatNoEarlierRunLeftStanding(t *testing.T) {
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	system := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = system })
	http.DefaultTransport = roundTrip(func(req *http.Request) (*http.Response, error) {
		return nil, errors.New("the run called " + req.URL.Host)
	})
	in := hetznerInputs()
	in.callsThroughCluster = true

	err := run(t.Context(), in)

	var refused *refusal
	require.ErrorAs(t, err, &refused, "run with no cluster built under the label")
	assert.Contains(t, err.Error(), "no earlier run left a standing cluster")
}

func TestCLI_TakesCallsThroughTheClusterOnlyForARunThatUpdatesIt(t *testing.T) {
	for name, c := range map[string]struct {
		flags []string
		code  int
	}{
		"an update":                    {[]string{"-tools-image", testToolsImage}, exitOK},
		"an update with its readings":  {[]string{"-tools-image", testToolsImage, "-every-location", "-update-readings"}, exitOK},
		"a teardown":                   {[]string{"-teardown"}, exitRefused},
		"a stage of recovery practice": {[]string{"-recovery-practice", "judge"}, exitRefused},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got inputs

			code := cli(append([]string{"-label", "mit7286", "-calls-through-cluster"}, c.flags...), envWithout(), &stderr,
				func(_ context.Context, in inputs) error {
					got = in
					return nil
				})

			require.Equal(t, c.code, code, "the exit code of %v; stderr: %s", c.flags, stderr.String())
			assert.Equal(t, c.code == exitOK, got.callsThroughCluster, "whether the run started with the calls through the cluster")
			if c.code == exitRefused {
				assert.Contains(t, stderr.String(), "-calls-through-cluster", "the refusal names the flag")
			}
		})
	}
}
