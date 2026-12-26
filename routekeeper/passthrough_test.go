package routekeeper_test

import (
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/routekeeper"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

var gateway = netip.MustParseAddr("127.0.0.1")

// passingTo is a gateway's port, passed on to a server whose certificate names host and which answers with the host asked for.
func passingTo(t *testing.T, host string) routekeeper.Passthrough {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, r.Host) }))
	config, roots := testutil.ServerTLS(t, host)
	server.TLS = config
	server.StartTLS()
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	port, err := strconv.Atoi(address.Port())
	require.NoError(t, err)
	return routekeeper.Passthrough{Port: port, Roots: roots}
}

func TestPassthrough_AGatewayAnswersOnlyWhenItPassesItsPortOnToHetznersCloudAPI(t *testing.T) {
	hetzner, another := passingTo(t, "api.hetzner.cloud"), passingTo(t, "another.example")

	assert.NoError(t, hetzner.Answers(t.Context(), gateway))
	assert.ErrorContains(t, another.Answers(t.Context(), gateway), "another.example")
	assert.Error(t, hetzner.Answers(t.Context(), netip.MustParseAddr("127.0.0.2")), "a gateway where nothing listens")
}

func TestPassthrough_AClientsCallToHetznersEndpointGoesThroughItsGateway(t *testing.T) {
	hetzner := passingTo(t, "api.hetzner.cloud")

	response, err := hetzner.Client(gateway).Get(controlplane.Endpoint)

	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	assert.Equal(t, "api.hetzner.cloud", string(body), "the host the call names")
}

func TestPassthrough_WatchReturnsOnlyOnceTheGatewayDropsItsConnection(t *testing.T) {
	config, roots := testutil.ServerTLS(t, "api.hetzner.cloud")
	listener, err := tls.Listen("tcp", gateway.String()+":0", config)
	require.NoError(t, err)
	defer listener.Close()
	hetzner := routekeeper.Passthrough{Port: listener.Addr().(*net.TCPAddr).Port, Roots: roots}
	returned := make(chan struct{})
	go func() {
		hetzner.Watch(t.Context(), gateway)
		close(returned)
	}()
	connection, err := listener.Accept()
	require.NoError(t, err)
	require.NoError(t, connection.(*tls.Conn).HandshakeContext(t.Context()))
	select {
	case <-returned:
		require.Fail(t, "the watch returned while its connection stood")
	case <-time.After(200 * time.Millisecond):
	}

	require.NoError(t, connection.Close())

	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the watch outlived its connection")
	}
}
