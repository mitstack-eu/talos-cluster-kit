// route-keeper runs the keeper of a cluster's default route from its pod on a control-plane node.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/routekeeper"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	accountToken = "service-account-token-0123456789"
	cloudToken   = "hetzner-token-0123456789abcdef0123456789abcdef"
	selector     = "mitstack.dev/block=a-block,mitstack.dev/subscription=sub_0123"
	down, up     = "127.0.0.2", "127.0.0.1"
)

// hetzner answers for the one network, routed via the gateway that is down, and records each call that changes it. It
// stands beside cloudtest's Fake, which takes no gateway on the loopback addresses the keeper dials here.
type hetzner struct {
	mu      sync.Mutex
	gateway string
	// limited has every call refused for the project's rate limit, and refused counts them.
	limited bool
	refused int
	changes []string
	tokens  map[string]bool
	moved   func()
}

func (h *hetzner) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tokens[r.Header.Get("Authorization")] = true
	w.Header().Set("Content-Type", "application/json")
	if h.limited {
		h.refused++
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error": {"code": "rate_limit_exceeded", "message": "limit reached"}}`)
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/v1/networks" && r.URL.Query().Get("label_selector") == selector {
		routes := []map[string]string{}
		if h.gateway != "" {
			routes = append(routes, map[string]string{"destination": "0.0.0.0/0", "gateway": h.gateway})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"networks": []any{map[string]any{"id": 7, "name": "shop", "ip_range": "127.0.0.0/8", "routes": routes}}})
		return
	}
	body, _ := io.ReadAll(r.Body)
	h.changes = append(h.changes, r.Method+" "+r.URL.Path+" "+string(bytes.TrimSpace(body)))
	h.gateway = ""
	if r.URL.Path == "/v1/networks/7/actions/add_route" {
		h.gateway = up
		h.moved()
	}
	_, _ = io.WriteString(w, `{"action": {"id": 1, "status": "success", "command": "a_change", "progress": 100, "resources": []}}`)
}

// kubernetes answers the keeper's own reads of the token's Secret and grants it the lock.
func kubernetes(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Header.Get("Authorization") != "Bearer "+accountToken:
			w.WriteHeader(http.StatusUnauthorized)
		case r.URL.Path == "/api/v1/namespaces/kube-system/secrets/"+components.AutoscalerSecret:
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{
				components.AutoscalerTokenItem: base64.StdEncoding.EncodeToString([]byte(cloudToken))}})
		case r.Method == http.MethodPost && r.URL.Path == "/apis/coordination.k8s.io/v1/namespaces/kube-system/leases":
			w.WriteHeader(http.StatusCreated)
			_, _ = io.Copy(w, r.Body)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// podBehindGatewaysTo is a keeper's pod whose gateways pass their port on to cloud, behind a certificate naming host.
func podBehindGatewaysTo(t *testing.T, cloud *hetzner, host string, log io.Writer) pod {
	t.Helper()
	server := httptest.NewUnstartedServer(cloud)
	config, roots := testutil.ServerTLS(t, host)
	server.TLS = config
	server.StartTLS()
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	port, err := strconv.Atoi(address.Port())
	require.NoError(t, err)
	api := kubernetes(t)
	return pod{
		kubernetes: routekeeper.Kubernetes{URL: api.URL, HTTP: api.Client(), Token: func() (string, error) { return accountToken, nil }},
		name:       "route-keeper-a",
		gateways:   routekeeper.Passthrough{Port: port, Roots: roots},
		limit:      &routekeeper.Pause{Now: time.Now},
		retry:      func(int) time.Duration { return time.Millisecond },
		log:        log,
	}
}

func TestRun_SendsHetznerOneCallWhenItsRateLimitRefusesThat(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	cloud := &hetzner{gateway: up, limited: true, tokens: map[string]bool{}}
	var log bytes.Buffer
	keeper := podBehindGatewaysTo(t, cloud, "api.hetzner.cloud", &log)

	code := run(ctx, []string{"--selector", selector, "--gateways", up}, keeper)

	require.Zero(t, code)
	cloud.mu.Lock()
	defer cloud.mu.Unlock()
	assert.Equal(t, 1, cloud.refused, "the calls of four seconds, within the first pause")
	assert.Contains(t, log.String(), "rate limit")
}

func TestRun_MovesTheRouteThroughAGatewayThatIsUpWithTheClustersTokenAndLogsNoToken(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cloud := &hetzner{gateway: down, tokens: map[string]bool{}, moved: cancel}
	var log bytes.Buffer
	keeper := podBehindGatewaysTo(t, cloud, "api.hetzner.cloud", &log)

	code := run(ctx, []string{"--selector", selector, "--gateways", down + "," + up}, keeper)

	require.Zero(t, code, log.String())
	cloud.mu.Lock()
	defer cloud.mu.Unlock()
	assert.Equal(t, []string{
		`POST /v1/networks/7/actions/delete_route {"destination":"0.0.0.0/0","gateway":"` + down + `"}`,
		`POST /v1/networks/7/actions/add_route {"destination":"0.0.0.0/0","gateway":"` + up + `"}`,
	}, cloud.changes, "every call that changes the project")
	assert.Equal(t, []string{"Bearer " + cloudToken}, slices.Collect(maps.Keys(cloud.tokens)), "the token each call carried")
	assert.Contains(t, log.String(), down, "the log names the gateway that failed")
	assert.NotContains(t, log.String(), cloudToken)
	assert.NotContains(t, log.String(), accountToken)
}

func TestRun_SendsNoTokenThroughAGatewayThatPassesItsPortToAnotherServerThanHetzners(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	cloud := &hetzner{gateway: down, tokens: map[string]bool{}}
	var log bytes.Buffer
	keeper := podBehindGatewaysTo(t, cloud, "another.example", &log)

	code := run(ctx, []string{"--selector", selector, "--gateways", up}, keeper)

	require.Zero(t, code)
	assert.Contains(t, log.String(), "certificate is valid for another.example, not api.hetzner.cloud")
	assert.Empty(t, cloud.tokens, "the tokens that server was sent")
}

func TestRun_RefusesArgumentsThatNameNoClusterOrNoGateway(t *testing.T) {
	for name, args := range map[string][]string{
		"no selector":               {"--gateways", up},
		"no gateway":                {"--selector", selector},
		"a gateway with no address": {"--selector", selector, "--gateways", up + ",gateway-1"},
	} {
		var log bytes.Buffer

		code := run(t.Context(), args, pod{log: &log})

		assert.Equal(t, exitUsage, code, name)
		assert.Contains(t, log.String(), "route-keeper: ", name)
	}
}

func TestParse_ReadsTheArgumentsTheKeepersDaemonSetGivesIt(t *testing.T) {
	gateways := []netip.Addr{netip.MustParseAddr("10.0.0.2"), netip.MustParseAddr("10.0.0.248")}
	manifest, err := components.RouteKeeper(components.RouteKeeperInputs{Selector: selector, Gateways: gateways}, testutil.ToolsImage)
	require.NoError(t, err)
	container := testutil.Item(t, testutil.Named(t, testutil.Documents(t, manifest.Bytes), "DaemonSet", components.RouteKeeperName),
		components.RouteKeeperName, "spec", "template", "spec", "containers")
	var args []string
	for _, arg := range testutil.ListOf(container["args"]) {
		args = append(args, arg.(string))
	}

	got, err := parse(args, io.Discard)

	require.NoError(t, err)
	assert.Equal(t, cluster{selector: selector, gateways: gateways}, got)
}
