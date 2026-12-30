package robotclustertest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/require"
)

// AfterReadOf restarts the cluster on a Hetzner client that runs meanwhile after each answer on how server stands, the
// plane's last read before it commits a member removal. An instance that meanwhile starts has the client without it.
func (e *Env) AfterReadOf(server int64, meanwhile func()) {
	e.interpose(func(api controlplane.API, run func()) controlplane.API {
		return afterRead{API: api, server: server, run: run}
	}, meanwhile)
}

// BeforeOrderOf is AfterReadOf for the moment before Hetzner takes the order of a server of role.
func (e *Env) BeforeOrderOf(role controlplane.Role, meanwhile func()) {
	e.interpose(func(api controlplane.API, run func()) controlplane.API {
		return beforeOrder{API: api, role: role, run: run}
	}, meanwhile)
}

func (e *Env) interpose(wrap func(controlplane.API, func()) controlplane.API, meanwhile func()) {
	cloudAPI := e.Config.CloudAPI
	e.Config.CloudAPI = func(token string) controlplane.API {
		return wrap(cloudAPI(token), func() {
			e.Config.CloudAPI = cloudAPI
			meanwhile()
		})
	}
	e.Restart()
}

// BeforeVSwitchOrder has a second instance, which every later call reaches, run meanwhile before the first orders a vSwitch.
func (e *Env) BeforeVSwitchOrder(meanwhile func()) {
	first := e.InstanceThrough(beforeVSwitchOrder(func() {
		e.Restart()
		meanwhile()
	}))
	e.Cluster, e.hooks = first, nil
}

// InstanceThrough is another instance of the operator beside the Env's own, whose every Robot call goes through rt.
func (e *Env) InstanceThrough(rt http.RoundTripper) *robotcluster.Cluster {
	e.T.Helper()
	front := e.front(e.Robot.URL, rt)
	cfg := e.Config
	cfg.RobotClient = func(string, string) *robot.Client { return e.Robot.ClientAt(front) }
	return robotcluster.New(cfg)
}

// front is the address of a proxy to the fake at address that sends each call through rt.
func (e *Env) front(address string, rt http.RoundTripper) string {
	e.T.Helper()
	at, err := url.Parse(address)
	require.NoError(e.T, err, "the fake's address")
	proxy := httputil.NewSingleHostReverseProxy(at)
	proxy.Transport = rt
	// A call rt gives no answer to ends as a dropped connection, as it would without the proxy.
	proxy.ErrorHandler = func(http.ResponseWriter, *http.Request, error) { panic(http.ErrAbortHandler) }
	front := httptest.NewServer(proxy)
	e.T.Cleanup(front.Close)
	return front.URL
}

type beforeVSwitchOrder func()

func (run beforeVSwitchOrder) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPost && r.URL.Path == "/vswitch" {
		run()
	}
	return http.DefaultTransport.RoundTrip(r)
}

type afterRead struct {
	controlplane.API
	server int64
	run    func()
}

func (a afterRead) GetServer(ctx context.Context, id int64) (controlplane.Server, bool, error) {
	server, found, err := a.API.GetServer(ctx, id)
	if id == a.server {
		a.run()
	}
	return server, found, err
}

type beforeOrder struct {
	controlplane.API
	role controlplane.Role
	run  func()
}

func (b beforeOrder) CreateServers(ctx context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	if specs[0].Labels[controlplane.KeyRole] == string(b.role) {
		b.run()
	}
	return b.API.CreateServers(ctx, specs...)
}
