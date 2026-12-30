package robotclustertest

import (
	"context"
	"net/http"
	"strings"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/helpers/mailbox"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// Providers answers every call of an instance InstanceSending made: it carries out the Hetzner Cloud call a request's
// context holds, and sends any other request to the fake it names.
var Providers http.RoundTripper = providers{}

type providers struct{}

func (providers) RoundTrip(r *http.Request) (*http.Response, error) {
	if call, ok := r.Context().Value(cloudCall{}).(func()); ok {
		call()
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
	}
	return http.DefaultTransport.RoundTrip(r)
}

// InstanceSending is another instance of the operator beside the Env's own, whose every call to Hetzner Cloud, Robot,
// GitHub and the platform's mailboxes goes through rt, which ends in Providers. It shares no memory with another, so it
// mints its own cluster keys, keeps its own pace, and has its own address of GitHub, by which block-kit remembers blobs.
func (e *Env) InstanceSending(rt http.RoundTripper) *robotcluster.Cluster {
	e.T.Helper()
	own := e.Config
	robotFront, gitHubFront := e.front(e.Robot.URL, rt), e.front(e.GitHub.server.URL, rt)
	e.instances++
	cfg := own
	cfg.MintSecrets = testutil.SharedSecretsOf(e.instances)
	cfg.CloudAPI = func(token string) controlplane.API { return carriedCloud{API: own.CloudAPI(token), rt: rt} }
	cfg.RobotClient = func(string, string) *robot.Client { return e.Robot.ClientAt(robotFront) }
	cfg.GitHubClient = e.gitHubAt(gitHubFront)
	cfg.Mailboxes = func(_ context.Context, subID string) (robot.Mailboxes, error) {
		return mailbox.Platform{BaseURL: e.Mail.URL, Subscription: subID, Token: e.Mail.Token, HTTPClient: &http.Client{Transport: rt}}, nil
	}
	return robotcluster.New(cfg)
}

// cloudCall is the context key of the Hetzner Cloud call a request stands for.
type cloudCall struct{}

// carriedCloud sends each call that changes the project, and each list, through rt; the reads it leaves out decide no
// create or delete of a cluster no one replaces a server of.
type carriedCloud struct {
	controlplane.API
	rt http.RoundTripper
}

func carry[T any](ctx context.Context, c carriedCloud, path string, call func() (T, error)) (T, error) {
	var out, none T
	err := ctx.Err()
	if err != nil {
		return none, err
	}
	req, bad := http.NewRequestWithContext(context.WithValue(ctx, cloudCall{}, func() { out, err = call() }), http.MethodPost, "https://hetzner.test"+path, nil)
	if bad != nil {
		return none, bad
	}
	if _, lost := c.rt.RoundTrip(req); lost != nil {
		return none, lost
	}
	return out, err
}

// Changes sends through rt each call that changes a provider, and any other straight to Providers, as it does a git
// blob, which no branch names until a commit does.
func Changes(rt http.RoundTripper) http.RoundTripper { return changes{rt} }

type changes struct{ through http.RoundTripper }

func (c changes) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodGet || r.URL.Path == cloudLists || strings.HasSuffix(r.URL.Path, "/git/blobs") {
		return Providers.RoundTrip(r)
	}
	return c.through.RoundTrip(r)
}

const (
	// cloudLists is the path of a request that stands for a list of the project's resources.
	cloudLists = "/lists"
	// serverDeletes is the path of a request that stands for a server's delete.
	serverDeletes = "/server-deletes"
)

func list[T any](ctx context.Context, c carriedCloud, call func(context.Context, string) ([]T, error), sel string) ([]T, error) {
	return carry(ctx, c, cloudLists, func() ([]T, error) { return call(ctx, sel) })
}

func (c carriedCloud) act(ctx context.Context, call func() error) error {
	_, err := carry(ctx, c, "", func() (struct{}, error) { return struct{}{}, call() })
	return err
}

func (c carriedCloud) ListServers(ctx context.Context, sel string) ([]controlplane.Server, error) {
	return list(ctx, c, c.API.ListServers, sel)
}

func (c carriedCloud) ListNetworks(ctx context.Context, sel string) ([]controlplane.Network, error) {
	return list(ctx, c, c.API.ListNetworks, sel)
}

func (c carriedCloud) ListFirewalls(ctx context.Context, sel string) ([]controlplane.Firewall, error) {
	return list(ctx, c, c.API.ListFirewalls, sel)
}

func (c carriedCloud) ListLoadBalancers(ctx context.Context, sel string) ([]controlplane.LoadBalancer, error) {
	return list(ctx, c, c.API.ListLoadBalancers, sel)
}

func (c carriedCloud) ListSnapshots(ctx context.Context, sel string) ([]controlplane.Snapshot, error) {
	return list(ctx, c, c.API.ListSnapshots, sel)
}

// CreateServers carries one call for each server, as Hetzner takes no two in one.
func (c carriedCloud) CreateServers(ctx context.Context, specs ...controlplane.ServerSpec) ([]controlplane.Server, error) {
	var all []controlplane.Server
	for _, spec := range specs {
		created, err := carry(ctx, c, "", func() ([]controlplane.Server, error) { return c.API.CreateServers(ctx, spec) })
		if all = append(all, created...); err != nil {
			return all, err
		}
	}
	return all, nil
}

func (c carriedCloud) CreateNetwork(ctx context.Context, spec controlplane.NetworkSpec) (controlplane.Network, error) {
	return carry(ctx, c, "", func() (controlplane.Network, error) { return c.API.CreateNetwork(ctx, spec) })
}

func (c carriedCloud) CreateFirewall(ctx context.Context, spec controlplane.FirewallSpec) (controlplane.Firewall, error) {
	return carry(ctx, c, "", func() (controlplane.Firewall, error) { return c.API.CreateFirewall(ctx, spec) })
}

func (c carriedCloud) CreateLoadBalancer(ctx context.Context, spec controlplane.LoadBalancerSpec) (controlplane.LoadBalancer, error) {
	return carry(ctx, c, "", func() (controlplane.LoadBalancer, error) { return c.API.CreateLoadBalancer(ctx, spec) })
}

func (c carriedCloud) StartSnapshot(ctx context.Context, server int64, spec controlplane.SnapshotSpec) (controlplane.Snapshot, error) {
	return carry(ctx, c, "", func() (controlplane.Snapshot, error) { return c.API.StartSnapshot(ctx, server, spec) })
}

func (c carriedCloud) AttachServerToNetwork(ctx context.Context, server, network int64, ip string) error {
	return c.act(ctx, func() error { return c.API.AttachServerToNetwork(ctx, server, network, ip) })
}

func (c carriedCloud) DetachServerFromNetwork(ctx context.Context, server, network int64) error {
	return c.act(ctx, func() error { return c.API.DetachServerFromNetwork(ctx, server, network) })
}

func (c carriedCloud) SetAliasIPs(ctx context.Context, server, network int64, ips []string) error {
	return c.act(ctx, func() error { return c.API.SetAliasIPs(ctx, server, network, ips) })
}

func (c carriedCloud) PowerOnServer(ctx context.Context, id int64) error {
	return c.act(ctx, func() error { return c.API.PowerOnServer(ctx, id) })
}

func (c carriedCloud) PowerOffServer(ctx context.Context, id int64) error {
	return c.act(ctx, func() error { return c.API.PowerOffServer(ctx, id) })
}

func (c carriedCloud) DeleteServer(ctx context.Context, id int64) error {
	_, err := carry(ctx, c, serverDeletes, func() (struct{}, error) { return struct{}{}, c.API.DeleteServer(ctx, id) })
	return err
}

func (c carriedCloud) SetServerLabels(ctx context.Context, id int64, labels map[string]string) error {
	return c.act(ctx, func() error { return c.API.SetServerLabels(ctx, id, labels) })
}

func (c carriedCloud) SetNetworkLabels(ctx context.Context, id int64, labels map[string]string) error {
	return c.act(ctx, func() error { return c.API.SetNetworkLabels(ctx, id, labels) })
}

func (c carriedCloud) AddRoute(ctx context.Context, network int64, r controlplane.Route) error {
	return c.act(ctx, func() error { return c.API.AddRoute(ctx, network, r) })
}

func (c carriedCloud) DeleteRoute(ctx context.Context, network int64, r controlplane.Route) error {
	return c.act(ctx, func() error { return c.API.DeleteRoute(ctx, network, r) })
}

func (c carriedCloud) AddVSwitchSubnet(ctx context.Context, network, vswitch int64, ipRange string) error {
	return c.act(ctx, func() error { return c.API.AddVSwitchSubnet(ctx, network, vswitch, ipRange) })
}

func (c carriedCloud) DeleteSubnet(ctx context.Context, network int64, ipRange string) error {
	return c.act(ctx, func() error { return c.API.DeleteSubnet(ctx, network, ipRange) })
}

func (c carriedCloud) DeleteNetwork(ctx context.Context, id int64) error {
	return c.act(ctx, func() error { return c.API.DeleteNetwork(ctx, id) })
}

func (c carriedCloud) DeleteFirewall(ctx context.Context, id int64) error {
	return c.act(ctx, func() error { return c.API.DeleteFirewall(ctx, id) })
}

func (c carriedCloud) AttachLoadBalancerToNetwork(ctx context.Context, id, network int64, ip string) error {
	return c.act(ctx, func() error { return c.API.AttachLoadBalancerToNetwork(ctx, id, network, ip) })
}

func (c carriedCloud) DisableLoadBalancerPublicInterface(ctx context.Context, id int64) error {
	return c.act(ctx, func() error { return c.API.DisableLoadBalancerPublicInterface(ctx, id) })
}

func (c carriedCloud) AddLoadBalancerService(ctx context.Context, id int64, service controlplane.Service) error {
	return c.act(ctx, func() error { return c.API.AddLoadBalancerService(ctx, id, service) })
}

func (c carriedCloud) AddLoadBalancerTarget(ctx context.Context, id int64, sel string) error {
	return c.act(ctx, func() error { return c.API.AddLoadBalancerTarget(ctx, id, sel) })
}

func (c carriedCloud) AddLoadBalancerIPTarget(ctx context.Context, id int64, ip string) error {
	return c.act(ctx, func() error { return c.API.AddLoadBalancerIPTarget(ctx, id, ip) })
}

func (c carriedCloud) RemoveLoadBalancerIPTarget(ctx context.Context, id int64, ip string) error {
	return c.act(ctx, func() error { return c.API.RemoveLoadBalancerIPTarget(ctx, id, ip) })
}

func (c carriedCloud) RemoveLoadBalancerTarget(ctx context.Context, id int64, sel string) error {
	return c.act(ctx, func() error { return c.API.RemoveLoadBalancerTarget(ctx, id, sel) })
}

func (c carriedCloud) DeleteLoadBalancer(ctx context.Context, id int64) error {
	return c.act(ctx, func() error { return c.API.DeleteLoadBalancer(ctx, id) })
}

func (c carriedCloud) DeleteSnapshot(ctx context.Context, id int64) error {
	return c.act(ctx, func() error { return c.API.DeleteSnapshot(ctx, id) })
}
