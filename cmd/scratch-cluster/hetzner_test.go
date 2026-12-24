// The run reuses only Hetzner resources that carry its label, orders a type Hetzner sells, deletes a firewall once Hetzner detaches it, and reads its ingress load balancer's address.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type hetznerAnswer struct {
	status int
	body   string
}

// fakeHetzner answers each "METHOD /path" from its queue, repeating the last answer, and records every call in order.
type fakeHetzner struct {
	mu      sync.Mutex
	answers map[string][]hetznerAnswer
	calls   []string
	bodies  map[string][]byte
	queries map[string]url.Values
}

func newFakeHetzner() *fakeHetzner {
	return &fakeHetzner{answers: map[string][]hetznerAnswer{}, bodies: map[string][]byte{}, queries: map[string]url.Values{}}
}

func (f *fakeHetzner) on(route string, answers ...hetznerAnswer) { f.answers[route] = answers }

func (f *fakeHetzner) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	route := r.Method + " " + strings.TrimPrefix(r.URL.Path, "/v1")
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.calls = append(f.calls, route)
	f.bodies[route] = body
	f.queries[route] = r.URL.Query()
	queue := f.answers[route]
	answer := hetznerAnswer{http.StatusNotFound, `{"error":{"code":"not_found","message":"the fake holds no ` + route + `"}}`}
	if route == "GET /actions" {
		var done []string
		for _, id := range r.URL.Query()["id"] {
			done = append(done, strings.Replace(actionJSON(0, "success"), `"id":0`, `"id":`+id, 1))
		}
		answer = listOf("actions", done...)
	} else if len(queue) > 0 {
		answer = queue[0]
		if len(queue) > 1 {
			f.answers[route] = queue[1:]
		}
	}
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(answer.status)
	_, _ = io.WriteString(w, answer.body)
}

func (f *fakeHetzner) client(t *testing.T) *hcloud.Client {
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return hcloud.NewClient(hcloud.WithToken("hetzner-token"), hcloud.WithEndpoint(srv.URL+"/v1"),
		hcloud.WithPollOpts(hcloud.PollOpts{BackoffFunc: hcloud.ConstantBackoff(time.Millisecond)}))
}

func (f *fakeHetzner) count(route string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c == route {
			n++
		}
	}
	return n
}

func (f *fakeHetzner) sent(route string) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bodies[route]
}

func (f *fakeHetzner) asked(route string) url.Values {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.queries[route]
}

func ok(body string) hetznerAnswer { return hetznerAnswer{http.StatusOK, body} }

func listOf(key string, items ...string) hetznerAnswer {
	return ok(fmt.Sprintf(`{%q:[%s],"meta":{"pagination":{"page":1,"per_page":50,"last_page":1,"total_entries":%d}}}`,
		key, strings.Join(items, ","), len(items)))
}

func hetznerError(status int, code string) hetznerAnswer {
	return hetznerAnswer{status, fmt.Sprintf(`{"error":{"code":%q,"message":"the fake answers %s"}}`, code, code)}
}

func labelsJSON(loop string) string {
	if loop == "" {
		return `{}`
	}
	return fmt.Sprintf(`{%q:%q}`, loopLabel, loop)
}

func serverJSON(id int, name, loop string) string {
	return fmt.Sprintf(`{"id":%d,"name":%q,"labels":%s,"public_net":{"ipv4":{"ip":"203.0.113.%d"}}}`, id, name, labelsJSON(loop), id)
}

func firewallJSON(id int, name, loop string, appliedTo ...int) string {
	applied := make([]string, len(appliedTo))
	for i, server := range appliedTo {
		applied[i] = fmt.Sprintf(`{"type":"server","server":{"id":%d}}`, server)
	}
	return fmt.Sprintf(`{"id":%d,"name":%q,"labels":%s,"rules":[],"applied_to":[%s]}`, id, name, labelsJSON(loop), strings.Join(applied, ","))
}

func sshKeyJSON(name, loop string) string {
	return fmt.Sprintf(`{"id":3,"name":%q,"labels":%s,"public_key":"ssh-ed25519 AAAA"}`, name, labelsJSON(loop))
}

func loadBalancerJSON(id int, location string, public bool, address string) string {
	return fmt.Sprintf(`{"id":%d,"name":"lb-%d","labels":{},"location":{"name":%q},"public_net":{"enabled":%t,"ipv4":{"ip":%q}}}`,
		id, id, location, public, address)
}

func actionJSON(id int, status string) string {
	return fmt.Sprintf(`{"id":%d,"command":"remove_firewall","status":%q,"progress":0,"started":"2026-12-09T00:00:00Z","resources":[]}`, id, status)
}

func serverTypesJSON(sold map[string]bool) hetznerAnswer {
	var types []string
	for i, name := range []string{"cx23", "cpx22", "cx33"} {
		types = append(types, fmt.Sprintf(`{"id":%d,"name":%q,"cores":2,"memory":4,"disk":40,"locations":[{"id":1,"name":%q,"available":%t}]}`,
			i+1, name, poolLocation, sold[name]))
	}
	return listOf("server_types", types...)
}

func hetznerInputs() inputs {
	in := scratchInputs(false)
	in.egress = netip.MustParseAddr("198.51.100.7")
	return in
}

func teardownFirewall(t *testing.T, fake *fakeHetzner) error {
	t.Helper()
	hc := fake.client(t)
	for _, kind := range hetznerKinds(hc) {
		if kind.name != "firewalls" {
			continue
		}
		found, err := kind.list(context.Background(), loopSelector(hetznerInputs()))
		require.NoError(t, err, "listing the run's firewalls")
		require.Len(t, found, 1, "the run's one firewall")
		return found[0].del(context.Background())
	}
	t.Fatal("teardown lists no firewalls")
	return nil
}

func TestTeardown_DeletesAFirewallInUseOnceHetznersDetachmentFinishes(t *testing.T) {
	for name, removal := range map[string]hetznerAnswer{
		"Hetzner detaches the server it still lists":        listOf("actions", actionJSON(70, "running")),
		"Hetzner no longer finds the server it still lists": hetznerError(http.StatusNotFound, "firewall_resource_not_found"),
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeHetzner()
			fw := firewallJSON(5, "mit7286-access", "mit7286", 9)
			fake.on("GET /firewalls", listOf("firewalls", fw))
			fake.on("GET /firewalls/5", ok(`{"firewall":`+fw+`}`))
			fake.on("DELETE /firewalls/5", hetznerError(http.StatusUnprocessableEntity, "resource_in_use"), hetznerAnswer{http.StatusNoContent, ""})
			fake.on("POST /firewalls/5/actions/remove_from_resources", removal)
			fake.on("GET /firewalls/5/actions", listOf("actions", actionJSON(71, "running")))

			err := teardownFirewall(t, fake)

			require.NoError(t, err, "the firewall is deleted once Hetzner detaches it")
			assert.Equal(t, 2, fake.count("DELETE /firewalls/5"), "one delete Hetzner refuses as in use, one after the detachment")
			assert.Contains(t, fake.calls, "GET /actions", "the run waits on Hetzner's actions")
			assert.Less(t, slices.Index(fake.calls, "GET /actions"), len(fake.calls)-1, "the wait comes before the last call: %v", fake.calls)
			assert.Equal(t, "DELETE /firewalls/5", fake.calls[len(fake.calls)-1], "the second delete comes after the wait: %v", fake.calls)
		})
	}
}

func TestTeardown_NamesAFirewallStillInUseWhenHetznerRunsNothingToWaitOn(t *testing.T) {
	fake := newFakeHetzner()
	fw := firewallJSON(5, "mit7286-access", "mit7286")
	fake.on("GET /firewalls", listOf("firewalls", fw))
	fake.on("GET /firewalls/5", ok(`{"firewall":`+fw+`}`))
	fake.on("DELETE /firewalls/5", hetznerError(http.StatusUnprocessableEntity, "resource_in_use"))
	fake.on("GET /firewalls/5/actions", listOf("actions"))

	err := teardownFirewall(t, fake)

	require.Error(t, err, "a firewall Hetzner keeps in use with no action running")
	assert.True(t, hcloud.IsError(err, hcloud.ErrorCodeResourceInUse), "the error is Hetzner's own: %v", err)
	assert.Equal(t, 1, fake.count("DELETE /firewalls/5"), "no blind second delete with nothing to wait on")
}

func TestTeardown_StopsAskingForAFirewallThatStaysInUseAfterEachDetachment(t *testing.T) {
	fake := newFakeHetzner()
	fw := firewallJSON(5, "mit7286-access", "mit7286", 9)
	fake.on("GET /firewalls", listOf("firewalls", fw))
	fake.on("GET /firewalls/5", ok(`{"firewall":`+fw+`}`))
	fake.on("DELETE /firewalls/5", hetznerError(http.StatusUnprocessableEntity, "resource_in_use"))
	fake.on("POST /firewalls/5/actions/remove_from_resources", listOf("actions", actionJSON(70, "running")))
	fake.on("GET /firewalls/5/actions", listOf("actions"))

	err := teardownFirewall(t, fake)

	require.Error(t, err, "a firewall that never frees")
	assert.Contains(t, err.Error(), "mit7286-access", "the error names the firewall")
	assert.Greater(t, fake.count("DELETE /firewalls/5"), 1, "the run asks again after each detachment")
}

func TestEnsure_RefusesAFoundResourceThatDoesNotCarryTheRunsLabel(t *testing.T) {
	in := hetznerInputs()
	jumpHost := func(hc *hcloud.Client) error {
		_, err := ensureJumpHost(context.Background(), hc, in, &hcloud.Network{ID: 4}, []byte("ssh-ed25519 AAAA"))
		return err
	}
	standIn := func(hc *hcloud.Client) error {
		_, err := ensureStandInServer(context.Background(), hc, in, []byte("ssh-ed25519 AAAA"))
		return err
	}
	accessKey := func(hc *hcloud.Client) error {
		_, err := ensureAccessKey(context.Background(), hc, in, []byte("ssh-ed25519 AAAA"))
		return err
	}
	for name, c := range map[string]struct {
		ensure func(*hcloud.Client) error
		found  map[string]hetznerAnswer
	}{
		"the jump host of another run": {jumpHost, map[string]hetznerAnswer{
			"GET /servers": listOf("servers", serverJSON(11, "mit7286-access", "someone-else"))}},
		"an unlabelled jump host": {jumpHost, map[string]hetznerAnswer{
			"GET /servers": listOf("servers", serverJSON(11, "mit7286-access", ""))}},
		"the jump host's firewall of another run": {jumpHost, map[string]hetznerAnswer{
			"GET /servers": listOf("servers"), "GET /ssh_keys": listOf("ssh_keys", sshKeyJSON("mit7286-access", "mit7286")),
			"GET /firewalls": listOf("firewalls", firewallJSON(5, "mit7286-access", "someone-else"))}},
		"the stand-in's server of another run": {standIn, map[string]hetznerAnswer{
			"GET /servers": listOf("servers", serverJSON(12, "mit7286-platform", "someone-else"))}},
		"the stand-in's unlabelled firewall": {standIn, map[string]hetznerAnswer{
			"GET /servers": listOf("servers"), "GET /ssh_keys": listOf("ssh_keys", sshKeyJSON("mit7286-access", "mit7286")),
			"GET /firewalls": listOf("firewalls", firewallJSON(6, "mit7286-platform", ""))}},
		"the SSH key of another run": {accessKey, map[string]hetznerAnswer{
			"GET /ssh_keys": listOf("ssh_keys", sshKeyJSON("mit7286-access", "someone-else"))}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeHetzner()
			for route, answer := range c.found {
				fake.on(route, answer)
			}
			fake.on("GET /server_types", serverTypesJSON(map[string]bool{"cx23": true, "cpx22": true}))
			fake.on("POST /servers", ok(`{"server":`+serverJSON(13, "made", "mit7286")+`,"action":`+actionJSON(80, "success")+`,"next_actions":[]}`))

			err := c.ensure(fake.client(t))

			require.Error(t, err, "the run refuses a resource of its name it did not label")
			assert.Contains(t, err.Error(), "mit7286", "the refusal names the run's label")
			assert.Zero(t, fake.count("POST /servers"), "no server is made beside the foreign resource")
			assert.Zero(t, fake.count("POST /ssh_keys"), "no SSH key is made beside the foreign resource")
		})
	}
}

func TestEnsure_ReusesTheRunsOwnLabelledServer(t *testing.T) {
	fake := newFakeHetzner()
	fake.on("GET /servers", listOf("servers", serverJSON(11, "mit7286-access", "mit7286")))

	host, err := ensureJumpHost(context.Background(), fake.client(t), hetznerInputs(), &hcloud.Network{ID: 4}, []byte("ssh-ed25519 AAAA"))

	require.NoError(t, err, "the run's own jump host")
	assert.Equal(t, "203.0.113.11", host, "the jump host's address")
	assert.Zero(t, fake.count("POST /servers"), "no second jump host")
}

func freshHetzner(sold map[string]bool) *fakeHetzner {
	fake := newFakeHetzner()
	fake.on("GET /servers", listOf("servers"))
	fake.on("GET /ssh_keys", listOf("ssh_keys"))
	fake.on("POST /ssh_keys", ok(`{"ssh_key":`+sshKeyJSON("mit7286-access", "mit7286")+`}`))
	fake.on("GET /firewalls", listOf("firewalls"))
	fake.on("POST /firewalls", ok(`{"firewall":`+firewallJSON(5, "made", "mit7286")+`,"actions":[]}`))
	fake.on("GET /server_types", serverTypesJSON(sold))
	fake.on("POST /servers", ok(`{"server":`+serverJSON(13, "made", "mit7286")+`,"action":`+actionJSON(80, "success")+`,"next_actions":[]}`))
	return fake
}

func TestEnsure_OrdersTheFirstSmallServerTypeHetznerSellsInThePoolsLocation(t *testing.T) {
	for name, ensure := range map[string]func(context.Context, *hcloud.Client, inputs) error{
		"the jump host": func(ctx context.Context, hc *hcloud.Client, in inputs) error {
			_, err := ensureJumpHost(ctx, hc, in, &hcloud.Network{ID: 4}, []byte("ssh-ed25519 AAAA"))
			return err
		},
		"the stand-in's server": func(ctx context.Context, hc *hcloud.Client, in inputs) error {
			_, err := ensureStandInServer(ctx, hc, in, []byte("ssh-ed25519 AAAA"))
			return err
		},
	} {
		t.Run(name+" takes cpx22 while Hetzner sells no cx23", func(t *testing.T) {
			fake := freshHetzner(map[string]bool{"cx23": false, "cpx22": true})

			err := ensure(context.Background(), fake.client(t), hetznerInputs())

			require.NoError(t, err, "a type of the same size is on sale")
			var order struct {
				ServerType string `json:"server_type"`
			}
			require.NoError(t, json.Unmarshal(fake.sent("POST /servers"), &order), "the server order")
			assert.Equal(t, "cpx22", order.ServerType, "the type Hetzner sells")
		})
		t.Run(name+" is refused while Hetzner sells neither small type", func(t *testing.T) {
			fake := freshHetzner(map[string]bool{"cx33": true})

			err := ensure(context.Background(), fake.client(t), hetznerInputs())

			require.Error(t, err, "no small type on sale")
			assert.Contains(t, err.Error(), "cpx22", "the refusal names the types it tried")
			assert.Zero(t, fake.count("POST /servers"), "no order Hetzner would refuse")
		})
	}
}

func TestReadIngress_IsTheIngressLoadBalancerTheKitMadeInTheGatewaysLocation(t *testing.T) {
	for name, c := range map[string]struct {
		found hetznerAnswer
		want  ingressBalancer
	}{
		"the kit made it":                  {found: listOf("load_balancers", loadBalancerJSON(4711, "fsn1", true, "203.0.113.10")), want: testIngress},
		"the kit has not made it yet":      {found: listOf("load_balancers")},
		"its public interface is disabled": {found: listOf("load_balancers", loadBalancerJSON(7, "fsn1", false, ""))},
		"only one in another location":     {found: listOf("load_balancers", loadBalancerJSON(8, "nbg1", true, "203.0.113.11"))},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeHetzner()
			fake.on("GET /load_balancers", c.found)

			got, err := readIngress(context.Background(), fake.client(t), label)

			require.NoError(t, err, "reading the cluster's ingress load balancer")
			assert.Equal(t, c.want, got, "the ingress load balancer's id and public address")
			assert.Equal(t, "mitstack.dev/block=scratch-cluster,mitstack.dev/subscription=sub_mit7286,mitstack.dev/role=ingress",
				fake.asked("GET /load_balancers").Get("label_selector"), "the run asks for the labels the kit gives the cluster's ingress load balancer")
		})
	}
}

func TestFindAPI_IsTheClustersNetworkAndTheAddressOfItsAPIOnIt(t *testing.T) {
	const network, api = `{"id":3,"name":"net","ip_range":"10.0.0.0/16"}`, `{"id":4,"name":"api","private_net":[{"network":3,"ip":"10.0.0.7"}]}`
	for name, c := range map[string]struct {
		networks, balancers hetznerAnswer
		breaks, refusal     string
	}{
		"both stand":                {networks: listOf("networks", network), balancers: listOf("load_balancers", api)},
		"no network":                {networks: listOf("networks"), refusal: "finding the cluster's one network: 0 found"},
		"no load balancer":          {networks: listOf("networks", network), balancers: listOf("load_balancers"), refusal: "finding the cluster's API load balancer on its network: 0 found"},
		"the first read breaks off": {breaks: "/networks", refusal: "finding the cluster's one network: connection reset by peer"},
		"the second read breaks off": {networks: listOf("networks", network), breaks: "/load_balancers",
			refusal: "finding the cluster's API load balancer on its network: connection reset by peer"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeHetzner()
			fake.on("GET /networks", c.networks)
			fake.on("GET /load_balancers", c.balancers)
			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)
			hc := hcloud.NewClient(hcloud.WithEndpoint(srv.URL+"/v1"), hcloud.WithHTTPClient(&http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
				if c.breaks != "" && strings.HasSuffix(req.URL.Path, c.breaks) {
					return nil, broken
				}
				return http.DefaultTransport.RoundTrip(req)
			})}))

			found, address, err := findAPI(context.Background(), hc, inputs{label: label})

			if c.refusal != "" {
				require.Error(t, err)
				assert.Equal(t, c.refusal, withoutAddresses(err), "the readout's line, which names no address")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, int64(3), found.ID, "the cluster's network")
			assert.Equal(t, "10.0.0.7", address, "the API's address on that network")
		})
	}
}

func TestReadIngress_FailsWithHetznersRefusal(t *testing.T) {
	fake := newFakeHetzner()
	fake.on("GET /load_balancers", hetznerError(http.StatusUnauthorized, "unauthorized"))

	_, err := readIngress(context.Background(), fake.client(t), label)

	require.Error(t, err, "a refused read is no load balancer still to come")
	assert.True(t, hcloud.IsError(err, hcloud.ErrorCodeUnauthorized), "the error is Hetzner's own: %v", err)
}
