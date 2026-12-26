package report_test

// The guard's policy writer follows the platform's reach route, applying each new version's policy and naming it in its
// next fetch, and keeps the guard's deny list and reach token current, leaving the last policy in place on any failure.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
)

type mintedToken struct {
	namespace, account string
	audiences          []string
	lifetime           time.Duration
}

type fakeEgressCluster struct {
	nodes    []netip.Addr
	minted   []mintedToken
	applied  []map[string]any
	restarts []string
	applyErr error
}

func (c *fakeEgressCluster) Token(_ context.Context, namespace, account string, audiences []string, lifetime time.Duration) (string, error) {
	c.minted = append(c.minted, mintedToken{namespace, account, audiences, lifetime})
	return "token-of-" + account, nil
}

func (c *fakeEgressCluster) Apply(_ context.Context, object []byte) error {
	if c.applyErr != nil {
		return c.applyErr
	}
	var doc map[string]any
	if err := json.Unmarshal(object, &doc); err != nil {
		return err
	}
	c.applied = append(c.applied, doc)
	return nil
}

func (c *fakeEgressCluster) RestartGuard(_ context.Context, digest string) error {
	c.restarts = append(c.restarts, digest)
	return nil
}

func (c *fakeEgressCluster) NodeAddresses(context.Context) ([]netip.Addr, error) { return c.nodes, nil }

// guardTokens is each token minted for the guard, oldest first.
func (c *fakeEgressCluster) guardTokens() []mintedToken {
	return slices.DeleteFunc(slices.Clone(c.minted), func(m mintedToken) bool { return m.account != components.EgressGuardName })
}

func (c *fakeEgressCluster) kinds() []string {
	var kinds []string
	for _, doc := range c.applied {
		kinds = append(kinds, doc["kind"].(string))
	}
	return kinds
}

// reachRoute fakes the platform's reach route, answering each fetch with the next of its answers.
type reachRoute struct {
	mu       sync.Mutex
	answers  []func(w http.ResponseWriter)
	requests []*http.Request
}

func (r *reachRoute) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, req)
	answer := r.answers[0]
	if len(r.answers) > 1 {
		r.answers = r.answers[1:]
	}
	answer(w)
}

func answering(t *testing.T, job report.ReachJob) func(w http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(job))
	}
}

func refusing(status int) func(w http.ResponseWriter) {
	return func(w http.ResponseWriter) { w.WriteHeader(status) }
}

// follower is a policy writer whose origin is the exact name the test server's certificate holds, and whose client
// reaches that server under that name.
func follower(t *testing.T, cluster report.EgressCluster, route *reachRoute, now *time.Time) *report.EgressFollow {
	t.Helper()
	server := httptest.NewTLSServer(route)
	t.Cleanup(server.Close)
	transport := server.Client().Transport.(*http.Transport).Clone()
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	return &report.EgressFollow{
		Rules: rules, Origin: &url.URL{Scheme: "https", Host: "example.com"}, Subscription: "sub_0123456789ab", Fixed: fixedDeny,
		Cluster: cluster, Client: &http.Client{Transport: transport}, Log: &bytes.Buffer{}, Now: func() time.Time { return *now },
	}
}

var (
	nodeAddrs = []netip.Addr{netip.MustParseAddr("10.0.1.1"), netip.MustParseAddr("203.0.113.7")}
	versionA  = strings.Repeat("a", 64)
	versionB  = strings.Repeat("b", 64)
)

func TestEgressFollow_AppliesTheReachSetsPolicyAndNamesItsVersionInTheNextFetch(t *testing.T) {
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	cluster := &fakeEgressCluster{nodes: nodeAddrs}
	route := &reachRoute{answers: []func(http.ResponseWriter){
		answering(t, report.ReachJob{Version: versionA, Blocks: []report.ReachBlock{{Block: "example-block", Hosts: []report.ReachHost{{Host: "api.example.com", Port: 443}}}}}),
		answering(t, report.ReachJob{Version: versionB, Blocks: []report.ReachBlock{{Block: "example-block", Hosts: []report.ReachHost{{Host: "objects.example.net", Port: 443}}}}}),
	}}
	f := follower(t, cluster, route, &now)

	require.NoError(t, f.Step(context.Background()))
	require.NoError(t, f.Step(context.Background()))

	require.Len(t, route.requests, 2)
	assert.Equal(t, "/v1/reach/sub_0123456789ab", route.requests[0].URL.Path)
	assert.Equal(t, url.Values{"caller": {report.EgressCaller}}, route.requests[0].URL.Query())
	assert.Equal(t, url.Values{"caller": {report.EgressCaller}, "after": {versionA}}, route.requests[1].URL.Query())
	assert.Equal(t, "Bearer token-of-mitstack-node-report", route.requests[0].Header.Get("Authorization"))
	var policies []string
	for _, doc := range cluster.applied {
		if doc["kind"] == "CiliumNetworkPolicy" {
			policies = append(policies, string(must(json.Marshal(doc["spec"]))))
		}
	}
	require.Len(t, policies, 2)
	assert.Contains(t, policies[0], `"matchName":"api.example.com"`)
	assert.NotContains(t, policies[1], "api.example.com", "the host that left the reach set")
	assert.Contains(t, policies[1], `"matchName":"objects.example.net"`)
}

func must(data []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return data
}

func TestEgressFollow_MintsBothReachTokensForThePlatformsOriginAndReachForTenMinutes(t *testing.T) {
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	cluster := &fakeEgressCluster{nodes: nodeAddrs}
	f := follower(t, cluster, &reachRoute{answers: []func(http.ResponseWriter){answering(t, report.ReachJob{Version: versionA})}}, &now)

	require.NoError(t, f.Step(context.Background()))

	audiences := []string{"https://example.com", "reach"}
	assert.Equal(t, []mintedToken{
		{components.EgressGuardNamespace, components.EgressGuardName, audiences, 10 * time.Minute},
		{components.SnapshotNamespace, "mitstack-node-report", audiences, 10 * time.Minute},
	}, cluster.minted)
	secret := cluster.applied[0]
	assert.Equal(t, "Secret", secret["kind"])
	assert.Equal(t, components.EgressGuardTokenSecret, secret["metadata"].(map[string]any)["name"])
	assert.Equal(t, map[string]any{components.EgressGuardTokenKey: "token-of-" + components.EgressGuardName}, secret["stringData"])
}

func TestEgressFollow_RenewsTheGuardsTokenOnlyOnceHalfItsLifetimeHasPassed(t *testing.T) {
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	cluster := &fakeEgressCluster{nodes: nodeAddrs}
	f := follower(t, cluster, &reachRoute{answers: []func(http.ResponseWriter){answering(t, report.ReachJob{Version: versionA})}}, &now)

	require.NoError(t, f.Step(context.Background()))
	now = now.Add(4*time.Minute + 59*time.Second)
	require.NoError(t, f.Step(context.Background()))
	assert.Len(t, cluster.guardTokens(), 1, "a token minted under five minutes ago")
	now = now.Add(time.Second)
	require.NoError(t, f.Step(context.Background()))
	assert.Len(t, cluster.guardTokens(), 2, "a token minted five minutes ago")
}

// The platform refuses a token from the second it expires, and a guard with no other token refuses every call.
func TestEgressFollow_AnInstanceTakingOverFromALostOneRenewsTheGuardsTokenWithTimeLeftToReachTheGuard(t *testing.T) {
	const (
		// longestHold is what cmd/egress-report's tests hold block-kit's own limit to.
		longestHold = 50 * time.Second
		// takeover is the minute run-with-lease's own tests hold it to.
		takeover = time.Minute
		// delivery is a kubelet's sync period of one minute and its jitter of half of it.
		delivery = 90 * time.Second
	)
	now := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
	cluster := &fakeEgressCluster{nodes: nodeAddrs}
	instance := func() *report.EgressFollow {
		f := follower(t, cluster, &reachRoute{answers: []func(http.ResponseWriter){answering(t, report.ReachJob{Version: versionA})}}, &now)
		f.Client.Timeout = report.NewReachClient(longestHold).Timeout
		return f
	}
	active := instance()
	require.NoError(t, active.Step(context.Background()))
	require.Len(t, cluster.guardTokens(), 1)
	expiry := now.Add(cluster.guardTokens()[0].lifetime)
	for len(cluster.guardTokens()) == 1 && now.Before(expiry) {
		now = now.Add(time.Second)
		require.NoError(t, active.Step(context.Background()))
	}
	require.Len(t, cluster.guardTokens(), 2, "the active instance renews the token within its life")

	// The active instance is lost at the end of the longest fetch, which it began a second before the token was due.
	now = now.Add(active.Client.Timeout - time.Second + takeover)
	require.NoError(t, instance().Step(context.Background()))

	require.Len(t, cluster.guardTokens(), 3, "the instance that takes over mints a token of its own in its first step")
	assert.GreaterOrEqual(t, expiry.Sub(now), delivery+time.Minute, "what is left of the lost instance's token, against its way to the guard and a minute to spare")
}

func TestEgressFollow_WritesTheDenyListOfTheFixedRangesAndEveryNodeAddressAndRestartsTheGuardOnlyWhenItChanges(t *testing.T) {
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	cluster := &fakeEgressCluster{nodes: nodeAddrs}
	f := follower(t, cluster, &reachRoute{answers: []func(http.ResponseWriter){answering(t, report.ReachJob{Version: versionA})}}, &now)

	require.NoError(t, f.Step(context.Background()))
	require.NoError(t, f.Step(context.Background()))
	cluster.nodes = append(cluster.nodes, netip.MustParseAddr("198.51.100.9"))
	require.NoError(t, f.Step(context.Background()))

	var lists []map[string]any
	for _, doc := range cluster.applied {
		if doc["kind"] == "ConfigMap" {
			lists = append(lists, doc["data"].(map[string]any))
		}
	}
	require.Len(t, lists, 2, "one list for the first nodes, none for the same nodes, one once a node joins")
	first := "10.0.0.0/16,10.0.0.3/32,10.0.1.1/32,10.244.0.0/16,10.96.0.0/12,203.0.113.7/32"
	joined := "10.0.0.0/16,10.0.0.3/32,10.0.1.1/32,10.244.0.0/16,10.96.0.0/12,198.51.100.9/32,203.0.113.7/32"
	assert.Equal(t, map[string]any{components.EgressGuardOriginKey: "https://example.com", components.EgressGuardSubscriptionKey: "sub_0123456789ab",
		components.EgressGuardDenyKey: first}, lists[0])
	assert.Equal(t, joined, lists[1][components.EgressGuardDenyKey])
	digest := func(s string) string { d := sha256.Sum256([]byte(s)); return hex.EncodeToString(d[:]) }
	assert.Equal(t, []string{digest(first), digest(joined)}, cluster.restarts)
}

func TestEgressFollow_LeavesTheLastPolicyInPlaceWhenTheRouteRefusesOrNamesAHostNoCopyMayReach(t *testing.T) {
	for name, answer := range map[string]func(*testing.T) func(http.ResponseWriter){
		"a refusal":                 func(*testing.T) func(http.ResponseWriter) { return refusing(http.StatusForbidden) },
		"a server error":            func(*testing.T) func(http.ResponseWriter) { return refusing(http.StatusInternalServerError) },
		"an answer with no version": func(t *testing.T) func(http.ResponseWriter) { return answering(t, report.ReachJob{}) },
		"a host the reach-host rule refuses": func(t *testing.T) func(http.ResponseWriter) {
			return answering(t, report.ReachJob{Version: versionB, Blocks: []report.ReachBlock{{Block: "example-block", Hosts: []report.ReachHost{{Host: "refused.example.com", Port: 443}}}}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
			cluster := &fakeEgressCluster{nodes: nodeAddrs}
			route := &reachRoute{answers: []func(http.ResponseWriter){answering(t, report.ReachJob{Version: versionA}), answer(t)}}
			f := follower(t, cluster, route, &now)
			require.NoError(t, f.Step(context.Background()))
			before := len(cluster.applied)

			err := f.Step(context.Background())

			assert.Error(t, err)
			assert.Len(t, cluster.applied, before, "objects written after the failure: %v", cluster.kinds()[before:])
		})
	}
}

func TestEgressFollow_MintsAndWritesNothingWithRulesMissingAnyNameOrRule(t *testing.T) {
	for name, take := range rulesWithout {
		t.Run(name, func(t *testing.T) {
			now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
			cluster := &fakeEgressCluster{nodes: nodeAddrs}
			route := &reachRoute{answers: []func(http.ResponseWriter){answering(t, report.ReachJob{Version: versionA})}}
			f := follower(t, cluster, route, &now)
			f.Rules = take(rules)

			err := f.Step(context.Background())

			assert.ErrorContains(t, err, "the egress rules name no")
			assert.Empty(t, cluster.minted, "tokens minted")
			assert.Empty(t, cluster.applied, "objects written")
			assert.Empty(t, cluster.restarts, "restarts of the guard")
		})
	}
}

func TestNewReachClient_WaitsTwentySecondsPastTheHoldItIsGiven(t *testing.T) {
	assert.Equal(t, 50*time.Second, report.NewReachClient(30*time.Second).Timeout)
	assert.Equal(t, 70*time.Second, report.NewReachClient(50*time.Second).Timeout)
}
