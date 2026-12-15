package report_test

// The node report names the account each block's copies run as, and the guard's policy writer turns the platform's
// reach set into a policy of exact names and the nodes into the ranges no tunnel reaches.

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// rules are a test framework's names and rules, which refuse an id or host starting "refused", so a test tells the
// rules it is handed apart from any framework's own.
var rules = report.EgressRules{
	CopyLabel: "example.com/copy-of", GuardOnlyLabel: "example.com/guard-only", GuardOnlyValue: "yes",
	CheckBlockID: func(id string) error {
		if strings.HasPrefix(id, "refused") {
			return errors.New("the test's rules refuse the block id " + id)
		}
		return nil
	},
	IsReachHost: func(host string, _ int) bool { return host != "" && !strings.HasPrefix(host, "refused") },
	ReachHold:   30 * time.Second,
}

// rulesWithout is rules with one name or rule taken out.
var rulesWithout = map[string]func(report.EgressRules) report.EgressRules{
	"the copy label":                 func(r report.EgressRules) report.EgressRules { r.CopyLabel = ""; return r },
	"the guard-only namespace label": func(r report.EgressRules) report.EgressRules { r.GuardOnlyLabel = ""; return r },
	"the guard-only namespace value": func(r report.EgressRules) report.EgressRules { r.GuardOnlyValue = ""; return r },
	"the block-id check":             func(r report.EgressRules) report.EgressRules { r.CheckBlockID = nil; return r },
	"the reach-host rule":            func(r report.EgressRules) report.EgressRules { r.IsReachHost = nil; return r },
	"the reach hold":                 func(r report.EgressRules) report.EgressRules { r.ReachHold = 0; return r },
}

func kubeList(t *testing.T, items ...map[string]any) []byte {
	t.Helper()
	data, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": items})
	require.NoError(t, err)
	return data
}

func namespace(name string, labels map[string]string) map[string]any {
	return map[string]any{"metadata": map[string]any{"name": name, "labels": labels}}
}

func copyAccount(namespace, name, block string) map[string]any {
	return map[string]any{"metadata": map[string]any{"name": name, "namespace": namespace, "labels": map[string]string{rules.CopyLabel: block}}}
}

var guardOnly = map[string]string{rules.GuardOnlyLabel: rules.GuardOnlyValue}

func TestCopySubjects_MapsEachBlockToTheAccountItsCopiesRunAsInAGuardOnlyNamespace(t *testing.T) {
	var log bytes.Buffer
	namespaces := kubeList(t, namespace("copies-example-block", guardOnly), namespace("copies-other-block", guardOnly))
	accounts := kubeList(t, copyAccount("copies-example-block", "copy", "example-block"), copyAccount("copies-other-block", "copy", "other-block"))

	subjects, err := report.CopySubjects(rules, namespaces, accounts, &log)

	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"example-block": "system:serviceaccount:copies-example-block:copy",
		"other-block":   "system:serviceaccount:copies-other-block:copy",
	}, subjects)
	assert.Empty(t, log.String())
}

func TestCopySubjects_LeavesOutAndLogsAnAccountOutsideAGuardOnlyNamespaceAValueThatIsNoBlockIDAndABlockTwoAccountsClaim(t *testing.T) {
	for name, tc := range map[string]struct {
		namespaces []map[string]any
		accounts   []map[string]any
		logged     string
	}{
		"an account in a namespace with no guard-only label": {
			[]map[string]any{namespace("shop", nil)},
			[]map[string]any{copyAccount("shop", "copy", "example-block")},
			`copy subjects: left out "system:serviceaccount:shop:copy": its namespace "shop" is not guard-only`,
		},
		"an account in a namespace whose guard-only label holds another value": {
			[]map[string]any{namespace("shop", map[string]string{rules.GuardOnlyLabel: "no"})},
			[]map[string]any{copyAccount("shop", "copy", "example-block")},
			`copy subjects: left out "system:serviceaccount:shop:copy": its namespace "shop" is not guard-only`,
		},
		"a label value the block-id check refuses": {
			[]map[string]any{namespace("copies", guardOnly)},
			[]map[string]any{copyAccount("copies", "copy", "refused-block")},
			`copy subjects: left out "system:serviceaccount:copies:copy": ` + rules.CheckBlockID("refused-block").Error(),
		},
		"a block id two accounts claim": {
			[]map[string]any{namespace("copies-a", guardOnly), namespace("copies-b", guardOnly)},
			[]map[string]any{copyAccount("copies-b", "copy", "example-block"), copyAccount("copies-a", "copy", "example-block")},
			`copy subjects: left out block "example-block": 2 accounts claim it, "system:serviceaccount:copies-a:copy", "system:serviceaccount:copies-b:copy"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var log bytes.Buffer

			subjects, err := report.CopySubjects(rules, kubeList(t, tc.namespaces...), kubeList(t, tc.accounts...), &log)

			require.NoError(t, err)
			assert.Empty(t, subjects)
			assert.Equal(t, tc.logged+"\n", log.String())
		})
	}
}

func TestCopySubjects_RefusesAListThatIsNoKubectlList(t *testing.T) {
	_, err := report.CopySubjects(rules, []byte("Error from server (Forbidden)"), kubeList(t), &bytes.Buffer{})

	assert.ErrorContains(t, err, "namespace list")
}

// The kit holds no default for a framework's name or rule, so a program that hands in too few is refused whole.
func TestCopySubjectsAndGuardPolicy_RefuseRulesMissingAnyNameOrRule(t *testing.T) {
	namespaces := kubeList(t, namespace("copies", guardOnly))
	accounts := kubeList(t, copyAccount("copies", "copy", "example-block"))
	for name, take := range rulesWithout {
		t.Run(name, func(t *testing.T) {
			var log bytes.Buffer

			subjects, subjectsErr := report.CopySubjects(take(rules), namespaces, accounts, &log)
			policy, policyErr := report.GuardPolicy(take(rules), reachJob(report.ReachHost{Host: "api.example.com", Port: 443}), platformOrigin)

			assert.ErrorContains(t, subjectsErr, "the egress rules name no")
			assert.Nil(t, subjects)
			assert.Empty(t, log.String())
			assert.ErrorContains(t, policyErr, "the egress rules name no")
			assert.Nil(t, policy)
		})
	}
}

var fixedDeny = []netip.Prefix{netip.MustParsePrefix("10.244.0.0/16"), netip.MustParsePrefix("10.96.0.0/12"),
	netip.MustParsePrefix("10.0.0.0/16"), netip.MustParsePrefix("10.0.0.3/32")}

func TestGuardDenyList_HoldsEachFixedRangeAndEachNodeAddressOnceAsARangeOfOne(t *testing.T) {
	nodes := []netip.Addr{netip.MustParseAddr("10.0.1.1"), netip.MustParseAddr("203.0.113.7"), netip.MustParseAddr("2001:db8::7"),
		netip.MustParseAddr("10.0.1.1")}

	assert.Equal(t, []string{"10.0.0.0/16", "10.0.0.3/32", "10.0.1.1/32", "10.244.0.0/16", "10.96.0.0/12", "2001:db8::7/128", "203.0.113.7/32"},
		report.GuardDenyList(fixedDeny, nodes))
}

func TestNodeAddresses_ReadsEachNodesInternalAndExternalAddressAndNoHostname(t *testing.T) {
	nodes := kubeList(t,
		map[string]any{"status": map[string]any{"addresses": []any{
			map[string]any{"type": "InternalIP", "address": "10.0.1.1"},
			map[string]any{"type": "ExternalIP", "address": "203.0.113.7"},
			map[string]any{"type": "Hostname", "address": "node-1"},
		}}},
		map[string]any{"status": map[string]any{"addresses": []any{map[string]any{"type": "InternalIP", "address": "10.0.1.2"}}}},
	)

	addrs, err := report.NodeAddresses(nodes)

	require.NoError(t, err)
	assert.Equal(t, []netip.Addr{netip.MustParseAddr("10.0.1.1"), netip.MustParseAddr("203.0.113.7"), netip.MustParseAddr("10.0.1.2")}, addrs)
}

// talosAddresses is talosctl's JSON stream of two nodes' current addresses, in the shape Talos 1.11 prints it.
const talosAddresses = `{
    "node": "10.0.1.1",
    "metadata": {"namespace": "network", "type": "NodeAddresses.net.talos.dev", "id": "current", "version": 3, "phase": "running"},
    "spec": {"addresses": ["10.0.1.1/32", "203.0.113.7/32", "2001:db8::7/64"]}
}
{
    "node": "10.0.1.2",
    "metadata": {"namespace": "network", "type": "NodeAddresses.net.talos.dev", "id": "current", "version": 2, "phase": "running"},
    "spec": {"addresses": ["10.0.1.2/32", "198.51.100.9/32"]}
}
`

func TestTalosAddresses_ReadsEveryAddressEachNodeHoldsPublicOnesIncluded(t *testing.T) {
	addrs, err := report.TalosAddresses([]byte(talosAddresses))

	require.NoError(t, err)
	assert.Equal(t, []netip.Addr{netip.MustParseAddr("10.0.1.1"), netip.MustParseAddr("203.0.113.7"), netip.MustParseAddr("2001:db8::7"),
		netip.MustParseAddr("10.0.1.2"), netip.MustParseAddr("198.51.100.9")}, addrs)
}

func TestTalosAddresses_RefusesAnAnswerThatIsNoStreamOfResources(t *testing.T) {
	_, err := report.TalosAddresses([]byte("rpc error: code = PermissionDenied"))

	assert.Error(t, err)
}

var platformOrigin = &url.URL{Scheme: "https", Host: "api.mitstack.dev"}

func reachJob(hosts ...report.ReachHost) report.ReachJob {
	return report.ReachJob{Version: "v1", Blocks: []report.ReachBlock{{Block: "example-block", Hosts: hosts}}}
}

func guardGrants(t *testing.T, policy []byte) []string {
	t.Helper()
	var doc map[string]any
	require.NoError(t, json.Unmarshal(policy, &doc))
	pods := map[string]testutil.CiliumEndpoint{
		"cluster DNS": testutil.Endpoint("kube-system", nil, map[string]string{"k8s-app": "kube-dns"}),
		"the guard":   testutil.Endpoint(components.EgressGuardNamespace, nil, map[string]string{"app.kubernetes.io/name": components.EgressGuardName}),
	}
	return testutil.Grants(t, doc, pods, "the guard")
}

func dnsNames(t *testing.T, policy []byte) []any {
	t.Helper()
	var doc map[string]any
	require.NoError(t, json.Unmarshal(policy, &doc))
	return testutil.Field(t, testutil.Field(t, doc, "spec", "egress").([]any)[0], "toPorts").([]any)[0].(map[string]any)["rules"].(map[string]any)["dns"].([]any)
}

func TestGuardPolicy_LetsTheGuardLookUpAndReachEachHostOfTheReachSetAndThePlatformByExactNameAlone(t *testing.T) {
	policy, err := report.GuardPolicy(rules, reachJob(report.ReachHost{Host: "api.example.com", Port: 443},
		report.ReachHost{Host: "objects.example.net", Port: 443}, report.ReachHost{Host: "mail.example.org", Port: 587}), platformOrigin)

	require.NoError(t, err)
	assert.Equal(t, []string{
		"egress to api.example.com on 443/TCP",
		"egress to api.mitstack.dev on 443/TCP",
		"egress to mail.example.org on 587/TCP",
		"egress to objects.example.net on 443/TCP",
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
	}, guardGrants(t, policy))
	assert.Equal(t, []any{map[string]any{"matchName": "api.example.com"}, map[string]any{"matchName": "api.mitstack.dev"},
		map[string]any{"matchName": "mail.example.org"}, map[string]any{"matchName": "objects.example.net"}}, dnsNames(t, policy))
	assert.NotContains(t, string(policy), "matchPattern")
	assert.NotContains(t, string(policy), "*")
}

func TestGuardPolicy_DropsAHostThatLeftTheReachSet(t *testing.T) {
	policy, err := report.GuardPolicy(rules, reachJob(report.ReachHost{Host: "api.example.com", Port: 443}), platformOrigin)

	require.NoError(t, err)
	assert.Equal(t, []string{
		"egress to api.example.com on 443/TCP",
		"egress to api.mitstack.dev on 443/TCP",
		"egress with cluster DNS on 53/UDP 53/TCP through the DNS proxy",
	}, guardGrants(t, policy))
}

func TestGuardPolicy_RefusesAReachSetHoldingAHostTheReachHostRuleRefuses(t *testing.T) {
	policy, err := report.GuardPolicy(rules, reachJob(report.ReachHost{Host: "api.example.com", Port: 443},
		report.ReachHost{Host: "refused.example.com", Port: 443}), platformOrigin)

	assert.ErrorContains(t, err, `"refused.example.com" on port 443`)
	assert.Nil(t, policy)
}

func TestGuardPolicy_RefusesAPlatformOriginThatIsNoHTTPSNameOrThatTheReachHostRuleRefuses(t *testing.T) {
	for _, origin := range []string{"http://api.mitstack.dev", "https://refused.example.com"} {
		parsed, err := url.Parse(origin)
		require.NoError(t, err)

		_, err = report.GuardPolicy(rules, reachJob(), parsed)

		assert.Error(t, err, origin)
	}
}
