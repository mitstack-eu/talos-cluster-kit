package report_test

// The policy writer acts in the cluster through kubectl and talosctl, under the names the guard's Role grants it.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

type ranCommand struct {
	line  string
	stdin string
}

// runner answers each command line from answers, recording each it ran, and fails one it holds no answer for.
func runner(answers map[string]string) (report.Runner, *[]ranCommand) {
	var ran []ranCommand
	return func(_ context.Context, stdin []byte, name string, args ...string) ([]byte, error) {
		line := strings.Join(append([]string{name}, args...), " ")
		ran = append(ran, ranCommand{line, string(stdin)})
		for prefix, answer := range answers {
			if strings.HasPrefix(line, prefix) {
				return []byte(answer), nil
			}
		}
		return nil, errors.New("no answer for " + line)
	}, &ran
}

const twoNodes = `{"items":[
  {"status":{"addresses":[{"type":"InternalIP","address":"10.0.1.1"},{"type":"Hostname","address":"cp-1"}]}},
  {"status":{"addresses":[{"type":"InternalIP","address":"10.0.1.2"},{"type":"ExternalIP","address":"198.51.100.9"}]}}
]}`

func TestKubectlCluster_GivesTheDenyListEachNodesInternalAndPublicAddressAndTheControlPlaneEndpoint(t *testing.T) {
	run, ran := runner(map[string]string{"kubectl get nodes": twoNodes, "talosctl ": talosAddresses})

	nodes, err := report.KubectlCluster{Run: run}.NodeAddresses(context.Background())
	require.NoError(t, err)
	deny := report.GuardDenyList(fixedDeny, nodes)

	assert.Equal(t, []string{"kubectl get nodes --output json", "talosctl --nodes 10.0.1.1,10.0.1.2,198.51.100.9 get nodeaddresses current --output json"},
		[]string{(*ran)[0].line, (*ran)[1].line})
	for _, want := range []string{"10.0.1.1/32", "203.0.113.7/32", "2001:db8::7/128", "10.0.1.2/32", "198.51.100.9/32", "10.0.0.3/32",
		"10.244.0.0/16", "10.96.0.0/12"} {
		assert.Contains(t, deny, want)
	}
}

func TestKubectlCluster_RefusesTheNodeAddressesWhenTalosCannotBeReadSoTheLastDenyListStays(t *testing.T) {
	run, _ := runner(map[string]string{"kubectl get nodes": twoNodes})

	_, err := report.KubectlCluster{Run: run}.NodeAddresses(context.Background())

	assert.Error(t, err)
}

func TestKubectlCluster_AppliesServerSideAsThePolicyWriterAndMintsATokenForEachAudience(t *testing.T) {
	run, ran := runner(map[string]string{"kubectl apply": "", "kubectl create token": "a-token\n"})
	cluster := report.KubectlCluster{Run: run}

	require.NoError(t, cluster.Apply(context.Background(), []byte(`{"kind":"ConfigMap"}`)))
	token, err := cluster.Token(context.Background(), "mitstack-egress", "mitstack-egress-guard", []string{"https://example.com", "reach"}, 10*time.Minute)
	require.NoError(t, err)

	assert.Equal(t, "a-token", token)
	assert.Equal(t, []ranCommand{
		{"kubectl apply --server-side --force-conflicts --field-manager mitstack-egress-policy --output name --filename -", `{"kind":"ConfigMap"}`},
		{"kubectl create token mitstack-egress-guard --namespace mitstack-egress --duration 10m0s --audience https://example.com --audience reach", ""},
	}, *ran)
}

// A server-side apply of the annotation alone owns that one field and leaves every other field to Argo CD.
func TestRunCommand_NamesTheTimeLimitThatEndedACommand(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	_, err := report.RunCommand(ctx, nil, "sleep", "60")

	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestKubectlCluster_RestartsTheGuardByApplyingItsPodTemplatesDenyDigestAloneAsThePolicyWriter(t *testing.T) {
	run, ran := runner(map[string]string{"kubectl apply": ""})

	require.NoError(t, report.KubectlCluster{Run: run}.RestartGuard(context.Background(), "abc"))

	require.Len(t, *ran, 1)
	assert.Equal(t, "kubectl apply --server-side --force-conflicts --field-manager mitstack-egress-policy --output name --filename -", (*ran)[0].line)
	assert.JSONEq(t, `{"apiVersion":"apps/v1","kind":"Deployment",
		"metadata":{"name":"mitstack-egress-guard","namespace":"mitstack-egress"},
		"spec":{"template":{"metadata":{"annotations":{"mitstack.dev/egress-deny-digest":"abc"}}}}}`, (*ran)[0].stdin)
}

// apiAsk is one request a kubectl command makes of the API server about one named object.
type apiAsk struct{ group, resource, name, verb string }

var resourceOfKind = map[string]apiAsk{
	"ConfigMap":           {resource: "configmaps"},
	"Secret":              {resource: "secrets"},
	"Deployment":          {group: "apps", resource: "deployments"},
	"CiliumNetworkPolicy": {group: "cilium.io", resource: "ciliumnetworkpolicies"},
}

// guardNamespaceAsks is what c asks of the API server in the guard's namespace: a server-side apply patches its object,
// kubectl patch reads its object before it patches it, and a token request creates the account's token.
func guardNamespaceAsks(t *testing.T, c ranCommand) []apiAsk {
	t.Helper()
	fields := strings.Fields(c.line)
	if fields[0] != "kubectl" {
		return nil
	}
	switch fields[1] {
	case "get":
		if flagValue(fields, "--namespace") != components.EgressGuardNamespace {
			return nil
		}
		return []apiAsk{{resource: fields[2], verb: "get"}}
	case "create":
		require.Equal(t, "token", fields[2], c.line)
		if flagValue(fields, "--namespace") != components.EgressGuardNamespace {
			return nil
		}
		return []apiAsk{{resource: "serviceaccounts/token", name: fields[3], verb: "create"}}
	case "patch":
		require.Equal(t, "deployment", fields[2], c.line)
		if flagValue(fields, "--namespace") != components.EgressGuardNamespace {
			return nil
		}
		deployment := resourceOfKind["Deployment"]
		return []apiAsk{{deployment.group, deployment.resource, fields[3], "get"}, {deployment.group, deployment.resource, fields[3], "patch"}}
	case "apply":
		require.Contains(t, fields, "--server-side", c.line)
		var object struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
		}
		require.NoError(t, json.Unmarshal([]byte(c.stdin), &object))
		if object.Metadata.Namespace != components.EgressGuardNamespace {
			return nil
		}
		kind, known := resourceOfKind[object.Kind]
		require.True(t, known, "an apply of a %s", object.Kind)
		return []apiAsk{{kind.group, kind.resource, object.Metadata.Name, "patch"}}
	}
	t.Fatalf("no API requests known for %q", c.line)
	return nil
}

func roleGrants(t *testing.T, role map[string]any, ask apiAsk) bool {
	t.Helper()
	for _, raw := range testutil.Field(t, role, "rules").([]any) {
		rule := raw.(map[string]any)
		names, _ := rule["resourceNames"].([]any)
		if slices.Contains(rule["apiGroups"].([]any), any(ask.group)) && slices.Contains(rule["resources"].([]any), any(ask.resource)) &&
			(len(names) == 0 || slices.Contains(names, any(ask.name))) && slices.Contains(rule["verbs"].([]any), any(ask.verb)) {
			return true
		}
	}
	return false
}

// A request the Role refuses fails the step, so the guard would not get its new token, deny list or policy.
func TestKubectlCluster_AsksOfTheGuardsNamespaceOnlyWhatTheServedRoleGrantsThePolicyWriterThroughAWholeStep(t *testing.T) {
	run, ran := runner(map[string]string{"kubectl create token": "a-token\n", "kubectl apply": "", "kubectl patch": "",
		"kubectl get nodes": twoNodes, "talosctl ": talosAddresses})
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	route := &reachRoute{answers: []func(http.ResponseWriter){answering(t, report.ReachJob{Version: versionA,
		Blocks: []report.ReachBlock{{Block: "example-block", Hosts: []report.ReachHost{{Host: "api.example.com", Port: 443}}}}})}}
	role := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, components.EgressGuardName, components.HostingServed().Served).Bytes),
		"Role", components.EgressPolicyWriter)

	require.NoError(t, follower(t, report.KubectlCluster{Run: run}, route, &now).Step(context.Background()))

	var resources []string
	for _, c := range *ran {
		for _, ask := range guardNamespaceAsks(t, c) {
			resources = append(resources, ask.resource)
			assert.True(t, roleGrants(t, role, ask), "%q asks %s of %s %s, which the Role %s does not grant", c.line, ask.verb,
				ask.resource, ask.name, components.EgressPolicyWriter)
		}
	}
	assert.Subset(t, resources, []string{"serviceaccounts/token", "secrets", "configmaps", "deployments", "ciliumnetworkpolicies"},
		"every object the step changes in the guard's namespace")
}

func TestReadCopySubjects_ListsTheNamespacesAndOnlyTheAccountsCarryingTheCopyLabel(t *testing.T) {
	run, ran := runner(map[string]string{
		"kubectl get namespaces":      `{"items":[{"metadata":{"name":"copies","labels":{"` + rules.GuardOnlyLabel + `":"` + rules.GuardOnlyValue + `"}}}]}`,
		"kubectl get serviceaccounts": `{"items":[{"metadata":{"name":"copy","namespace":"copies","labels":{"` + rules.CopyLabel + `":"example-block"}}}]}`,
	})

	subjects, err := report.ReadCopySubjects(context.Background(), run, rules, &bytes.Buffer{})

	require.NoError(t, err)
	assert.Equal(t, map[string]string{"example-block": "system:serviceaccount:copies:copy"}, subjects)
	assert.Equal(t, "kubectl get serviceaccounts --all-namespaces --selector "+rules.CopyLabel+" --output json", (*ran)[1].line)
}

func TestReadCopySubjects_RunsNothingWithRulesMissingAnyNameOrRule(t *testing.T) {
	for name, take := range rulesWithout {
		t.Run(name, func(t *testing.T) {
			run, ran := runner(nil)

			subjects, err := report.ReadCopySubjects(context.Background(), run, take(rules), &bytes.Buffer{})

			assert.ErrorContains(t, err, "the egress rules name no")
			assert.Nil(t, subjects)
			assert.Empty(t, *ran)
		})
	}
}
