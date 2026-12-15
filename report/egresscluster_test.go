package report_test

// The policy writer acts in the cluster through kubectl and talosctl, under the names the guard's Role grants it.

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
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
	run, ran := runner(map[string]string{"kubectl apply": "", "kubectl create token": "a-token\n", "kubectl patch": ""})
	cluster := report.KubectlCluster{Run: run}

	require.NoError(t, cluster.Apply(context.Background(), []byte(`{"kind":"ConfigMap"}`)))
	token, err := cluster.Token(context.Background(), "mitstack-egress", "mitstack-egress-guard", []string{"https://example.com", "reach"}, 10*time.Minute)
	require.NoError(t, err)
	require.NoError(t, cluster.RestartGuard(context.Background(), "abc"))

	assert.Equal(t, "a-token", token)
	assert.Equal(t, []ranCommand{
		{"kubectl apply --server-side --force-conflicts --field-manager mitstack-egress-policy --output name --filename -", `{"kind":"ConfigMap"}`},
		{"kubectl create token mitstack-egress-guard --namespace mitstack-egress --duration 10m0s --audience https://example.com --audience reach", ""},
		{`kubectl patch deployment mitstack-egress-guard --namespace mitstack-egress --field-manager mitstack-egress-policy --type merge --patch {"spec":{"template":{"metadata":{"annotations":{"mitstack.dev/egress-deny-digest":"abc"}}}}}`, ""},
	}, *ran)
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
