// Every cluster's release carries the push listener in each zone of its control plane with what limits it, and Argo CD's own timed read as its backstop.
package talosclusterkit

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const listenerAccount = "mitstack-push-listener"

func TestRelease_CarriesThePushListenerInEachZoneUnderOneLeaseWithItsAccountItsAdmissionPolicyAndItsNetworkPolicyAndArgoCDsTimedReadAsTheBackstop(t *testing.T) {
	release, err := tokenAndLeasePlane(t, time.Now()).Release(controlplane.State{})
	require.NoError(t, err)
	docs := testutil.Documents(t, testutil.Manifest(t, "mitstack-push-listener", release.Components).Bytes)

	listener := testutil.Named(t, docs, "Deployment", listenerAccount)
	pod := testutil.Field(t, listener, "spec", "template", "spec")
	assert.Equal(t, listenerAccount, testutil.Field(t, pod, "serviceAccountName"))
	assert.Equal(t, 3, testutil.Field(t, listener, "spec", "replicas"))
	spread := testutil.Field(t, pod, "topologySpreadConstraints", "0")
	assert.Equal(t, []any{components.ZoneLabel, 1, 3, "DoNotSchedule"}, []any{testutil.Field(t, spread, "topologyKey"), testutil.Field(t, spread, "maxSkew"),
		testutil.Field(t, spread, "minDomains"), testutil.Field(t, spread, "whenUnsatisfiable")}, "the rule that keeps one instance in each zone")
	assert.Equal(t, []any{"/usr/local/bin/run-with-lease", "--lease", "mitstack-node/" + listenerAccount, "--", "push-listener"},
		testutil.Field(t, pod, "containers", "0", "command"), "the program, which one instance at a time runs")
	leaseRole, leaseBinding := testutil.Named(t, docs, "Role", listenerAccount+"-lease"), testutil.Named(t, docs, "RoleBinding", listenerAccount+"-lease")
	assert.Equal(t, []any{listenerAccount}, testutil.Field(t, leaseRole, "rules", "1", "resourceNames"), "the Lease its account may take")
	for _, right := range []map[string]any{leaseRole, leaseBinding} {
		assert.Equal(t, "mitstack-node", testutil.Field(t, right, "metadata", "namespace"), "the namespace of the %v", right["kind"])
	}
	assert.Equal(t, listenerAccount+"-lease", testutil.Field(t, leaseBinding, "roleRef", "name"))
	assert.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": listenerAccount, "namespace": "mitstack-node"}}, leaseBinding["subjects"])
	assert.Equal(t, "mitstack-node", testutil.Field(t, testutil.Named(t, docs, "ServiceAccount", listenerAccount), "metadata", "namespace"))
	assert.Equal(t, "mitstack-node", testutil.Field(t, testutil.Named(t, docs, "CiliumNetworkPolicy", listenerAccount), "metadata", "namespace"))
	policy := testutil.Named(t, docs, "ValidatingAdmissionPolicy", listenerAccount)
	assert.Equal(t, "Fail", testutil.Field(t, policy, "spec", "failurePolicy"))
	binding := testutil.Named(t, docs, "ValidatingAdmissionPolicyBinding", listenerAccount)
	assert.Equal(t, listenerAccount, testutil.Field(t, binding, "spec", "policyName"))
	assert.Equal(t, []any{"Deny"}, testutil.Field(t, binding, "spec", "validationActions"))
	for _, right := range slices.Concat(testutil.Kind(docs, "Role"), testutil.Kind(docs, "RoleBinding")) {
		for _, limit := range []map[string]any{policy, binding} {
			assert.Less(t, testutil.SyncWave(t, limit), testutil.SyncWave(t, right), "the %v applies before each %v it limits", limit["kind"], right["kind"])
		}
	}

	rendered := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "argocd", release.Components).Bytes), "ConfigMap", "argocd-cm")
	for key, want := range map[string]string{"timeout.reconciliation": "120s", "timeout.reconciliation.jitter": "60s"} {
		assert.Equal(t, want, testutil.Field(t, rendered, "data", key), "the rendered %s", key)
	}
}
