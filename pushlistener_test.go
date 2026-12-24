// Every cluster's seed holds the push listener with what limits it, and Argo CD's own timed read as its backstop.
package talosclusterkit

import (
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const listenerAccount = "mitstack-push-listener"

func TestSeed_HoldsThePushListenerWithItsAccountItsAdmissionPolicyAndItsNetworkPolicyAndArgoCDsTimedReadAsTheBackstop(t *testing.T) {
	release, err := tokenAndLeasePlane(t, time.Now()).Release(controlplane.State{})
	require.NoError(t, err)
	access := testutil.Documents(t, testutil.Manifest(t, "mitstack-push-listener-access", release.Components).Bytes)
	docs := testutil.Documents(t, testutil.Manifest(t, "mitstack-push-listener", release.Components).Bytes)

	pod := testutil.Field(t, testutil.Named(t, docs, "Deployment", listenerAccount), "spec", "template", "spec")
	assert.Equal(t, listenerAccount, testutil.Field(t, pod, "serviceAccountName"))
	assert.Equal(t, []any{"push-listener"}, testutil.Field(t, pod, "containers", "0", "command"))
	assert.Equal(t, "mitstack-node", testutil.Field(t, testutil.Named(t, access, "ServiceAccount", listenerAccount), "metadata", "namespace"))
	assert.Equal(t, "mitstack-node", testutil.Field(t, testutil.Named(t, docs, "CiliumNetworkPolicy", listenerAccount), "metadata", "namespace"))
	policy := testutil.Named(t, access, "ValidatingAdmissionPolicy", listenerAccount)
	assert.Equal(t, "Fail", testutil.Field(t, policy, "spec", "failurePolicy"))
	binding := testutil.Named(t, access, "ValidatingAdmissionPolicyBinding", listenerAccount)
	assert.Equal(t, listenerAccount, testutil.Field(t, binding, "spec", "policyName"))
	assert.Equal(t, []any{"Deny"}, testutil.Field(t, binding, "spec", "validationActions"))
	for _, right := range slices.Concat(testutil.Kind(access, "Role"), testutil.Kind(access, "RoleBinding")) {
		for _, limit := range []map[string]any{policy, binding} {
			assert.Less(t, testutil.SyncWave(t, limit), testutil.SyncWave(t, right), "the %v applies before each %v it limits", limit["kind"], right["kind"])
		}
	}

	values, err := os.ReadFile("components/render/argocd-values.yaml")
	require.NoError(t, err)
	var stated map[string]any
	require.NoError(t, yaml.Unmarshal(values, &stated))
	rendered := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "argocd", release.Components).Bytes), "ConfigMap", "argocd-cm")
	for key, want := range map[string]string{"timeout.reconciliation": "120s", "timeout.reconciliation.jitter": "60s"} {
		assert.Equal(t, want, testutil.Field(t, stated, "configs", "cm", key), "the kit's own Argo CD values state %s", key)
		assert.Equal(t, want, testutil.Field(t, rendered, "data", key), "the rendered %s", key)
	}
}
