//go:build apiserver

// The push listener's account asks Argo CD for a normal refresh and changes nothing else in the cluster.
package talosclusterkit

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	listenerPolicy = "ValidatingAdmissionPolicy '" + listenerAccount + "'"
	normalRefresh  = `{"metadata":{"annotations":{"argocd.argoproj.io/refresh":"normal"}}}`
	specChange     = `{"spec":{"source":{"path":"elsewhere"}}}`
)

// argoServer is an API server that holds Argo CD's own resource types, one Application of each name in argocd, and the
// objects of rendered whose types are built into Kubernetes.
func argoServer(t *testing.T, rendered []byte, applications ...string) *apiServer {
	t.Helper()
	server := startAPIServer(t, auditedWatches...)
	server.installArgoCDTypes(t)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	for _, name := range applications {
		server.createApplication(t, map[string]any{"name": name, "namespace": "argocd", "labels": map[string]any{"kept": "yes"}, "annotations": map[string]any{"kept": "yes"},
			"finalizers": []any{"resources-finalizer.argocd.argoproj.io"}})
	}
	return server
}

func (s *apiServer) installArgoCDTypes(t *testing.T) {
	t.Helper()
	for _, doc := range testutil.Documents(t, testutil.Manifest(t, "argocd", jobsRelease(t)).Bytes) {
		if doc["kind"] == "CustomResourceDefinition" {
			s.admin(t, jsonOf(t, doc), "create", "-f", "-")
		}
	}
	s.admin(t, nil, "wait", "--for=condition=Established", "crd/applications.argoproj.io", "--timeout=30s")
}

func (s *apiServer) createApplication(t *testing.T, metadata map[string]any) {
	t.Helper()
	s.admin(t, jsonOf(t, map[string]any{"apiVersion": "argoproj.io/v1alpha1", "kind": "Application", "metadata": metadata,
		"spec": map[string]any{"project": "default", "destination": map[string]any{"name": "in-cluster", "namespace": "argocd"},
			"source": map[string]any{"repoURL": "https://github.com/acme/cluster", "path": "cluster", "targetRevision": "main"}}}), "create", "-f", "-")
}

func (s *apiServer) patchApplication(t *testing.T, name, body string) (string, error) {
	t.Helper()
	return s.asIn(t, "mitstack-node", listenerAccount, nil, "kubectl", "patch", "applications.argoproj.io", name, "-n", "argocd",
		"--field-manager", listenerAccount, "--type", "merge", "-p", body)
}

func TestAPIServer_ThePushListenerAsksForANormalRefreshAloneAndIsRefusedEveryOtherChangeToAnApplication(t *testing.T) {
	server := argoServer(t, renderedOf(t, jobsRelease(t), "mitstack-cluster-tokens", "mitstack-push-listener"), "asked", "refused")

	out, err := server.asIn(t, "mitstack-node", listenerAccount, nil, "kubectl", "annotate", "applications.argoproj.io", "asked",
		"argocd.argoproj.io/refresh=normal", "--namespace", "argocd", "--field-manager", listenerAccount)

	require.NoError(t, err, "a normal refresh printed:\n%s", out)
	asked := string(server.admin(t, nil, "get", "applications.argoproj.io", "asked", "-n", "argocd", "-o", `jsonpath={.metadata.annotations}`))
	assert.JSONEq(t, `{"argocd.argoproj.io/refresh":"normal","kept":"yes"}`, asked)
	server.admin(t, nil, "annotate", "applications.argoproj.io", "asked", "argocd.argoproj.io/refresh-", "-n", "argocd")
	out, err = server.patchApplication(t, "asked", normalRefresh)
	require.NoError(t, err, "a refresh once Argo CD took the last one off printed:\n%s", out)
	listed, err := report.KubectlCluster{Run: func(_ context.Context, _ []byte, name string, args ...string) ([]byte, error) {
		out, err := server.asIn(t, "mitstack-node", listenerAccount, nil, append([]string{name}, args...)...)
		return []byte(out), err
	}}.Applications(t.Context())
	require.NoError(t, err, "the listener's own list of the Applications")
	assert.Equal(t, map[string][]string{"refused": {"https://github.com/acme/cluster"}}, listed, "the one that awaits no refresh yet")

	t.Run("an Application that holds no annotation yet", func(t *testing.T) {
		server.createApplication(t, map[string]any{"name": "fresh", "namespace": "argocd"})

		out, err := server.patchApplication(t, "fresh", specChange)
		require.Error(t, err, "a spec change printed:\n%s", out)
		assert.Contains(t, out, listenerPolicy, "the admission policy's refusal")

		out, err = server.asIn(t, "mitstack-node", listenerAccount, nil, "kubectl", "annotate", "applications.argoproj.io", "fresh",
			"argocd.argoproj.io/refresh=normal", "--namespace", "argocd", "--field-manager", listenerAccount)
		require.NoError(t, err, "a normal refresh printed:\n%s", out)
		asked := string(server.admin(t, nil, "get", "applications.argoproj.io", "fresh", "-n", "argocd", "-o", `jsonpath={.metadata.annotations}`))
		assert.JSONEq(t, `{"argocd.argoproj.io/refresh":"normal"}`, asked)
	})

	refresh := func(rest string) string {
		return `{"metadata":{"annotations":{"argocd.argoproj.io/refresh":"normal"` + rest
	}
	for name, claim := range map[string]struct{ manager, fields string }{
		"the spec in another's name":                     {"another", `{"f:spec":{"f:source":{"f:path":{}}}}`},
		"the spec in its own name":                       {listenerAccount, `{"f:spec":{"f:source":{"f:path":{}}}}`},
		"a label in its own name":                        {listenerAccount, `{"f:metadata":{"f:labels":{"f:kept":{}}}}`},
		"another annotation than the refresh as its own": {listenerAccount, `{"f:metadata":{"f:annotations":{"f:kept":{}}}}`},
	} {
		t.Run("a record that claims "+name, func(t *testing.T) {
			held := strings.TrimSpace(string(server.admin(t, nil, "get", "applications.argoproj.io", "refused", "-n", "argocd", "--show-managed-fields", "-o", `jsonpath={.metadata.managedFields}`)))
			require.True(t, strings.HasSuffix(held, "}]"), "the record of who set each field reads %s", held)

			out, err := server.patchApplication(t, "refused", refresh(fmt.Sprintf(`},"managedFields":%s,{"manager":%q,"operation":"Apply",`+
				`"apiVersion":"argoproj.io/v1alpha1","fieldsType":"FieldsV1","fieldsV1":%s}]}}`, strings.TrimSuffix(held, "]"), claim.manager, claim.fields)))

			require.Error(t, err, "claiming %s printed:\n%s", name, out)
			assert.Contains(t, out, listenerPolicy, "the admission policy's refusal")
		})
	}
	for name, body := range map[string]string{
		"the spec":                              specChange,
		"the spec beside the refresh":           refresh(`}},"spec":{"project":"other"}}`),
		"a hard refresh":                        `{"metadata":{"annotations":{"argocd.argoproj.io/refresh":"hard"}}}`,
		"no annotation at all":                  `{"metadata":{"annotations":null}}`,
		"another annotation beside the refresh": refresh(`,"argocd.argoproj.io/sync-options":"Prune=true"}}}`),
		"another annotation's value":            refresh(`,"kept":"no"}}}`),
		"another annotation taken off":          refresh(`,"kept":null}}}`),
		"a label":                               refresh(`},"labels":{"kept":"no"}}}`),
		"the finalizers":                        refresh(`},"finalizers":null}}`),
		"an owner":                              refresh(`},"ownerReferences":[{"apiVersion":"v1","kind":"ConfigMap","name":"any","uid":"1"}]}}`),
		"the record of who set each field":      refresh(`},"managedFields":[{}]}}`),
		"a sync operation":                      refresh(`}},"operation":{"sync":{"revision":"main"}}}`),
		"the status":                            refresh(`}},"status":{"sync":{"status":"Synced"}}}`),
	} {
		t.Run(name, func(t *testing.T) {
			out, err := server.patchApplication(t, "refused", body)

			require.Error(t, err, "changing %s printed:\n%s", name, out)
			assert.Contains(t, out, listenerPolicy, "the admission policy's refusal")
		})
	}
	for name, request := range map[string][]string{
		"create an Application":                {"auth", "can-i", "create", "applications.argoproj.io", "-n", "argocd"},
		"delete an Application":                {"delete", "applications.argoproj.io", "refused", "-n", "argocd"},
		"read a Secret beside them":            {"get", "secrets", "-n", "argocd"},
		"read a Secret of its own namespace":   {"get", "secrets", "-n", "mitstack-node"},
		"list the Applications elsewhere":      {"get", "applications.argoproj.io", "-n", "mitstack-node"},
		"mint the node report's token":         {"create", "token", reportAccount, "-n", "mitstack-node"},
		"change a project of the Applications": {"annotate", "appprojects.argoproj.io", "default", "kept=no", "-n", "argocd"},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := server.asIn(t, "mitstack-node", listenerAccount, nil, append([]string{"kubectl"}, request...)...)

			require.Error(t, err, "%s printed:\n%s", name, out)
			assert.Regexp(t, `is forbidden|^no\n`, out, "the rendered RBAC's refusal")
		})
	}
	out, err = server.asIn(t, "mitstack-node", listenerAccount, nil, "kubectl", "create", "token", listenerAccount, "-n", "mitstack-node", "--duration", "10m", "--audience", "cluster-signals")
	require.NoError(t, err, "minting its own token printed:\n%s", out)
}

func TestAPIServer_ThePushListenersManifestSyncedWaveByWaveWithItsPolicyEnforcedFirstLetsNoSpecChangeThroughOnceItsRoleLands(t *testing.T) {
	release := jobsRelease(t)
	server := argoServer(t, renderedOf(t, release, "mitstack-cluster-tokens"), "cluster")
	wrong := wrongPatch{account: listenerAccount, namespace: "argocd", object: "applications.argoproj.io/cluster", body: specChange, refusal: listenerPolicy}
	landed := false

	server.syncWaves(t, release, "mitstack-push-listener", wrong, func(doc map[string]any) {
		if landed = landed || doc["kind"] == "Role" && testutil.Field(t, doc, "metadata", "namespace") == "argocd"; !landed {
			return
		}
		out, err := server.patchApplication(t, "cluster", specChange)
		require.Error(t, err, "a spec change once the %v landed printed:\n%s", doc["kind"], out)
	})

	require.True(t, landed, "the listener's right over Applications is a Role in argocd")
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		out, err := server.patchApplication(t, "cluster", normalRefresh)
		assert.NoError(c, err, "a normal refresh once the whole manifest landed printed:\n%s", out)
	}, 30*time.Second, time.Second)
	out, err := server.patchApplication(t, "cluster", specChange)
	require.Error(t, err, "a spec change once the right was granted printed:\n%s", out)
	assert.Contains(t, out, listenerPolicy)
}
