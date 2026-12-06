package testutil_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	shopApplication = "apiVersion: argoproj.io/v1alpha1\nkind: Application\nmetadata:\n  name: shop\n  namespace: argocd\n" +
		"spec:\n  source:\n    repoURL: https://github.com/acme/shop-cluster\n    path: components/shop\n"
	// shopObject takes a kind, a name and a wave.
	shopObject = "apiVersion: v1\nkind: %s\nmetadata:\n  name: %s\n  namespace: shop\n  annotations:\n" +
		"    argocd.argoproj.io/sync-wave: %q\n"
	// shopHook takes a name, a phase, a wave and a delete policy.
	shopHook = "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: %s\n  namespace: shop\n  annotations:\n" +
		"    argocd.argoproj.io/hook: %s\n    argocd.argoproj.io/sync-wave: %q\n    argocd.argoproj.io/hook-delete-policy: %s\n"
)

func shopJob(name string) testutil.ObjectRef {
	return testutil.ObjectRef{Group: "batch", Kind: "Job", Namespace: "shop", Name: name}
}

// shopCluster is a cluster whose repository holds the Application shop, applying docs from its own directory.
func shopCluster(t *testing.T, docs ...string) *testutil.Cluster {
	t.Helper()
	c := testutil.BuildCluster(t)
	c.Commit(map[string][]byte{"cluster/shop.yaml": []byte(shopApplication),
		"components/shop/manifest.yaml": []byte(strings.Join(docs, "---\n"))})
	return c
}

// operation is the outcome of Argo CD's last sync of Application app that the cluster's report carries.
func operation(t *testing.T, c *testutil.Cluster, app string) map[string]any {
	t.Helper()
	var body struct {
		ArgoCD struct {
			Applications []struct {
				Name      string
				Operation map[string]any
			}
		}
	}
	require.NoError(t, json.Unmarshal(c.Report(), &body))
	for _, a := range body.ArgoCD.Applications {
		if a.Name == app {
			return a.Operation
		}
	}
	require.Failf(t, "no Application", "the report lists no Application %s", app)
	return nil
}

func TestCluster_SyncRunsPreSyncThenEachWaveOfSyncWithItsObjectsBeforeItsHooksThenPostSync(t *testing.T) {
	c := shopCluster(t,
		fmt.Sprintf(shopObject, "ConfigMap", "late", "1"),
		fmt.Sprintf(shopHook, "post", "PostSync", "-5", "BeforeHookCreation"),
		fmt.Sprintf(shopObject, "Deployment", "app", "0"),
		fmt.Sprintf(shopHook, "key", "Sync", "-1", "BeforeHookCreation"),
		fmt.Sprintf(shopHook, "pre", "PreSync", "5", "BeforeHookCreation"),
		fmt.Sprintf(shopHook, "start", "Sync", "0", "BeforeHookCreation"),
	)

	c.Sync()

	assert.Equal(t, []string{
		"run Job shop/pre", "run Job shop/key", "apply Deployment shop/app", "run Job shop/start", "apply ConfigMap shop/late",
		"run Job shop/post",
	}, c.Steps("shop"), "PreSync whatever its wave, then each wave of Sync, its objects before its hooks, then PostSync")
}

func TestCluster_SyncDeletesAHookByItsDeletePolicyAndRunsAgainOnlyOneBeforeHookCreationDeletesFirst(t *testing.T) {
	c := shopCluster(t,
		fmt.Sprintf(shopHook, "gone", "Sync", "0", "BeforeHookCreation,HookSucceeded"),
		fmt.Sprintf(shopHook, "kept", "Sync", "0", "BeforeHookCreation"),
		fmt.Sprintf(shopHook, "once", "Sync", "0", "HookFailed"),
	)
	c.Sync()
	first := c.Steps("shop")

	c.Sync()

	assert.Equal(t, []string{"run Job shop/gone", "run Job shop/kept", "run Job shop/once"}, first, "the first sync runs every hook")
	assert.Equal(t, []string{"run Job shop/gone", "run Job shop/kept"}, c.Steps("shop"),
		"the second sync runs again each hook whose earlier run BeforeHookCreation deletes, and reads the one it finds")
	assert.Nil(t, c.Object(shopJob("gone")), "a hook that succeeded under HookSucceeded")
	assert.NotNil(t, c.Object(shopJob("kept")), "a hook that succeeded without HookSucceeded")
	assert.NotNil(t, c.Object(shopJob("once")), "a hook that succeeded under HookFailed alone")
}

func TestCluster_AHookThatFailsEndsTheSyncBeforeItsNextWaveAndTheReportReadsTheSyncFailed(t *testing.T) {
	c := shopCluster(t,
		fmt.Sprintf(shopHook, "key", "Sync", "-1", "BeforeHookCreation,HookSucceeded"),
		fmt.Sprintf(shopObject, "Deployment", "app", "0"),
		fmt.Sprintf(shopHook, "post", "PostSync", "0", "BeforeHookCreation,HookSucceeded"),
	)
	c.FailHook(shopJob("key"))

	c.Sync()

	assert.Equal(t, []string{"run Job shop/key"}, c.Steps("shop"), "what the sync did before the hook failed")
	assert.Nil(t, c.Object(testutil.ObjectRef{Kind: "Deployment", Namespace: "shop", Name: "app"}), "the object of the wave after the failed hook")
	assert.NotNil(t, c.Object(shopJob("key")), "a failed hook that HookSucceeded alone does not delete")
	assert.Equal(t, map[string]any{"phase": "Failed", "message": "the hook Job shop/key failed"}, operation(t, c, "shop"),
		"the outcome of the sync the report carries")
}
