//go:build apiserver

// A Cloud worker's removal Job deletes the Node object it judged alone, under its rendered rights.
package talosclusterkit

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/pools"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	removedWorker = "shop-cloud-worker-fsn1-1"
	removalJob    = "mitstack-remove-node-fsn1-1"
)

// anotherUID is a kubectl that reads the Node object under the uid of another one of its name.
const anotherUID = `#!/bin/bash
if [ "$1 $2" = "get node" ]; then
  uid=$(/usr/local/bin/kubectl get node "$3" -o jsonpath='{.metadata.uid}')
  /usr/local/bin/kubectl "$@" | sed "s/$uid/00000000-0000-0000-0000-000000000000/"
  exit
fi
exec /usr/local/bin/kubectl "$@"
`

// localClaim is a claim of the workload db on a local volume of the worker, bound as its uid says.
func localClaim(t *testing.T, server *apiServer) {
	t.Helper()
	server.admin(t, nil, "create", "namespace", "shop")
	server.admin(t, []byte(`{"apiVersion":"v1","kind":"PersistentVolumeClaim","metadata":{"name":"data-db-0","namespace":"shop"},
		"spec":{"accessModes":["ReadWriteOnce"],"storageClassName":"local","resources":{"requests":{"storage":"1Gi"}}}}`), "create", "-f", "-")
	uid := server.admin(t, nil, "get", "pvc", "data-db-0", "-n", "shop", "-o", "jsonpath={.metadata.uid}")
	server.admin(t, fmt.Appendf(nil, `{"apiVersion":"v1","kind":"PersistentVolume","metadata":{"name":"data-db-0"},
		"spec":{"accessModes":["ReadWriteOnce"],"storageClassName":"local","capacity":{"storage":"1Gi"},"local":{"path":"/var/data"},
		"claimRef":{"namespace":"shop","name":"data-db-0","uid":%q},
		"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"kubernetes.io/hostname","operator":"In","values":[%q]}]}]}}}}`,
		uid, removedWorker), "create", "-f", "-")
}

func TestAPIServer_ARemovalJobLeavesAWorkerHeardFromSinceAndANodeObjectOfAnotherUIDAloneAndDeletesTheOneItJudgedUnderTheRenderedRBAC(t *testing.T) {
	server := startAPIServer(t)
	rendered, err := pools.RemovalJobs("fsn1-1", removedWorker)
	require.NoError(t, err)
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	localClaim(t, server)
	job := testutil.Named(t, testutil.Documents(t, rendered), "Job", removalJob)
	pod := testutil.Field(t, job, "spec", "template", "spec")
	container := testutil.Item(t, pod, "remove-node", "containers")
	run := func(dockerArgs ...string) (string, error) {
		return server.asIn(t, "mitstack-node", testutil.Field(t, pod, "serviceAccountName").(string),
			append(containerArgs(t, job, pod, container, nil), dockerArgs...), command(t, container)...)
	}
	node := func() string { return string(server.admin(t, nil, "get", "nodes", "--output", "name")) }
	released := func() string {
		return string(server.admin(t, nil, "get", "pvc", "data-db-0", "-n", "shop", "--ignore-not-found", "-o", "jsonpath={.metadata.name}{.metadata.deletionTimestamp}"))
	}
	status := func(heard time.Time) string {
		return fmt.Sprintf(`"status":{"conditions":[{"type":"Ready","status":"Unknown","lastHeartbeatTime":%q}]}`, heard.UTC().Format(time.RFC3339))
	}
	server.admin(t, fmt.Appendf(nil, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q},%s}`, removedWorker, status(time.Now().Add(time.Hour))), "create", "-f", "-")

	out, err := run()
	require.NoError(t, err, out)
	assert.Equal(t, "node/"+removedWorker+"\n", node(), "the node of a worker whose kubelet reported after the Job was rendered: %s", out)
	assert.Equal(t, "data-db-0", released(), "the claim on that worker's volume")

	server.admin(t, nil, "patch", "node", removedWorker, "--subresource=status", "--type=strategic", "-p", "{"+status(time.Now().Add(-time.Hour))+"}")
	standIn := sharedDir(t)
	require.NoError(t, os.WriteFile(filepath.Join(standIn, "kubectl"), []byte(anotherUID), 0o755))
	out, err = run("-v", standIn+":/stand-in:ro", "-e", "PATH=/stand-in:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
	require.Error(t, err, "a removal whose Node object was registered anew once it was read: %s", out)
	assert.Equal(t, "node/"+removedWorker+"\n", node(), "the Node object registered anew: %s", out)

	out, err = run()
	require.NoError(t, err, out)
	assert.Empty(t, node(), "the node of a worker last heard from an hour before: %s", out)
	assert.NotEqual(t, "data-db-0", released(), "the claim on its volume")
}
