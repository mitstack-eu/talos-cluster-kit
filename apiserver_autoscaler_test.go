//go:build apiserver

// The autoscaler's retirer, run from the tools image as its Deployment runs it, reads a node list longer than a pipe holds.
package talosclusterkit

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// hetznerStandIn stands in for curl, answering the retirer's list of the cluster's Cloud workers with none.
const hetznerStandIn = `#!/bin/bash
printf '%s' '{"servers":[],"meta":{"pagination":{"next_page":null}}}'`

func TestAPIServer_TheRetirerReadsANodeListLongerThanAPipeHoldsAndDeletesTheNodeObjectOfAWorkerWhoseServerIsGone(t *testing.T) {
	server := startAPIServer(t)
	in := components.AutoscalerInputs{
		Pool:       components.AutoscalerPool{Min: 1, Max: 3, ServerTypes: []string{"cpx32"}, Locations: []string{"fsn1"}, IdleMinutes: 15},
		NamePrefix: "shop-sub-0123", SnapshotLabels: "mitstack.dev/role=worker-image", Network: "4711", Firewall: "4712",
		ServerLabels: map[string]string{"mitstack.dev/role": "cloud-worker"}, Region: "eu-central",
	}
	_, manifests, err := components.Default().Autoscaler(&in, testutil.ToolsImage)
	require.NoError(t, err)
	rendered := testutil.Manifest(t, components.AutoscalerName, manifests).Bytes
	server.admin(t, builtInObjects(t, rendered), "apply", "-f", "-")
	gone := "shop-sub-0123-steady-cpx32-fsn1-0dead"
	server.admin(t, workerNodes(gone), "create", "-f", "-")
	require.Greater(t, len(server.admin(t, nil, "get", "nodes", "--output", "json")), 64<<10, "the node list outgrows the 64 KiB a pipe holds")
	deployment := testutil.Named(t, testutil.Documents(t, rendered), "Deployment", components.AutoscalerName)
	pod := testutil.Field(t, deployment, "spec", "template", "spec")
	containers := testutil.Field(t, pod, "containers").([]any)
	retirer := containers[slices.IndexFunc(containers, func(c any) bool { return testutil.Field(t, c, "name") == "retirer" })]
	standIn := sharedDir(t)
	require.NoError(t, os.Mkdir(filepath.Join(standIn, "bin"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(standIn, "bin", "curl"), []byte(hetznerStandIn), 0o755))
	name := server.etcd + "-retirer"
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })

	run := followOutput(t, server.asInCommand(t, components.AutoscalerNamespace, testutil.Field(t, pod, "serviceAccountName").(string),
		append(containerArgs(t, deployment, pod, retirer, nil), "--name", name, "-v", standIn+":/stand-in:ro",
			"-e", "PATH=/stand-in/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"), command(t, retirer)...))

	run.await(t, 2*time.Minute, "deleted the Node object of "+gone+", whose server is gone")
	assert.NotContains(t, string(server.admin(t, nil, "get", "nodes", "--output", "name")), "node/"+gone+"\n")
}

// workerNodes are gone, which is not Ready, and twelve Ready workers of its group, each listing fifty images as a kubelet
// reports them.
func workerNodes(gone string) []byte {
	nodes := fmt.Sprintf(`{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Node","metadata":{"name":%q},`+
		`"status":{"conditions":[{"type":"Ready","status":"Unknown"}]}}`, gone)
	for n := range 12 {
		images := make([]string, 50)
		for i := range images {
			images[i] = fmt.Sprintf(`{"names":["ghcr.io/example/image-%02d@sha256:%064x"],"sizeBytes":1048576}`, i, n*100+i)
		}
		nodes += fmt.Sprintf(`,{"apiVersion":"v1","kind":"Node","metadata":{"name":"%s-a%03d"},"status":{"conditions":[{"type":"Ready","status":"True"}],"images":[%s]}}`,
			strings.TrimSuffix(gone, "-0dead"), n, strings.Join(images, ","))
	}
	return []byte(nodes + "]}")
}
