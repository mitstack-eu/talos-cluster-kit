//go:build apiserver

// The autoscaler's retirer and token wait, run from the tools image as their pods run them, read a node list longer than
// a pipe holds and a server list longer than one argument holds, and hold the autoscaler back until its Secret's mark.
package talosclusterkit

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

func TestAPIServer_TheRetirerReadsANodeListLongerThanAPipeHoldsAndAServerListLongerThanOneArgumentHoldsAndDeletesTheNodeObjectOfAWorkerWhoseServerIsGone(t *testing.T) {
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
	retirer := testutil.Item(t, pod, "retirer", "containers")
	standIn := sharedDir(t)
	require.NoError(t, os.Mkdir(filepath.Join(standIn, "bin"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(standIn, "bin", "curl"), []byte("#!/bin/bash\ncat /stand-in/servers.json"), 0o755))
	servers := cloudWorkers(strings.TrimSuffix(gone, "-0dead"))
	require.Greater(t, len(servers), 128<<10, "the server list outgrows the 128 KiB one argument holds")
	require.NoError(t, os.WriteFile(filepath.Join(standIn, "servers.json"), servers, 0o644))
	name := server.etcd + "-retirer"
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })

	run := followOutput(t, server.asInCommand(t, components.AutoscalerNamespace, testutil.Field(t, pod, "serviceAccountName").(string),
		append(containerArgs(t, deployment, pod, retirer, nil), "--name", name, "-v", standIn+":/stand-in:ro",
			"-e", "PATH=/stand-in/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"), command(t, retirer)...))

	run.await(t, 2*time.Minute, "deleted the Node object of "+gone+", whose server is gone")
	assert.NotContains(t, string(server.admin(t, nil, "get", "nodes", "--output", "name")), "node/"+gone+"\n")
}

func TestAPIServer_TheTokenWaitPassesAtOnceOnTheSameKeyWaitsForANewKeysMarkAndFailsNamingTheSecretAndTheMarkWhenItNeverComes(t *testing.T) {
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
	markSecret := func(mark string) func() {
		return func() {
			server.admin(t, nil, "annotate", "--overwrite", "--namespace", components.AutoscalerNamespace,
				"secret/"+components.AutoscalerSecret, components.SealedForAnnotation+"="+mark)
		}
	}

	out, _, err := runTokenWait(t, server, rendered, "", "5m0s", nil)
	require.NoError(t, err, "a wait whose pod template names no mark: %s", out)
	assert.NotContains(t, out, "waiting", "a rendered wait, which names no mark, reads no Secret")

	out, _, err = runTokenWait(t, server, rendered, "first-mark", "5m0s", func() {
		server.admin(t, nil, "create", "secret", "generic", components.AutoscalerSecret, "--namespace", components.AutoscalerNamespace,
			"--from-literal="+components.AutoscalerTokenItem+"=first-token")
		markSecret("first-mark")()
	})
	require.NoError(t, err, "a wait for a Secret that does not stand yet: %s", out)
	assert.Contains(t, out, "carries the mark first-mark")

	out, took, err := runTokenWait(t, server, rendered, "first-mark", "5m0s", nil)
	require.NoError(t, err, "a sync with no key change: %s", out)
	assert.Less(t, took, time.Minute, "a sync with no key change passes at once rather than at the timeout")

	out, _, err = runTokenWait(t, server, rendered, "second-mark", "5m0s", markSecret("second-mark"))
	require.NoError(t, err, "a wait for a new key's mark: %s", out)
	assert.Contains(t, out, "carries the mark second-mark")

	out, _, err = runTokenWait(t, server, rendered, "third-mark", "5s", nil)
	require.Error(t, err, "a wait for a mark the Secret never carries: %s", out)
	assert.Contains(t, out, "the Secret "+components.AutoscalerNamespace+"/"+components.AutoscalerSecret+" did not carry the mark third-mark",
		"the failed sync names the Secret and the mark it waited for")
	assert.NotContains(t, out, "forbidden", "the wait's account may read the Secret it waits for")
}

// runTokenWait runs the token wait of rendered marked with mark, as its Job's pod runs it with its own account and
// TIMEOUT set to timeout, and runs then once the wait says it begins, as the token's Application syncs meanwhile.
func runTokenWait(t *testing.T, server *apiServer, rendered []byte, mark, timeout string, then func()) (string, time.Duration, error) {
	t.Helper()
	if mark != "" {
		var err error
		rendered, err = components.AutoscalerStartedFor(rendered, mark)
		require.NoError(t, err)
	}
	job := testutil.Named(t, testutil.Documents(t, rendered), "Job", components.AutoscalerTokenWait)
	pod := testutil.Field(t, job, "spec", "template", "spec")
	container := testutil.Item(t, pod, "wait", "containers")
	var env []any
	for _, variable := range testutil.Field(t, container, "env").([]any) {
		switch name := testutil.Field(t, variable, "name"); name {
		case "EXPECTED_MARK":
			// The kubelet sets the variable from the pod template's annotation the fieldRef names.
			variable = map[string]any{"name": name, "value": testutil.Field(t, job, "spec", "template", "metadata", "annotations", components.SealedForAnnotation)}
		case "TIMEOUT":
			variable = map[string]any{"name": name, "value": timeout}
		}
		env = append(env, variable)
	}
	container["env"] = env
	cmd := server.asInCommand(t, components.AutoscalerNamespace, testutil.Field(t, pod, "serviceAccountName").(string),
		containerArgs(t, job, pod, container, nil), command(t, container)...)
	printed, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = cmd.Stdout
	started := time.Now()
	require.NoError(t, cmd.Start())
	var out strings.Builder
	for lines := bufio.NewScanner(printed); lines.Scan(); {
		out.WriteString(lines.Text() + "\n")
		if then != nil && strings.HasPrefix(lines.Text(), "token-wait: waiting") {
			then()
		}
	}
	err = cmd.Wait()
	return out.String(), time.Since(started), err
}

// workerNodes lists the worker named gone, which is not Ready, and twelve Ready workers of its group, each with fifty images.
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

// cloudWorkers lists fifty servers of group, the most the retirer reads on one page, each padded to the 2,743 bytes a
// Hetzner Cloud worker on a network behind a firewall lists.
func cloudWorkers(group string) []byte {
	servers := make([]string, 50)
	for i := range servers {
		servers[i] = fmt.Sprintf("%-2743s", fmt.Sprintf(`{"id":%d,"name":"%s-b%03d","labels":{"hcloud/node-group":%q}}`, i+1, group, i, group))
	}
	return []byte(`{"servers":[` + strings.Join(servers, ",") + `],"meta":{"pagination":{"next_page":null}}}`)
}
