//go:build apiserver

// istiod's copies, as the kit renders them, keep the mesh's control service up through a drained or lost node under the
// scheduler and controllers of the Kubernetes release the kit pins.
package talosclusterkit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const istioSystem = "istio-system"

// fakeKubelet stands in for the kubelet of each node its stopped file does not name: it marks a pod in istio-system
// Ready once the scheduler binds it there, and removes an evicted one, as a kubelet does once its containers stop.
const fakeKubelet = `set -euo pipefail
kubectl get pods -n istio-system --watch --output-watch-events -o json |
  jq --unbuffered -r 'select(.type != "DELETED") | .object | select(.spec.nodeName != null)
    | [.metadata.name, .spec.nodeName, (.metadata.deletionTimestamp != null),
       any(.status.conditions[]?; .type == "Ready" and .status == "True")] | @tsv' |
  while IFS=$'\t' read -r pod node evicted ready; do
    if grep -qxF "$node" /stopped/nodes; then
      continue
    fi
    if [ "$evicted" = true ]; then
      kubectl delete pod -n istio-system "$pod" --grace-period=0 --force --wait=false || true
    elif [ "$ready" = false ]; then
      kubectl patch pod -n istio-system "$pod" --subresource=status \
        -p '{"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"},{"type":"ContainersReady","status":"True"}]}}' || true
    fi
  done`

// meshNodes is an API server with a scheduler, the controllers a Deployment, its budget and a lost node need, and a
// stand-in kubelet, over three control-plane nodes tainted against apps, a burst member and workers worker-1 onward.
type meshNodes struct {
	*apiServer
	stopped string
}

func startMeshNodes(t *testing.T, workers int) *meshNodes {
	t.Helper()
	// A lost node's pods are evicted a second after it goes unreachable rather than the five minutes a pod tolerates by default.
	m := &meshNodes{apiServer: startAPIServer(t, "--default-unreachable-toleration-seconds=1", "--default-not-ready-toleration-seconds=1"),
		stopped: sharedDir(t)}
	writeFiles(t, m.stopped, map[string][]byte{"nodes": nil})
	m.run(t, "kube-scheduler", talosImage(t, "registry.k8s.io/kube-scheduler"), "--entrypoint", "/usr/local/bin/kube-scheduler", "--",
		"--kubeconfig=/keys/admin.kubeconfig", "--leader-elect=false")
	// The grace a node's heartbeat gets outlasts the check, since no node renews its lease and a lost node is marked so.
	m.run(t, "kube-controller-manager", talosImage(t, "registry.k8s.io/kube-controller-manager"), "--entrypoint", "/usr/local/bin/kube-controller-manager", "--",
		"--kubeconfig=/keys/admin.kubeconfig", "--leader-elect=false", "--node-monitor-grace-period=1h",
		"--controllers=deployment-controller,replicaset-controller,disruption-controller,node-lifecycle-controller,taint-eviction-controller")
	m.run(t, "kubelet", m.toolsImage, "-e", "KUBECONFIG=/keys/admin.kubeconfig", "-v", m.stopped+":/stopped:ro", "--entrypoint", "bash", "--",
		"-c", fakeKubelet)

	controlPlane := []map[string]any{{"key": "node-role.kubernetes.io/control-plane", "effect": "NoSchedule"}}
	nodes := []any{
		meshNode("cp-1", nil, controlPlane), meshNode("cp-2", nil, controlPlane), meshNode("cp-3", nil, controlPlane),
		meshNode("burst-1", map[string]string{components.BurstLabel: components.BurstValue}, nil),
	}
	for i := 1; i <= workers; i++ {
		nodes = append(nodes, meshNode(fmt.Sprintf("worker-%d", i), nil, nil))
	}
	m.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": nodes}), "create", "-f", "-")
	for _, node := range nodes {
		m.setReady(t, testutil.Field(t, node, "metadata", "name").(string), "True")
	}
	return m
}

// run starts image beside the API server as name, with argsAround's docker arguments before its "--" and the
// container's after it.
func (m *meshNodes) run(t *testing.T, name, image string, argsAround ...string) {
	t.Helper()
	split := slices.Index(argsAround, "--")
	container := m.etcd + "-" + name
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", container).Run() })
	testutil.Docker(t, append(append(append([]string{"run", "-d", "--rm", "--name", container, "--network", "container:" + m.etcd,
		"-v", m.keys + ":/keys:ro"}, argsAround[:split]...), image), argsAround[split+1:]...)...)
}

// meshNode is a node named name as its kubelet would register it, before setReady writes its room and readiness.
func meshNode(name string, labels map[string]string, taints []map[string]any) map[string]any {
	all := map[string]string{"kubernetes.io/hostname": name, "kubernetes.io/os": "linux"}
	maps.Copy(all, labels)
	spec := map[string]any{}
	if taints != nil {
		spec["taints"] = taints
	}
	return map[string]any{"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": name, "labels": all}, "spec": spec}
}

// setReady writes node's Ready condition as its kubelet would, True while it runs and Unknown as the node controller
// marks a node whose kubelet stopped answering.
func (m *meshNodes) setReady(t *testing.T, node, status string) {
	t.Helper()
	now := time.Now().UTC().Format(time.RFC3339)
	room := map[string]any{"cpu": "4", "memory": "16Gi", "pods": "110"}
	m.admin(t, nil, "patch", "node", node, "--subresource=status", "--type=merge", "-p", string(jsonOf(t, map[string]any{"status": map[string]any{
		"capacity": room, "allocatable": room,
		"conditions": []any{map[string]any{"type": "Ready", "status": status, "reason": "KubeletReady", "lastHeartbeatTime": now, "lastTransitionTime": now}},
	}})))
}

// lose stops node's kubelet and marks the node unreachable, as a powered-off node is.
func (m *meshNodes) lose(t *testing.T, node string) {
	t.Helper()
	writeFiles(t, m.stopped, map[string][]byte{"nodes": []byte(node + "\n")})
	m.setReady(t, node, "Unknown")
}

// applyIstiod applies istiod's Deployment, its service account and its disruption budget where the set renders one, as
// the release renders them for a cluster with workers where nodes may take istiod.
func (m *meshNodes) applyIstiod(t *testing.T, nodes int) {
	t.Helper()
	set, err := components.Default().KeepOffControlPlane()
	require.NoError(t, err)
	set, err = set.IstiodAcrossNodes(nodes)
	require.NoError(t, err)
	var out bytes.Buffer
	out.WriteString("apiVersion: v1\nkind: Namespace\nmetadata: {name: " + istioSystem + "}\n")
	for _, doc := range testutil.Documents(t, testutil.Manifest(t, "istiod", set.Served).Bytes) {
		if slices.Contains([]string{"ServiceAccount", "Deployment", "PodDisruptionBudget"}, doc["kind"].(string)) {
			data, err := yaml.Marshal(doc)
			require.NoError(t, err)
			out.WriteString("---\n")
			out.Write(data)
		}
	}
	m.admin(t, out.Bytes(), "create", "-f", "-")
}

type istiodCopy struct {
	name, uid, node string
	ready, evicted  bool
	unschedulable   bool
}

// copies are istiod's pods as the API server holds them.
func (m *meshNodes) copies(t *testing.T) []istiodCopy {
	t.Helper()
	var list struct {
		Items []struct {
			Metadata struct {
				Name, UID         string
				DeletionTimestamp *string
			}
			Spec   struct{ NodeName string }
			Status struct {
				Conditions []struct{ Type, Status, Reason string }
			}
		}
	}
	require.NoError(t, json.Unmarshal(m.admin(t, nil, "get", "pods", "-n", istioSystem, "-l", "istio=pilot", "-o", "json"), &list))
	var copies []istiodCopy
	for _, pod := range list.Items {
		c := istiodCopy{name: pod.Metadata.Name, uid: pod.Metadata.UID, node: pod.Spec.NodeName, evicted: pod.Metadata.DeletionTimestamp != nil}
		for _, condition := range pod.Status.Conditions {
			c.ready = c.ready || condition.Type == "Ready" && condition.Status == "True"
			c.unschedulable = c.unschedulable || condition.Type == "PodScheduled" && condition.Reason == "Unschedulable"
		}
		copies = append(copies, c)
	}
	return copies
}

// servingOn is the node of each Ready copy no eviction removes, by name.
func servingOn(copies []istiodCopy) map[string]string {
	on := map[string]string{}
	for _, c := range copies {
		if c.ready && !c.evicted {
			on[c.name] = c.node
		}
	}
	return on
}

// waitServing waits until the Ready copies, by the nodes they run on, are want, and returns them by name.
func (m *meshNodes) waitServing(t *testing.T, want []string, why string) map[string]string {
	t.Helper()
	var on map[string]string
	serving := func() bool {
		on = servingOn(m.copies(t))
		return slices.Equal(slices.Sorted(maps.Values(on)), want)
	}
	if !assert.Eventually(t, serving, 3*time.Minute, time.Second, why) {
		require.FailNow(t, "istiod's copies never came to serve on "+strings.Join(want, ", "), "serving: %v\nall: %+v\n%s", on, m.copies(t), m.logs())
	}
	return on
}

// drain runs the drain the kit's node replacement runs, and returns its exit and output.
func (m *meshNodes) drain(t *testing.T, node string) (string, error) {
	t.Helper()
	out, err := m.adminCommand(nil, "drain", node, "--ignore-daemonsets", "--delete-emptydir-data", "--force", "--timeout=2m").CombinedOutput()
	return string(out), err
}

func (m *meshNodes) logs() string {
	var out strings.Builder
	for _, name := range []string{"kube-scheduler", "kube-controller-manager", "kubelet"} {
		logs, _ := exec.Command("docker", "logs", "--tail", "40", m.etcd+"-"+name).CombinedOutput()
		fmt.Fprintf(&out, "== %s\n%s\n", name, logs)
	}
	return out.String()
}

func jsonOf(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	require.NoError(t, err)
	return data
}

func TestAPIServer_IstiodRunsOneCopyOnEachOfTwoNodesThatMayTakeItAndADrainOfOneCompletesWhileTheOtherServes(t *testing.T) {
	m := startMeshNodes(t, 2)
	m.applyIstiod(t, 2)
	before := m.waitServing(t, []string{"worker-1", "worker-2"}, "one copy on each worker, and none on a control-plane node or the burst member")

	out, err := m.drain(t, "worker-2")

	require.NoError(t, err, "the drain of worker-2, which the budget lets take one copy at a time:\n%s\n%s", out, m.logs())
	after := m.waitServing(t, []string{"worker-1", "worker-1"}, "the drained copy starts again on worker-1, beside the copy that kept serving")
	for name, node := range before {
		if node == "worker-1" {
			assert.Equal(t, "worker-1", after[name], "the copy on worker-1 serves through the drain of worker-2")
		}
	}
}

func TestAPIServer_IstiodServesFromTheOtherNodeWhenOneOfTwoIsLostAndTheLostCopyStartsAgainBesideIt(t *testing.T) {
	m := startMeshNodes(t, 2)
	m.applyIstiod(t, 2)
	before := m.waitServing(t, []string{"worker-1", "worker-2"}, "one copy on each worker")

	m.lose(t, "worker-2")

	after := m.waitServing(t, []string{"worker-1", "worker-1"},
		"the lost node's copy, evicted, starts again on worker-1, which the spread lets take a second since it counts no node tainted unreachable")
	for name, node := range before {
		if node == "worker-1" {
			assert.Equal(t, "worker-1", after[name], "the copy on worker-1 serves through the loss of worker-2")
		}
	}
}

func TestAPIServer_IstiodRunsOneCopyWhereOneNodeMayTakeItAndADrainOfThatNodeCompletesLeavingItsReplacementWaiting(t *testing.T) {
	m := startMeshNodes(t, 1)
	m.applyIstiod(t, 1)
	m.waitServing(t, []string{"worker-1"}, "one copy on the one worker")

	out, err := m.drain(t, "worker-1")

	require.NoError(t, err, "the drain of the one worker, which no budget holds:\n%s\n%s", out, m.logs())
	waiting := func() bool {
		copies := m.copies(t)
		return len(copies) == 1 && copies[0].node == "" && copies[0].unschedulable
	}
	assert.Eventually(t, waiting, time.Minute, time.Second,
		"the one copy's replacement waits, since no other node may take it: %+v", m.copies(t))
}
