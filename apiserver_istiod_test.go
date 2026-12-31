//go:build apiserver

// istiod and the cluster's controllers, as the kit renders them, serve through a drained node, a lost node or a lost zone,
// and roll out while one is lost, under the scheduler and controllers of the Kubernetes release the kit pins.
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

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const istioSystem = "istio-system"

var nodeZones = []string{"fsn1", "nbg1", "hel1"}

// fakeKubelet stands in for the kubelet of each node its stopped file does not name: it marks a pod Ready
// once the scheduler binds it there, and removes an evicted one, as a kubelet does once its containers stop.
const fakeKubelet = `set -euo pipefail
kubectl get pods --all-namespaces --watch --output-watch-events -o json |
  jq --unbuffered -r 'select(.type != "DELETED") | .object | select(.spec.nodeName != null)
    | [.metadata.namespace, .metadata.name, .spec.nodeName, (.metadata.deletionTimestamp != null),
       any(.status.conditions[]?; .type == "Ready" and .status == "True")] | @tsv' |
  while IFS=$'\t' read -r namespace pod node evicted ready; do
    if grep -qxF "$node" /stopped/nodes; then
      continue
    fi
    if [ "$evicted" = true ]; then
      kubectl delete pod -n "$namespace" "$pod" --grace-period=0 --force --wait=false || true
    elif [ "$ready" = false ]; then
      kubectl patch pod -n "$namespace" "$pod" --subresource=status \
        -p '{"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"},{"type":"ContainersReady","status":"True"}]}}' || true
    fi
  done`

// meshNodes is an API server with a scheduler, the controllers a Deployment, its budget and a lost node need, and a
// stand-in kubelet, over control-plane nodes cp-1 to cp-3 tainted against apps, each in the zone of nodeZones its number
// names, a burst member in none, and workers worker-1 onward in the zones the test names.
type meshNodes struct {
	*apiServer
	stopped string
	// namespaces is the namespace of each Deployment applySpread applied.
	namespaces map[string]string
}

func startMeshNodes(t *testing.T, workerZones ...string) *meshNodes {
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
		"--controllers=deployment-controller,replicaset-controller,statefulset-controller,daemonset-controller,disruption-controller,node-lifecycle-controller,taint-eviction-controller,serviceaccount-controller")
	m.run(t, "kubelet", m.toolsImage, "-e", "KUBECONFIG=/keys/admin.kubeconfig", "-v", m.stopped+":/stopped:ro", "--entrypoint", "bash", "--",
		"-c", fakeKubelet)

	nodes := []any{meshNode("burst-1", map[string]string{components.BurstLabel: components.BurstValue}, nil)}
	for i, zone := range nodeZones {
		nodes = append(nodes, meshNode(fmt.Sprintf("cp-%d", i+1), map[string]string{components.ControlPlaneLabel: "", components.ZoneLabel: zone},
			[]map[string]any{{"key": components.ControlPlaneLabel, "effect": "NoSchedule"}}))
	}
	for i, zone := range workerZones {
		nodes = append(nodes, meshNode(fmt.Sprintf("worker-%d", i+1), map[string]string{components.ZoneLabel: zone}, nil))
	}
	m.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": nodes}), "create", "-f", "-")
	for _, node := range nodes {
		m.setReady(t, testutil.Field(t, node, "metadata", "name").(string), "True")
	}
	return m
}

// meshNode is a node named name as its kubelet would register it, before setReady writes its room and readiness.
func meshNode(name string, labels map[string]string, taints []map[string]any) map[string]any {
	all := map[string]string{"kubernetes.io/hostname": name, "kubernetes.io/os": "linux", "kubernetes.io/arch": "amd64"}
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

// lose stops the kubelet of each of nodes and marks the node unreachable, as a powered-off node is.
func (m *meshNodes) lose(t *testing.T, nodes ...string) {
	t.Helper()
	writeFiles(t, m.stopped, map[string][]byte{"nodes": []byte(strings.Join(nodes, "\n") + "\n")})
	for _, node := range nodes {
		m.setReady(t, node, "Unknown")
	}
}

// comeBack starts the kubelet of each lost node again, which removes the pods evicted while the node was away.
func (m *meshNodes) comeBack(t *testing.T, nodes ...string) {
	t.Helper()
	writeFiles(t, m.stopped, map[string][]byte{"nodes": nil})
	for _, node := range nodes {
		m.setReady(t, node, "True")
		m.admin(t, nil, "delete", "pods", "--all-namespaces", "--field-selector", "spec.nodeName="+node, "--grace-period=0", "--force")
	}
}

// offer has node offer memory and room for pods, as its kubelet reports what the node has.
func (m *meshNodes) offer(t *testing.T, node, memory, pods string) {
	t.Helper()
	m.admin(t, nil, "patch", "node", node, "--subresource=status", "--type=merge", "-p",
		string(jsonOf(t, map[string]any{"status": map[string]any{"allocatable": map[string]any{"memory": memory, "pods": pods}}})))
}

// applyIstiod applies istiod's Deployment, its service account and its disruption budget where the set renders one, as
// the release renders them for a cluster whose workers sit in workerZones.
func (m *meshNodes) applyIstiod(t *testing.T, workerZones ...string) {
	t.Helper()
	set, err := components.Default().KeepOffControlPlane()
	require.NoError(t, err)
	set, err = set.IstiodAcrossNodes(workerZones)
	require.NoError(t, err)
	m.applyPods(t, testutil.Documents(t, testutil.Manifest(t, "istiod", set.Served).Bytes))
}

// applyPods applies the Deployments, StatefulSets and DaemonSets in docs, their priorities, service accounts and
// disruption budgets, and the namespaces these live in.
func (m *meshNodes) applyPods(t *testing.T, docs []map[string]any) {
	t.Helper()
	var namespaces, pods []any
	for _, doc := range docs {
		if doc["kind"] == "PriorityClass" {
			pods = append(pods, doc)
		}
		if !slices.Contains([]string{"ServiceAccount", "Deployment", "StatefulSet", "DaemonSet", "PodDisruptionBudget"}, doc["kind"].(string)) {
			continue
		}
		namespaces = append(namespaces, map[string]any{"apiVersion": "v1", "kind": "Namespace",
			"metadata": map[string]any{"name": testutil.Field(t, doc, "metadata", "namespace")}})
		pods = append(pods, doc)
	}
	for _, items := range [][]any{namespaces, pods} {
		m.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": items}), "apply", "--server-side", "-f", "-")
	}
}

type podCopy struct {
	name, uid, node string
	ready, evicted  bool
	unschedulable   bool
}

// copies are istiod's pods as the API server holds them.
func (m *meshNodes) copies(t *testing.T) []podCopy {
	t.Helper()
	return m.pods(t, "-n", istioSystem, "-l", "istio=pilot")
}

// pods are the pods kubectl's selection holds.
func (m *meshNodes) pods(t *testing.T, selection ...string) []podCopy {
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
	require.NoError(t, json.Unmarshal(m.admin(t, nil, append([]string{"get", "pods", "-o", "json"}, selection...)...), &list))
	var copies []podCopy
	for _, pod := range list.Items {
		c := podCopy{name: pod.Metadata.Name, uid: pod.Metadata.UID, node: pod.Spec.NodeName, evicted: pod.Metadata.DeletionTimestamp != nil}
		for _, condition := range pod.Status.Conditions {
			c.ready = c.ready || condition.Type == "Ready" && condition.Status == "True"
			c.unschedulable = c.unschedulable || condition.Type == "PodScheduled" && condition.Reason == "Unschedulable"
		}
		copies = append(copies, c)
	}
	return copies
}

// servingOn is the node of each Ready copy no eviction removes, by name.
func servingOn(copies []podCopy) map[string]string {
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
	m.await(t, serving, "istiod's copies on "+strings.Join(want, ", ")+": "+why)
	return on
}

// await waits until done, and fails with what and every pod once three minutes pass.
func (m *meshNodes) await(t *testing.T, done func() bool, what string) {
	t.Helper()
	if !assert.Eventually(t, done, 3*time.Minute, time.Second, what) {
		require.FailNow(t, "never came: "+what, "all pods: %+v\n%s", m.pods(t, "--all-namespaces"), m.logs())
	}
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

func TestAPIServer_IstiodRunsOneCopyOnEachOfTwoNodesInOneZoneThatMayTakeItAndADrainOfOneCompletesWhileTheOtherServes(t *testing.T) {
	m := startMeshNodes(t, "fsn1", "fsn1")
	m.applyIstiod(t, "fsn1", "fsn1")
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

func TestAPIServer_IstiodServesFromTheOtherNodeWhenOneOfTwoInOneZoneIsLostAndTheLostCopyStartsAgainBesideIt(t *testing.T) {
	m := startMeshNodes(t, "fsn1", "fsn1")
	m.applyIstiod(t, "fsn1", "fsn1")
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
	m := startMeshNodes(t, "fsn1")
	m.applyIstiod(t, "fsn1")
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

func TestAPIServer_EachControllerTheReleaseSpreadsRunsOneInstanceInEachOfThreeZonesAndRollsOutDrainsAndReturnsHomeAroundALostZone(t *testing.T) {
	m := startMeshNodes(t, nodeZones...)
	all := spreadNodes{workers: []string{"worker-1", "worker-2", "worker-3"}, controlPlane: []string{"cp-1", "cp-2", "cp-3"}}
	left := spreadNodes{workers: all.workers[:2], controlPlane: all.controlPlane[:2]}
	// The node rollout that lifts the hold waits for every instance, so none may wait on a node that still carries it.
	m.admin(t, nil, "taint", "node", "worker-3", nodeconfig.JobIsolationHold+":NoSchedule")
	asked := m.applySpread(t, nodeZones...)
	for deployment, instances := range asked {
		require.Equal(t, 3, instances, "the instances %s asks for over three zones", deployment)
	}
	m.await(t, func() bool { return m.serveApart(t, asked, all, nil) }, "three instances of each controller, one per zone")

	for _, step := range []struct {
		name string
		run  func(t *testing.T)
	}{
		{"ALostZonesInstancesWaitForItAndNeverShareAnother", func(t *testing.T) {
			m.lose(t, "worker-3", "cp-3")

			m.await(t, func() bool { return m.waiting(t) >= len(asked) && m.serveApart(t, asked, left, nil) },
				"one instance of each controller in each zone left, and the third waiting")
		}},
		{"ARolloutReplacesTheInstancesInTheZonesLeftWhileOneOfEachServes", func(t *testing.T) {
			before := servingOn(m.pods(t, "--all-namespaces"))
			rolled := maps.Clone(asked)
			// Recreate waits for the lost node's pod to end, which no node is there to do.
			delete(rolled, "plugin-barman-cloud")
			for deployment := range rolled {
				m.admin(t, nil, "rollout", "restart", "deployment", deployment, "-n", m.namespaces[deployment])
			}

			m.await(t, func() bool {
				serving := byDeployment(servingOn(m.pods(t, "--all-namespaces")), nil)
				for deployment := range rolled {
					assert.NotEmpty(t, serving[deployment], "the instances of %s that serve through the rollout", deployment)
				}
				return m.serveApart(t, rolled, left, before)
			}, "a new instance of each controller in each zone left")
		}},
		{"ADrainInASecondZoneCompletesWhileTheThirdZonesInstancesServe", func(t *testing.T) {
			out, err := m.drain(t, "worker-2")

			require.NoError(t, err, "the drain of worker-2 while worker-3 is lost:\n%s\n%s", out, m.logs())
			serving := byDeployment(servingOn(m.pods(t, "--all-namespaces")), nil)
			for deployment := range asked {
				assert.NotEmpty(t, serving[deployment], "the instances of %s that serve through the drain", deployment)
			}
			m.admin(t, nil, "uncordon", "worker-2")
		}},
		{"TheLostZonesInstancesReturnThereByThemselves", func(t *testing.T) {
			m.comeBack(t, "worker-3", "cp-3")

			m.await(t, func() bool { return m.serveApart(t, asked, all, nil) }, "three instances of each controller again, one per zone")
		}},
		{"ARolloutWithEveryZoneThereEndsWithOneInstanceInEach", func(t *testing.T) {
			before := servingOn(m.pods(t, "--all-namespaces"))
			for deployment := range asked {
				m.admin(t, nil, "rollout", "restart", "deployment", deployment, "-n", m.namespaces[deployment])
			}

			m.await(t, func() bool { return m.serveApart(t, asked, all, before) }, "three new instances of each controller, one per zone")
		}},
	} {
		if !t.Run(step.name, step.run) {
			t.FailNow()
		}
	}
}

func TestAPIServer_ANewInstanceTakesNoZoneThatHoldsOneOfItsReleaseWhileOldInstancesStillCountInTheOthers(t *testing.T) {
	m := startMeshNodes(t, nodeZones...)
	built, err := components.HostingServed().KeepOffControlPlane()
	require.NoError(t, err)
	spread, err := built.ControllersAcrossZones(nodeZones, nodeZones)
	require.NoError(t, err)
	spread, err = spread.IstiodAcrossNodes(nodeZones)
	require.NoError(t, err)
	spread, _, err = spread.OneActiveAcrossZones(nodeZones, nodeZones, nil, testutil.ToolsImage)
	require.NoError(t, err)
	dns, err := components.CoreDNS(nodeZones, nil)
	require.NoError(t, err)
	docs := append(harborOverZones(t), testutil.Documents(t, dns[0].Bytes)...)
	for _, manifest := range slices.Concat(spread.Served, spread.Inline) {
		docs = append(docs, testutil.Documents(t, manifest.Bytes)...)
	}
	deployments := testutil.Kind(docs, "Deployment")
	m.applyPods(t, slices.Concat(testutil.Kind(docs, "PriorityClass"), testutil.Kind(docs, "ServiceAccount")))
	parts := m.applyParts(t, deployments)
	require.Greater(t, len(parts), 20, "the Deployments of three instances")
	for _, p := range parts {
		m.await(t, func() bool { return standsIn(m.podsOf(t, p), 3, "1", "2", "3") }, "one instance of "+p.name+" in each zone")
	}
	// A rollout stops one old instance and asks for two new ones while the other old ones still run. That lasts a moment,
	// so the test holds it: it stops the controllers and makes the pods they would.
	testutil.Docker(t, "stop", m.etcd+"-kube-controller-manager")
	var second []any
	for _, p := range parts {
		for _, old := range m.podsOf(t, p) {
			if !strings.HasSuffix(old.node, "-3") {
				continue
			}
			m.admin(t, nil, "delete", "pod", old.name, "-n", p.namespace)
			template := testutil.Field(t, testutil.Named(t, deployments, "Deployment", p.name), "spec", "template").(map[string]any)
			instance := func(name string) map[string]any {
				pod := testutil.DeepCopy(template)
				labels := testutil.Field(t, pod, "metadata", "labels").(map[string]any)
				labels["pod-template-hash"] = "new"
				pod["apiVersion"], pod["kind"] = "v1", "Pod"
				pod["metadata"] = map[string]any{"name": p.name + "-new-" + name, "namespace": p.namespace, "labels": labels}
				return pod
			}
			first := instance("first")
			first["spec"].(map[string]any)["nodeName"] = old.node
			m.admin(t, jsonOf(t, first), "create", "-f", "-")
			second = append(second, instance("second"))
		}
	}
	require.Len(t, second, len(parts), "the Deployments whose first new instance stands in the third zone")
	// Of the zones the rule leaves a new instance, the scheduler then chooses the third.
	for _, node := range []string{"worker-1", "worker-2", "cp-1", "cp-2"} {
		m.admin(t, nil, "taint", "node", node, "example.com/fuller:PreferNoSchedule")
	}

	m.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": second}), "create", "-f", "-")

	var beside, waiting []string
	for _, p := range parts {
		m.await(t, func() bool {
			placed := m.pods(t, "-n", p.namespace, "--field-selector", "metadata.name="+p.name+"-new-second")[0]
			if placed.node == "" && !placed.unschedulable {
				return false
			}
			if strings.HasSuffix(placed.node, "-3") {
				beside = append(beside, p.name)
			}
			if placed.node == "" {
				waiting = append(waiting, p.name)
			}
			return true
		}, "a decision on the second new instance of "+p.name)
	}
	assert.Empty(t, beside, "the parts whose second new instance stands beside the first in the third zone, where no rollout moves it again")
	assert.Equal(t, []string{"cilium-operator"}, waiting, "the parts whose second new instance waits for an old one to go, since its rule counts the instances of every release")
}

func TestAPIServer_EachControllerServesWhileAReleaseAsksForAThirdInstanceNoWorkerHasRoomForWhichLeavesTheOtherTwoAlone(t *testing.T) {
	m := startMeshNodes(t, nodeZones...)
	all := spreadNodes{workers: []string{"worker-1", "worker-2", "worker-3"}, controlPlane: []string{"cp-1", "cp-2", "cp-3"}}
	m.offer(t, "worker-3", "1Gi", "0")
	two := m.applySpread(t, "fsn1", "nbg1")
	withFewerThan := func(least int) []string {
		serving := byDeployment(servingOn(m.pods(t, "--all-namespaces")), nil)
		return slices.DeleteFunc(slices.Sorted(maps.Keys(two)), func(name string) bool { return len(serving[name]) >= least })
	}
	m.await(t, func() bool { return len(withFewerThan(2)) == 0 }, "two instances of each controller")

	three := m.applySpread(t, nodeZones...)

	// Its manifest stops every instance before it starts the next, at each release that changes it.
	delete(two, "plugin-barman-cloud")
	assert.Never(t, func() bool { return !assert.Empty(t, withFewerThan(1), "the controllers no instance of which serves") }, 30*time.Second, time.Second, "a controller stops serving while the release rolls out")
	m.await(t, func() bool {
		updatedReadyAll := string(m.admin(t, nil, "get", "deployments", "--all-namespaces", "-o",
			`jsonpath={range .items[*]}{.metadata.name}={.status.updatedReplicas}/{.status.readyReplicas}/{.status.replicas} {end}`))
		return !slices.ContainsFunc(slices.Collect(maps.Keys(three)), func(name string) bool {
			return len(all.of(name)) == len(all.workers) && all.of(name)[0] == "worker-1" && !strings.Contains(" "+updatedReadyAll, " "+name+"=3/2/3 ")
		})
	}, "two instances of each controller on workers serving as the release states them, and the third waiting")
	serving := servingOn(m.pods(t, "--all-namespaces"))
	assert.Never(t, func() bool { return !maps.Equal(serving, servingOn(m.pods(t, "--all-namespaces"))) }, 20*time.Second, time.Second, "an instance that serves is replaced while the third waits")
	assert.Contains(t, string(m.admin(t, nil, "get", "pods", "-n", istioSystem, "-o", `jsonpath={.items[*].status.conditions[?(@.reason=="Unschedulable")].message}`)),
		"Insufficient memory", "why istiod's third instance waits, in the scheduler's words")

	m.offer(t, "worker-3", "16Gi", "110")
	m.await(t, func() bool { return m.serveApart(t, three, all, nil) }, "three instances of each controller, one per zone, once worker-3 has room")
}

func TestAPIServer_TheCollectorsClusterCopyWaitsForRoomOnAFullNodeAndLeavesTheAppThatFillsItRunning(t *testing.T) {
	m := startMeshNodes(t, "fsn1", "nbg1")
	m.applyPods(t, []map[string]any{{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": map[string]any{"name": "web", "namespace": "app-shop"}}})
	m.admin(t, []byte(`{apiVersion: v1, kind: Pod, metadata: {name: web, namespace: app-shop}, spec: {serviceAccountName: web,
 nodeSelector: {kubernetes.io/hostname: worker-1}, containers: [{name: web, image: registry.example/app, resources: {requests: {cpu: "4"}}}]}}`), "create", "-f", "-")
	app := func() []podCopy { return m.pods(t, "-n", "app-shop") }
	m.await(t, func() bool { return len(servingOn(app())) == 1 }, "the app that takes the whole of worker-1")
	before := app()
	docs := testutil.Documents(t, telemetryOf(t, components.Default(), testutil.TelemetryExport()).Bytes)
	copies := func() []podCopy { return m.pods(t, "-n", components.TelemetryNamespace) }

	m.applyPods(t, slices.DeleteFunc(docs, func(doc map[string]any) bool {
		namespace, _ := testutil.Field(t, doc, "metadata", "namespace").(string)
		return namespace == "kube-system"
	}))

	m.await(t, func() bool {
		return len(servingOn(copies())) == 5 && slices.ContainsFunc(copies(), func(c podCopy) bool { return c.unschedulable })
	}, "an instance on each of the five nodes with room, and one the scheduler found none for")
	assert.Equal(t, before, app(), "the app's own pod")
	m.admin(t, nil, "delete", "pod", "web", "-n", "app-shop", "--grace-period=0", "--force")
	m.await(t, func() bool { return len(servingOn(copies())) == 6 }, "the waiting instance once worker-1 has room")
}

func TestAPIServer_TheReadmesRoomCheckReadsOnlyAndComparesTheFreestNodeOfEachLocationWithWhatIstiodAsksAndNamesEachNodeTooFullForTheCollector(t *testing.T) {
	m := &meshNodes{apiServer: startAPIServer(t)}
	m.applyIstiod(t, "fsn1", "nbg1")
	controlPlane := meshNode("cp-1", map[string]string{components.ZoneLabel: "ash"}, []map[string]any{{"key": components.ControlPlaneLabel, "effect": "NoSchedule"}})
	nodes := []any{controlPlane, meshNode("burst-1", map[string]string{components.BurstLabel: components.BurstValue, components.ZoneLabel: "nbg1"}, nil)}
	for name, zone := range map[string]string{"serves": "fsn1", "short-of-cpu": "nbg1", "short-of-memory": "nbg1", "free": "hel1", "off": "hel1",
		"full": "hel1", "full-beside-a-copy": "hel1"} {
		nodes = append(nodes, meshNode(name, map[string]string{components.ZoneLabel: zone}, nil))
	}
	pod := func(name, node string, labels map[string]string, containers, initContainers []any) any {
		return map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name, "namespace": istioSystem, "labels": labels},
			"spec": map[string]any{"nodeName": node, "serviceAccountName": "istiod", "containers": containers, "initContainers": initContainers}}
	}
	asks := func(name, restart, cpu, memory string) any {
		container := map[string]any{"name": name, "image": "registry.example/app", "resources": map[string]any{"requests": map[string]any{"cpu": cpu, "memory": memory}}}
		if restart != "" {
			container["restartPolicy"] = restart
		}
		return container
	}
	m.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": append(nodes,
		pod("istiod-1", "serves", map[string]string{"app": "istiod", "istio": "pilot"}, []any{asks("discovery", "", "500m", "2Gi")}, nil),
		pod("app", "short-of-cpu", nil, []any{asks("app", "", "3500m", "1Gi")}, []any{asks("sidecar", "Always", "0.2", "128Mi")}),
		pod("database", "short-of-memory", nil, []any{asks("app", "", "1", "1Gi")}, []any{asks("first", "", "100m", "15Gi")}),
		pod("done", "free", nil, []any{asks("app", "", "4", "16Gi")}, nil),
		pod("search", "full", nil, []any{asks("app", "", "3990m", "1Gi")}, nil),
		pod("cache", "full-beside-a-copy", nil, []any{asks("app", "", "4", "1Gi")}, nil),
		pod("queue", "burst-1", nil, []any{asks("app", "", "1", "16320Mi")}, nil),
		pod("web", "free", nil, []any{asks("app", "", "1", "1073741824")}, nil))}), "create", "-f", "-")
	for _, node := range nodes {
		m.setReady(t, testutil.Field(t, node, "metadata", "name").(string), "True")
	}
	// The API server taints each new node not-ready, and the node controller this server lacks lifts that once it is.
	m.admin(t, nil, "taint", "nodes", "cp-1", "burst-1", "serves", "short-of-cpu", "short-of-memory", "free", "full", "full-beside-a-copy", "node.kubernetes.io/not-ready-")
	m.admin(t, nil, "patch", "pod/done", "-n", istioSystem, "--subresource=status", "-p", `{"status":{"phase":"Succeeded"}}`)
	m.reader(t, istioSystem)
	check := func() string {
		out, err := m.asIn(t, istioSystem, "reader", []string{"--read-only", "--tmpfs", "/tmp"}, "bash", "-euo", "pipefail", "-c",
			readmeCommands(t, "### What to check before a running cluster takes its third instances"))
		require.NoError(t, err, out)
		return out
	}
	locations := "ash: no Ready node here takes istiod\n" +
		"fsn1: serves has 3500m CPU and 14336 MiB of memory free, and istiod already runs in this location\n" +
		"hel1: free has 3000m CPU and 15360 MiB of memory free, and istiod's 500m and 2048 MiB fit\n" +
		"nbg1: short-of-cpu has 300m CPU and 15232 MiB of memory free, and istiod's 500m and 2048 MiB do not fit\n"

	assert.Equal(t, locations, check(), "a cluster that exports no telemetry")

	docs := testutil.Documents(t, telemetryOf(t, components.Default(), testutil.TelemetryExport()).Bytes)
	var copies []any
	for workload, node := range map[string]string{"mitstack-telemetry-node": "serves", clusterCopy: "full-beside-a-copy"} {
		set := testutil.Named(t, docs, "DaemonSet", workload)
		namespace := testutil.Field(t, set, "metadata", "namespace")
		if namespace != "kube-system" {
			m.admin(t, nil, "create", "namespace", namespace.(string))
		}
		m.admin(t, nil, "create", "serviceaccount", "reads", "-n", namespace.(string))
		one := pod("reads", node, testutil.Labels(t, set, "spec", "template", "metadata", "labels"), []any{asks("reads", "", "0", "0")}, nil)
		one.(map[string]any)["metadata"].(map[string]any)["namespace"] = namespace
		one.(map[string]any)["spec"].(map[string]any)["serviceAccountName"] = "reads"
		copies = append(copies, one)
	}
	m.admin(t, jsonOf(t, map[string]any{"apiVersion": "v1", "kind": "List", "items": copies}), "create", "-f", "-")
	asked := testutil.Field(t, testutil.Named(t, docs, "DaemonSet", clusterCopy), "spec", "template", "spec", "containers", "0", "resources", "requests").(map[string]any)
	needs := fmt.Sprintf("%v and %v MiB", asked["cpu"], strings.TrimSuffix(asked["memory"].(string), "Mi"))

	assert.Equal(t, locations+"burst-1: 3000m CPU and 64 MiB of memory free, and the telemetry Collector's "+needs+" do not fit\n"+
		"full: 10m CPU and 15360 MiB of memory free, and the telemetry Collector's "+needs+" do not fit\n", check(), "a cluster that exports its telemetry")
}

func TestAPIServer_ARolloutOfHarborEndsWithOneInstanceOfEachPartInEachOfThreeZones(t *testing.T) {
	m := startMeshNodes(t, nodeZones...)
	parts := map[string]int{"harbor-core": 3, "harbor-jobservice": 3, "harbor-portal": 3, "harbor-registry": 3}
	workers := spreadNodes{workers: []string{"worker-1", "worker-2", "worker-3"}}
	m.applyPods(t, slices.DeleteFunc(harborOverZones(t), func(doc map[string]any) bool {
		return parts[testutil.Field(t, doc, "metadata", "name").(string)] == 0
	}))
	m.await(t, func() bool { return m.serveApart(t, parts, workers, nil) }, "one instance of each part in each zone")

	for range 3 {
		for part := range parts {
			m.admin(t, nil, "rollout", "restart", "deployment", part, "-n", components.HarborNamespace)
		}
		for part := range parts {
			m.admin(t, nil, "rollout", "status", "deployment", part, "-n", components.HarborNamespace, "--timeout=2m")
		}

		on := byDeployment(servingOn(m.pods(t, "-n", components.HarborNamespace)), nil)
		for part := range parts {
			assert.ElementsMatch(t, workers.workers, on[part], "the nodes %s runs on once its rollout has ended, one in each zone", part)
		}
	}
}

func TestAPIServer_EachControllerOfAClusterWithWorkersInTwoZonesServesFromTheOtherWhileOneIsLost(t *testing.T) {
	m := startMeshNodes(t, "fsn1", "nbg1")
	asked := m.applySpread(t, "fsn1", "nbg1")
	m.await(t, func() bool {
		return m.serveApart(t, asked, spreadNodes{workers: []string{"worker-1", "worker-2"}, controlPlane: []string{"cp-1", "cp-2", "cp-3"}}, nil)
	}, "one instance of each controller in each zone its nodes sit in")

	m.lose(t, "worker-2", "cp-2")

	m.await(t, func() bool {
		return m.serveApart(t, asked, spreadNodes{workers: []string{"worker-1"}, controlPlane: []string{"cp-1", "cp-3"}}, nil)
	}, "one instance of each controller in each zone left, and all three of Kyverno's admission controller")
}

func TestAPIServer_EachControllerOfAClusterThatShrinksFromThreeZonesToTwoRollsOutToOneInstanceInEachZoneLeft(t *testing.T) {
	m := startMeshNodes(t, nodeZones...)
	controlPlane := []string{"cp-1", "cp-2", "cp-3"}
	three := m.applySpread(t, nodeZones...)
	m.await(t, func() bool {
		return m.serveApart(t, three, spreadNodes{workers: []string{"worker-1", "worker-2", "worker-3"}, controlPlane: controlPlane}, nil)
	}, "one instance of each controller in each of three zones")

	m.admin(t, nil, "cordon", "worker-3")
	two := m.applySpread(t, nodeZones[:2]...)

	for deployment := range two {
		m.admin(t, nil, "rollout", "status", "deployment", deployment, "-n", m.namespaces[deployment], "--timeout=2m")
	}
	// The rollouts leave a Deployment that keeps its three zones as it runs, and a cordon moves none of its pods.
	out, err := m.drain(t, "worker-3")
	require.NoError(t, err, "the drain of worker-3, which leaves the cluster:\n%s\n%s", out, m.logs())
	m.await(t, func() bool {
		return m.serveApart(t, two, spreadNodes{workers: []string{"worker-1", "worker-2"}, controlPlane: controlPlane}, nil)
	}, "one instance of each controller in each zone left, and all three of Kyverno's admission controller")
}

func TestAPIServer_EachControllerOfAClusterThatShrinksToOneZoneRollsOutBesideTheInstanceThatHeldTheZone(t *testing.T) {
	m := startMeshNodes(t, "fsn1", "nbg1")
	asked := m.applySpread(t, "fsn1", "nbg1")
	m.await(t, func() bool {
		return m.serveApart(t, asked, spreadNodes{workers: []string{"worker-1", "worker-2"}, controlPlane: []string{"cp-1", "cp-2", "cp-3"}}, nil)
	}, "one instance of each controller in each zone its nodes sit in")
	// The control plane keeps its three zones, so its two controllers do not shrink.
	delete(asked, "cilium-operator")
	delete(asked, "kubelet-serving-cert-approver")
	built, err := components.HostingServed().KeepOffControlPlane()
	require.NoError(t, err)
	var docs []map[string]any
	for _, manifest := range built.Served {
		for _, doc := range testutil.Kind(testutil.Documents(t, manifest.Bytes), "Deployment") {
			if _, spread := asked[testutil.Field(t, doc, "metadata", "name").(string)]; spread {
				docs = append(docs, doc)
			}
		}
	}
	require.Len(t, docs, len(asked), "the Deployments that roll out")

	m.admin(t, nil, "cordon", "worker-2")
	m.applyPods(t, docs)

	for deployment := range asked {
		m.admin(t, nil, "rollout", "status", "deployment", deployment, "-n", m.namespaces[deployment], "--timeout=2m")
	}
}

func TestAPIServer_EachRedisKeepsOneServerInEachOfThreeZonesAndADrainBesideALostZoneTakesArgoCDsServerAndNeverHarborsMajority(t *testing.T) {
	m := startMeshNodes(t, nodeZones...)
	m.applySpread(t, nodeZones...)
	harbor, err := components.HostingServed().Harbor(&components.HarborInputs{Host: "registry.example.com", Bucket: "registry-layers", Region: "nl-ams",
		Endpoint: "https://s3.storage.example.com", LeaseResource: "arn:cloud:registry", Resource: "example.registry"}, "sub-0123", testutil.ToolsImage, "https://platform.example.com")
	require.NoError(t, err)
	harbor, err = components.HarborAcrossZones(harbor, nodeZones)
	require.NoError(t, err)
	m.applyPods(t, slices.DeleteFunc(testutil.Documents(t, harbor[0].Bytes), func(doc map[string]any) bool {
		return !strings.HasPrefix(testutil.Field(t, doc, "metadata", "name").(string), "harbor-redis-ha")
	}))
	selections := map[string]string{"argocd": "app=redis-ha,release=argocd", "harbor": "app=redis-ha,release=harbor"}
	serveOn := func(namespace string, want ...string) func() bool {
		return func() bool {
			on := servingOn(m.pods(t, "-n", namespace, "-l", selections[namespace]))
			return slices.Equal(slices.Sorted(maps.Values(on)), want)
		}
	}
	for namespace := range selections {
		m.await(t, serveOn(namespace, "worker-1", "worker-2", "worker-3"), "one Redis server of "+namespace+" in each zone")
	}

	m.lose(t, "worker-3", "cp-3")
	for namespace := range selections {
		m.await(t, serveOn(namespace, "worker-1", "worker-2"), "the two Redis servers of "+namespace+" in the zones left")
	}

	drain := []string{"drain", "worker-2", "--delete-emptydir-data", "--force", "--timeout=20s"}
	out, err := m.adminCommand(nil, append(drain, "--pod-selector="+selections["harbor"])...).CombinedOutput()
	require.Error(t, err, "a drain that would leave one Sentinel of Harbor's Redis:\n%s", out)
	assert.Contains(t, string(out), "disruption budget")
	assert.True(t, serveOn("harbor", "worker-1", "worker-2")(), "Harbor's two servers serve on")
	out, err = m.adminCommand(nil, append(drain, "--pod-selector="+selections["argocd"])...).CombinedOutput()
	require.NoError(t, err, "a drain of Argo CD's Redis server while another zone is lost:\n%s\n%s", out, m.logs())

	m.admin(t, nil, "uncordon", "worker-2")
	m.comeBack(t, "worker-3", "cp-3")
	for namespace := range selections {
		m.await(t, serveOn(namespace, "worker-1", "worker-2", "worker-3"), "one Redis server of "+namespace+" in each zone again")
	}
}

func TestAPIServer_TheInstanceOfALostNodeStartsOnAnotherNodeOfItsZone(t *testing.T) {
	m := startMeshNodes(t, "fsn1", "fsn1", "nbg1", "hel1")
	m.applyIstiod(t, "fsn1", "fsn1", "nbg1", "hel1")
	var on []string
	m.await(t, func() bool {
		on = slices.Sorted(maps.Values(servingOn(m.copies(t))))
		return len(on) == 3 && slices.Equal(on[1:], []string{"worker-3", "worker-4"})
	}, "one instance of istiod in each of three zones")
	other := map[string]string{"worker-1": "worker-2", "worker-2": "worker-1"}[on[0]]

	m.lose(t, on[0])

	m.waitServing(t, []string{other, "worker-3", "worker-4"}, "the lost node's instance starts on the zone's other worker")
}

// spreadNodes are the nodes that take pods, by whether the control plane's taint keeps the apps' pods off them.
type spreadNodes struct{ workers, controlPlane []string }

func (n spreadNodes) of(deployment string) []string {
	switch deployment {
	case "kubelet-serving-cert-approver":
		return n.controlPlane
	case "cilium-operator":
		return slices.Concat(n.workers, n.controlPlane)
	}
	return n.workers
}

// applySpread applies each manifest the release of a cluster with workers in workerZones spreads, and returns how many
// instances each Deployment under a disruption budget asks for.
func (m *meshNodes) applySpread(t *testing.T, workerZones ...string) map[string]int {
	t.Helper()
	built, err := components.HostingServed().KeepOffControlPlane()
	require.NoError(t, err)
	spread, err := built.ControllersAcrossZones(workerZones, nodeZones)
	require.NoError(t, err)
	spread, err = spread.IstiodAcrossNodes(workerZones)
	require.NoError(t, err)
	asked := map[string]int{}
	m.namespaces = map[string]string{}
	var docs []map[string]any
	for i, manifest := range spread.Served {
		if bytes.Equal(manifest.Bytes, built.Served[i].Bytes) {
			continue
		}
		rendered := testutil.Documents(t, manifest.Bytes)
		docs = append(docs, rendered...)
		for _, budget := range testutil.Kind(rendered, "PodDisruptionBudget") {
			name := testutil.Field(t, budget, "metadata", "name").(string)
			if slices.ContainsFunc(testutil.Kind(rendered, "StatefulSet"), func(doc map[string]any) bool {
				return testutil.Field(t, doc, "metadata", "name") == name
			}) {
				continue
			}
			m.namespaces[name] = testutil.Field(t, budget, "metadata", "namespace").(string)
			asked[name] = testutil.Field(t, testutil.Named(t, rendered, "Deployment", name), "spec", "replicas").(int)
		}
	}
	m.applyPods(t, docs)
	return asked
}

// byDeployment is the nodes of the serving pods that before does not hold, by their Deployment.
func byDeployment(serving, before map[string]string) map[string][]string {
	on := map[string][]string{}
	for pod, node := range serving {
		if _, old := before[pod]; old {
			continue
		}
		name := strings.Split(pod, "-")
		deployment := strings.Join(name[:len(name)-2], "-")
		on[deployment] = append(on[deployment], node)
	}
	return on
}

// waiting is how many pods no node may take.
func (m *meshNodes) waiting(t *testing.T) int {
	t.Helper()
	return len(slices.DeleteFunc(m.pods(t, "--all-namespaces"), func(c podCopy) bool { return c.node != "" || !c.unschedulable }))
}

// serveApart is whether each Deployment of asked serves, by the pods before does not hold, one instance in each zone of
// the nodes left to it and no more, but for Kyverno's admission controller, whose three share the zones of a cluster
// that has two.
func (m *meshNodes) serveApart(t *testing.T, asked map[string]int, nodes spreadNodes, before map[string]string) bool {
	t.Helper()
	on := byDeployment(servingOn(m.pods(t, "--all-namespaces")), before)
	for deployment, instances := range asked {
		free := len(zonesOf(nodes.of(deployment)))
		want := free
		if deployment == "kyverno-admission-controller" && asked["kyverno-background-controller"] < instances {
			want = instances
		}
		if len(on[deployment]) != want || len(zonesOf(on[deployment])) != free ||
			slices.ContainsFunc(on[deployment], func(node string) bool { return !slices.Contains(nodes.of(deployment), node) }) {
			return false
		}
	}
	return true
}

// zonesOf are the numbers the names of nodes end in, each once, since the number names a node's zone.
func zonesOf(nodes []string) []string {
	var zones []string
	for _, node := range nodes {
		zones = append(zones, node[strings.LastIndex(node, "-")+1:])
	}
	return slices.Compact(slices.Sorted(slices.Values(zones)))
}
