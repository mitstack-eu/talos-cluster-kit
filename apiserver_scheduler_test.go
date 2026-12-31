//go:build apiserver

// The scheduler the kit pins, on the configuration a cluster that runs CI jobs gives it, fills one server with jobs
// before it uses the next.
package talosclusterkit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// startScheduler runs the scheduler on the configuration Talos writes from a control-plane node's KubeSchedulerConfig.
func (s *apiServer) startScheduler(t *testing.T) {
	t.Helper()
	cluster := testutil.NewCluster(t)
	cluster.RunsCIJobs = true
	node, err := nodeconfig.Render(cluster, nodeconfig.Node{})
	require.NoError(t, err)
	docs := testutil.Kind(testutil.Documents(t, node), "KubeSchedulerConfig")
	require.Len(t, docs, 1, "the scheduler's documents of a control-plane node")
	config := testutil.Field(t, docs[0], "config").(map[string]any)
	config["apiVersion"], config["kind"] = "kubescheduler.config.k8s.io/v1", "KubeSchedulerConfiguration"
	config["clientConnection"] = map[string]any{"kubeconfig": "/keys/admin.kubeconfig"}
	config["leaderElection"] = map[string]any{"leaderElect": false}
	written, err := yaml.Marshal(config)
	require.NoError(t, err)
	writeFiles(t, s.keys, map[string][]byte{"scheduler.yaml": written})
	name := s.etcd + "-scheduler"
	t.Cleanup(func() {
		if t.Failed() {
			logs, _ := exec.Command("docker", "logs", "--tail", "40", name).CombinedOutput()
			t.Logf("the scheduler printed:\n%s", logs)
		}
		_ = exec.Command("docker", "rm", "-f", name).Run()
	})
	testutil.Docker(t, "run", "-d", "--name", name, "--network", "container:"+s.etcd, "-v", s.keys+":/keys:ro",
		"--entrypoint", "/usr/local/bin/kube-scheduler", testutil.Pull(t, talosImage(t, "registry.k8s.io/kube-scheduler")), "--config", "/keys/scheduler.yaml")
}

// server is a worker of the cluster and the jobs it already runs.
type server struct {
	name             string
	room             components.ServerRoom
	labels           map[string]string
	small, large     int
	holdsRunnerImage bool
}

var (
	steady = map[string]string{components.SteadyLabel: "cx53"}
	rented = map[string]string{components.BurstLabel: components.BurstValue}
	// dedicatedRoom holds more jobs than any Cloud server, so a few jobs leave it the emptiest of them by share.
	dedicatedRoom = components.ServerRoom{Name: "dedicated", MilliCPU: 63000, Memory: 250 << 30}
)

func (s server) node() map[string]any {
	labels := map[string]any{"kubernetes.io/hostname": s.name}
	for key, value := range s.labels {
		labels[key] = value
	}
	capacity := map[string]any{"cpu": strconv.FormatInt(s.room.MilliCPU, 10) + "m", "memory": strconv.FormatInt(s.room.Memory, 10), "pods": "110"}
	status := map[string]any{"capacity": capacity, "allocatable": capacity}
	if s.holdsRunnerImage {
		status["images"] = []any{map[string]any{"names": []any{runnerImageRef, dindImageRef}, "sizeBytes": 4 << 30}}
	}
	return map[string]any{"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": s.name, "labels": labels}, "status": status}
}

const (
	runnerImageRef = "ghcr.io/actions/actions-runner:2.338.2@sha256:6d0b2d80d80f143f77dcb676e50920100bbb547e39e883454d57f45ab8c31300"
	dindImageRef   = "docker.io/library/docker:29.10.0-dind@sha256:4bbc7223f81db790097c6dea42fb93e05b8fead4f0431fbe6ccaba6e8473201c"
)

// jobPod is a pod of the rendered scale set, on the server named or, with none, left to the scheduler.
func jobPod(t *testing.T, scaleSets []map[string]any, scaleSet, name, on string) map[string]any {
	t.Helper()
	template := testutil.Field(t, testutil.Named(t, scaleSets, "AutoscalingRunnerSet", scaleSet), "spec", "template")
	copied, err := json.Marshal(template)
	require.NoError(t, err)
	var pod map[string]any
	require.NoError(t, json.Unmarshal(copied, &pod))
	pod["apiVersion"], pod["kind"] = "v1", "Pod"
	metadata, spec := pod["metadata"].(map[string]any), pod["spec"].(map[string]any)
	metadata["name"], metadata["namespace"] = name, components.RunnersNamespace
	if on != "" {
		spec["nodeName"] = on
	}
	return pod
}

func (s *apiServer) create(t *testing.T, objects ...map[string]any) {
	t.Helper()
	var list bytes.Buffer
	require.NoError(t, json.NewEncoder(&list).Encode(map[string]any{"apiVersion": "v1", "kind": "List", "items": objects}))
	s.admin(t, list.Bytes(), "create", "-f", "-")
}

// placed is the server the scheduler gives pod.
func (s *apiServer) placed(t *testing.T, pod string) string {
	t.Helper()
	var on string
	require.Eventually(t, func() bool {
		on = string(s.admin(t, nil, "get", "pod", pod, "-n", components.RunnersNamespace, "-o", "jsonpath={.spec.nodeName}"))
		return on != ""
	}, time.Minute, time.Second, "the scheduler never placed %s", pod)
	return on
}

func TestAPIServer_TheSchedulerOfAClusterThatRunsCIJobsFillsTheDedicatedServerThenTheSteadyThenTheRentedAndEachBeforeTheNext(t *testing.T) {
	room := testutil.RunnerRoom(4, testutil.CX53Room)
	set, err := components.Default().WithRunners(components.RunnerInputs{Organization: "acme-org", Group: "mitstack-shared", ScaleSet: "ci",
		RunnerImage: runnerImageRef, DindImage: dindImageRef, Room: room, LeaseResource: "runner-token"}, testutil.ToolsImage)
	require.NoError(t, err)
	scaleSets := testutil.Documents(t, testutil.Manifest(t, components.RunnerScaleSetName, set.Inline).Bytes)
	api := startAPIServer(t, "--disable-admission-plugins=TaintNodesByCondition") // no node controller lifts the taint it gives a new node
	api.create(t, map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": components.RunnersNamespace}},
		map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "app-shop"}})
	for _, account := range testutil.Kind(scaleSets, "ServiceAccount") {
		api.admin(t, nil, "create", "serviceaccount", testutil.Field(t, account, "metadata", "name").(string), "-n", components.RunnersNamespace)
	}
	api.startScheduler(t)

	for _, tc := range []struct {
		name     string
		servers  []server
		scaleSet string
		want     string
	}{
		{"an empty dedicated server goes before Cloud servers that already run jobs", []server{
			{name: "dedicated", room: dedicatedRoom},
			{name: "steady", room: testutil.CX53Room, labels: steady, small: 2},
			{name: "rented", room: testutil.CX53Room, labels: rented, small: 3}}, "ci", "dedicated"},
		{"an empty steady server goes before a rented one that already runs jobs", []server{
			{name: "steady", room: testutil.CX53Room, labels: steady},
			{name: "rented", room: testutil.CX53Room, labels: rented, small: 3}}, "ci", "steady"},
		{"the fullest rented server with room goes before the others", []server{
			{name: "one-job", room: testutil.CX53Room, labels: rented, small: 1},
			{name: "three-jobs", room: testutil.CX53Room, labels: rented, small: 3},
			{name: "two-jobs", room: testutil.CX53Room, labels: rented, small: 2},
			{name: "empty", room: testutil.CX53Room, labels: rented, holdsRunnerImage: true}}, "ci", "three-jobs"},
		{"a large server running one job goes before an empty small one the job would fill and whose images it needs", []server{
			{name: "one-of-four", room: testutil.CX53Room, labels: rented, small: 1},
			{name: "empty-small", room: testutil.CPX32Room, labels: rented, holdsRunnerImage: true}}, "ci", "one-of-four"},
		{"an empty server takes the job once no other has the room it requests", []server{
			{name: "full", room: testutil.CX53Room, labels: rented, small: 4},
			{name: "too-full", room: testutil.CX53Room, labels: rented, small: 2, large: 1},
			{name: "empty", room: testutil.CX53Room, labels: rented}}, "ci", "empty"},
		{"a large job goes to the running server that still holds it", []server{
			{name: "three-small", room: testutil.CX53Room, labels: rented, small: 3},
			{name: "one-large", room: testutil.CX53Room, labels: rented, large: 1},
			{name: "empty", room: testutil.CX53Room, labels: rented}}, "ci-large", "one-large"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var nodes, running []map[string]any
			for _, s := range tc.servers {
				nodes = append(nodes, s.node())
				for i := range s.small {
					running = append(running, jobPod(t, scaleSets, "ci", fmt.Sprintf("%s-small-%d", s.name, i), s.name))
				}
				for i := range s.large {
					running = append(running, jobPod(t, scaleSets, "ci-large", fmt.Sprintf("%s-large-%d", s.name, i), s.name))
				}
			}
			t.Cleanup(func() {
				api.admin(t, nil, "delete", "pods", "--all", "-n", components.RunnersNamespace, "--force", "--grace-period=0")
				api.admin(t, nil, "delete", "nodes", "--all")
			})
			api.create(t, append(nodes, running...)...)

			api.create(t, jobPod(t, scaleSets, tc.scaleSet, "new-job", ""))

			assert.Equal(t, tc.want, api.placed(t, "new-job"), "the server the new job runs on")
		})
	}
}
