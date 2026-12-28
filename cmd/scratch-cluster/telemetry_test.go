// A run with -telemetry judges which node's lines and metrics reached the stand-in, and how each node sends them.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	newAgent   = "OpenTelemetry Collector Contrib/0.167.0 (linux/amd64)"
	newVersion = "0.167.0"
)

var copyStart = time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)

// movedNode is a node that reads its own files: its copy started at copyStart and its etcd file was written since.
func movedNode() telemetryNode {
	return telemetryNode{name: "cp-1", address: "10.0.0.2", boot: "boot-1", forwards: "no", copyStart: copyStart, copyVersion: newVersion,
		files: []logFile{{service: "etcd", written: copyStart.Add(time.Minute), readable: true}}}
}

func talosArrival(agent, service string, records int) arrival {
	return arrival{arrivalSource: arrivalSource{Sender: agent, Kind: talosLines, Node: "cp-1", Name: service},
		Records: records, OwnTime: records, Levelled: records, Last: copyStart.Add(2 * time.Minute)}
}

// movedReading is a reading the node-copy step passes.
func movedReading() telemetryReading {
	n := movedNode()
	n.arrivals = []arrival{
		talosArrival(newAgent, "etcd", 7),
		{arrivalSource: arrivalSource{Sender: newAgent, Kind: containerLines, Name: "argocd/server-0"}, Records: 5, Last: copyStart.Add(time.Minute)},
		{arrivalSource: arrivalSource{Sender: newAgent, Kind: kubeletMetrics, Node: "cp-1"}, Records: 9, Last: copyStart.Add(time.Minute)},
	}
	return telemetryReading{nodes: []telemetryNode{n}, podNodes: map[string]string{"argocd/server-0": "cp-1"},
		savedBoots: map[string]string{"cp-1": "boot-1"}, arrivals: n.arrivals}
}

func TestJudgeNodeCopyStep_PassesAndSaysWhatEachNodeSent(t *testing.T) {
	lines, err := judgeNodeCopyStep(movedReading())

	require.NoError(t, err)
	assert.Equal(t, []string{
		`the sender "` + newAgent + `" pushed 21 records, the last at 09:02:00.000`,
		"node cp-1: host copy no, machine.logging no, boot id boot-1, the same as before the upgrade",
		"node cp-1, service etcd: 7 records, 7 with their own time, 0 with no usable time, 7 with a level",
		"node cp-1, container logs: 5 records",
		"node cp-1, kubelet metrics: 9 points",
	}, lines)
}

func TestJudgeNodeCopyStep_FailsNamingWhatDidNotMove(t *testing.T) {
	for name, c := range map[string]struct {
		change func(r *telemetryReading)
		want   string
	}{
		"a host copy pod is left":              {func(r *telemetryReading) { r.nodes[0].hostCopy = true }, "node cp-1 still runs a host copy"},
		"a Collector is on the node's network": {func(r *telemetryReading) { r.nodes[0].hostNetworkPods = []string{"kube-system/collector-x"} }, "kube-system/collector-x is on the network of node cp-1"},
		"the node still sends its lines":       {func(r *telemetryReading) { r.nodes[0].forwards = "yes" }, "machine.logging is still set on node cp-1"},
		"machine.logging was not read":         {func(r *telemetryReading) { r.nodes[0].forwards = "" }, "machine.logging of node cp-1 was not read"},
		"no node copy is ready":                {func(r *telemetryReading) { r.nodes[0].copyStart = time.Time{} }, "node cp-1 runs no ready node copy"},
		"the node rebooted":                    {func(r *telemetryReading) { r.savedBoots["cp-1"] = "boot-0" }, "node cp-1 rebooted: its boot id was boot-0 and is boot-1"},
		"a node of the earlier run is gone":    {func(r *telemetryReading) { r.savedBoots["cp-9"] = "boot-9" }, "node cp-9 of the earlier run is gone"},
		"a written file sent no record": {func(r *telemetryReading) {
			r.nodes[0].files = append(r.nodes[0].files, logFile{service: "kubelet", written: copyStart.Add(-time.Minute), readable: true})
		}, "node cp-1 sent no record of kubelet, whose file was written at 08:59:00.000"},
		"a file written just inside what the copy reads back": {func(r *telemetryReading) {
			r.nodes[0].files = append(r.nodes[0].files, logFile{service: "kubelet", written: copyStart.Add(-57 * time.Minute), readable: true})
		}, "node cp-1 sent no record of kubelet"},
		"a file the copy cannot open": {func(r *telemetryReading) {
			r.nodes[0].files = append(r.nodes[0].files, logFile{service: "auditd", written: copyStart.Add(-5 * time.Hour)})
		}, "the node copy's user cannot open the file of auditd on node cp-1"},
		"no file was read":                    {func(r *telemetryReading) { r.nodes[0].files = nil }, "the probe listed no Talos file on node cp-1"},
		"a record with no usable time":        {func(r *telemetryReading) { r.nodes[0].arrivals[0].NoTime = 2 }, "2 records of etcd from node cp-1 name no usable time"},
		"no record's own time was read":       {func(r *telemetryReading) { r.nodes[0].arrivals[0].OwnTime = 0 }, "no record of etcd from node cp-1 carries its own time"},
		"nothing came since the run started":  {func(r *telemetryReading) { r.started = copyStart.Add(time.Hour) }, "no kubelet metric arrived from node cp-1 since the run started"},
		"etcd's records name no level":        {func(r *telemetryReading) { r.nodes[0].arrivals[0].Levelled = 0 }, "no record of etcd from node cp-1 names a level"},
		"only the old Collector sent records": {func(r *telemetryReading) { r.nodes[0].arrivals[0].Sender = collectorAgent }, "node cp-1 sent no record of etcd"},
		"no container line":                   {func(r *telemetryReading) { r.nodes[0].arrivals[1].Records = 0 }, "no container log line arrived from node cp-1"},
		"no kubelet metric":                   {func(r *telemetryReading) { r.nodes[0].arrivals[2].Records = 0 }, "no kubelet metric arrived from node cp-1"},
		"no Talos line, though each file is old": {func(r *telemetryReading) {
			r.nodes[0].arrivals, r.nodes[0].files[0].written = r.nodes[0].arrivals[1:], copyStart.Add(-5*time.Hour)
		}, "no Talos line arrived from node cp-1"},
	} {
		t.Run(name, func(t *testing.T) {
			r := movedReading()
			c.change(&r)

			_, err := judgeNodeCopyStep(r)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func TestJudgeNodeCopyStep_PassesWhatItOnlyPrints(t *testing.T) {
	for name, c := range map[string]struct {
		change func(r *telemetryReading)
		want   string
	}{
		"a file not written within the hour": {func(r *telemetryReading) {
			r.nodes[0].files = append(r.nodes[0].files, logFile{service: "dashboard", written: copyStart.Add(-59 * time.Minute), readable: true})
		}, "node cp-1, service dashboard: 0 records, its file last written at 08:01:00.000, too long before the copy started for it to read"},
		"a service whose lines name no time of their own": {func(r *telemetryReading) {
			untimed := talosArrival(newAgent, "dashboard", 3)
			untimed.OwnTime = 0
			r.nodes[0].arrivals = append(r.nodes[0].arrivals, untimed)
		}, "node cp-1, service dashboard: 3 records, 0 with their own time, 0 with no usable time, 3 with a level"},
		"the kubelet's records name no level": {func(r *telemetryReading) {
			silent := talosArrival(newAgent, "kubelet", 3)
			silent.Levelled = 0
			r.nodes[0].arrivals = append(r.nodes[0].arrivals, silent)
		}, "node cp-1, service kubelet: 3 records, 3 with their own time, 0 with no usable time, 0 with a level"},
		"a node the earlier run did not have": {func(r *telemetryReading) {
			r.savedBoots = map[string]string{"cp-2": "boot-2"}
			r.nodes = append(r.nodes, secondNode(r))
		}, "node cp-1: host copy no, machine.logging no, boot id boot-1, a node the earlier run did not have"},
		"no boot id saved": {func(r *telemetryReading) { r.savedBoots = map[string]string{} },
			"node cp-1: host copy no, machine.logging no, boot id boot-1, a reboot not checked since no earlier run saved the boot ids"},
	} {
		t.Run(name, func(t *testing.T) {
			r := movedReading()
			c.change(&r)

			lines, err := judgeNodeCopyStep(r)

			require.NoError(t, err)
			assert.Contains(t, lines, c.want)
		})
	}
}

// secondNode is cp-2 with what it sent, its pod added to r.
func secondNode(r *telemetryReading) telemetryNode {
	n := movedNode()
	n.name, n.boot = "cp-2", "boot-2"
	for _, a := range r.nodes[0].arrivals {
		if a.Kind == containerLines {
			a.Name = "argocd/server-1"
		} else {
			a.Node = "cp-2"
		}
		n.arrivals = append(n.arrivals, a)
	}
	r.podNodes["argocd/server-1"] = "cp-2"
	return n
}

func TestJudgeHostCopyStep_PrintsTheNodesAsTheyAreAndFailsOnlyWhereNothingArrives(t *testing.T) {
	r := movedReading()
	r.savedBoots = nil
	r.nodes[0].hostCopy, r.nodes[0].hostStart, r.nodes[0].forwards, r.nodes[0].files = true, copyStart, "yes", nil
	r.nodes[0].arrivals[0].NoTime, r.nodes[0].arrivals[0].Levelled = 1, 0

	lines, err := judgeHostCopyStep(r)
	r.nodes[0].arrivals = nil
	_, silent := judgeHostCopyStep(r)

	require.NoError(t, err)
	assert.Contains(t, lines, "node cp-1: host copy yes, machine.logging yes, boot id boot-1")
	assert.Contains(t, lines, "node cp-1, service etcd: 7 records, 7 with their own time, 1 with no usable time, 0 with a level")
	require.Error(t, silent)
	assert.Contains(t, silent.Error(), "no Talos line arrived from node cp-1")
	assert.Contains(t, silent.Error(), "no container log line arrived from node cp-1")
	assert.Contains(t, silent.Error(), "no kubelet metric arrived from node cp-1")
}

// clusterSent is what the cluster copy sent of kind.
func clusterSent(kind string, records int) arrival {
	return arrival{arrivalSource: arrivalSource{Sender: newAgent, Kind: kind}, Records: records, Last: copyStart.Add(time.Minute)}
}

func TestTelemetryCheckJudge_PrintsWhatTheClusterCopySentAndFailsWhereNothingOfItArrivedOnEitherKit(t *testing.T) {
	for name, c := range map[string]struct {
		sent       []arrival
		line, want string
	}{
		"events and metrics": {sent: []arrival{clusterSent(clusterEvents, 2), clusterSent(clusterMetrics, 6)}, line: "cluster copy: 2 events, 6 cluster metric points"},
		"metrics alone":      {sent: []arrival{clusterSent(clusterMetrics, 6)}, line: "cluster copy: 0 events, 6 cluster metric points"},
		"events alone":       {sent: []arrival{clusterSent(clusterEvents, 2)}, line: "cluster copy: 2 events, 0 cluster metric points"},
		"the nodes' records alone": {sent: movedReading().arrivals, line: "cluster copy: 0 events, 0 cluster metric points",
			want: "no event and no cluster metric arrived from the cluster copy"},
	} {
		for kit, rendered := range map[string]map[string]collectorCopy{"with the host copy": {hostCopyName: {}}, "without it": {}} {
			t.Run(name+" "+kit, func(t *testing.T) {
				r := movedReading()
				r.nodes[0].hostStart, r.nodes[0].clusterStart, r.clusterArrivals = copyStart, copyStart, c.sent

				lines, err := telemetryCheck{rendered: rendered}.judge(r)

				assert.Contains(t, lines, "node cp-1, kubelet metrics: 9 points")
				assert.Contains(t, lines, c.line)
				if c.want == "" {
					assert.NoError(t, err)
				} else {
					assert.EqualError(t, err, c.want)
				}
			})
		}
	}
}

// copyManifest is a workload of kind named name whose pods run image with the configuration hash config.
func copyManifest(kind, name, image, config string) components.Manifest {
	return components.Manifest{Name: "telemetry", Bytes: fmt.Appendf(nil, `kind: ConfigMap
metadata: {name: %s}
---
kind: %s
metadata: {name: %s}
spec: {template: {metadata: {annotations: {mitstack.dev/config-sha256: %q}}, spec: {containers: [{image: %q}]}}}
`, name, kind, name, config, image)}
}

func TestRenderedCopies_TellsEachCopysPodsByTheirImageAndConfiguration(t *testing.T) {
	copies, err := renderedCopies([]components.Manifest{copyManifest("DaemonSet", "mitstack-telemetry-node", "collector:1", "aa"),
		copyManifest("DaemonSet", "mitstack-telemetry-host", "collector:1", "bb"), copyManifest("DaemonSet", "mitstack-telemetry-cluster", "collector:1", "cc")})

	require.NoError(t, err)
	assert.Equal(t, map[string]collectorCopy{"mitstack-telemetry-node": {image: "collector:1", config: "aa"},
		"mitstack-telemetry-host": {image: "collector:1", config: "bb"}, "mitstack-telemetry-cluster": {image: "collector:1", config: "cc"}}, copies)
}

func TestRenderedCopies_RefusesAKitWhoseCopyItCannotTellFromAnEarlierOne(t *testing.T) {
	for unhashed, configs := range map[string][2]string{"mitstack-telemetry-node": {"", "cc"}, "mitstack-telemetry-cluster": {"aa", ""}} {
		_, err := renderedCopies([]components.Manifest{copyManifest("DaemonSet", "mitstack-telemetry-node", "collector:1", configs[0]),
			copyManifest("DaemonSet", "mitstack-telemetry-cluster", "collector:1", configs[1])})

		assert.ErrorContains(t, err, unhashed+" with the annotation mitstack.dev/config-sha256")
	}
}

func TestNewTelemetryCheck_LooksForTheVeryPodsTheRunsClusterIsGiven(t *testing.T) {
	in := scratchInputs(false)
	in.telemetry, in.platform = true, "https://198.51.100.20"
	d := scratchRequest(in, []byte("recipient"), nil, testIngress)
	plane, err := robotcluster.New(scratchConfig(in, testToolsImage)).PlaneFor(nil, d)
	require.NoError(t, err)
	store := d.Bindings["scaleway.cockpit"]
	plane.Telemetry = components.TelemetryExport{Resource: "scaleway.cockpit", MetricsEndpoint: store["otlpMetricsEndpoint"],
		LogsEndpoint: store["otlpLogsEndpoint"], TokenHeader: store["otlpTokenHeader"]}
	plane.Hosting = &controlplane.Hosting{Repository: "scratch-owner/mit7286-cluster", GuardOnlyLabel: "guard", GuardOnlyValue: "only"}
	ca, err := gateway.NewCA(time.Now(), time.Hour, []netip.Addr{netip.MustParseAddr("10.0.1.2")})
	require.NoError(t, err)
	plane.GatewayCA = &ca
	release, err := plane.Release(controlplane.State{LoadBalancers: map[controlplane.Role][]controlplane.LoadBalancer{
		controlplane.RoleIngress: {{Location: controlplane.GatewayLocation, AssignedPublicIPv4: testIngress.address.String()}}}})
	require.NoError(t, err)
	given, err := renderedCopies(release.Components)
	require.NoError(t, err)

	check, err := newTelemetryCheck(in, nil)

	require.NoError(t, err)
	require.Contains(t, check.rendered, "mitstack-telemetry-node")
	require.Contains(t, check.rendered, "mitstack-telemetry-cluster")
	for name, rendered := range check.rendered {
		assert.Equal(t, given[name], rendered, "the pods of %s", name)
	}
}

func TestCheckTelemetry_AsksTheClusterOnlyUnderItsFlag(t *testing.T) {
	stopped, stop := context.WithCancel(context.Background())
	stop()
	in := scratchInputs(false)
	in.platform = "https://198.51.100.20"
	cluster := &access{kube: http.DefaultClient, base: "http://127.0.0.1:0"}

	assert.NoError(t, checkTelemetry(stopped, in, cluster))

	in.telemetry = true
	assert.ErrorContains(t, checkTelemetry(stopped, in, cluster), "leasing the Collector's push token")
}

// runScript runs script in bash with a talosctl that answers with answer, and returns what it printed.
func runScript(t *testing.T, script, answer string) string {
	t.Helper()
	stubs, config := t.TempDir(), filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(filepath.Join(stubs, "talosctl"), []byte("#!/bin/bash\n"+answer+"\n"), 0o700))
	require.NoError(t, os.WriteFile(config, []byte("context: x\n"), 0o400))
	cmd := exec.Command("bash", "-c", script)
	cmd.Env = append(os.Environ(), "PATH="+stubs+":"+os.Getenv("PATH"), "TALOSCONFIG="+config, "TMPDIR="+t.TempDir())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "the script ran; it printed:\n%s", out)
	return string(out)
}

func TestForwardingScript_SaysYesOrNoForEachNodeAndPrintsNothingOfItsConfiguration(t *testing.T) {
	nodes := []telemetryNode{{name: "sends", address: "10.0.0.2", controlPlane: true}, {name: "reads", address: "10.0.0.3"}, {name: "dark", address: "10.0.0.4"}}
	answer := `case "$*" in
"config endpoint 10.0.0.2") ;;
*"-n 10.0.0.2 get machineconfig"*) printf 'version: v1alpha1\nmachine:\n    token: top-secret\n    logging:\n        destinations: []\ncluster:\n    id: x\n' ;;
*"-n 10.0.0.3 get machineconfig"*) printf 'version: v1alpha1\nmachine:\n    token: top-secret\n    files:\n        logging: a nested key\ncluster:\n    logging: another block\n---\nkind: X\n' ;;
*) echo "rpc error: denied" >&2; exit 1 ;;
esac`

	out := runScript(t, forwardingScript(nodes), answer)

	assert.Equal(t, "logging sends yes\nlogging reads no\nunread dark rpc error: denied\n", out)
}

func TestParseForwarding_ReadsEachNodesAnswerAndNamesOneItCouldNotRead(t *testing.T) {
	got, err := parseForwarding("logging cp-1 yes\nlogging cp-2 no\nunread cp-3 rpc error: denied\n")

	assert.Equal(t, map[string]string{"cp-1": "yes", "cp-2": "no"}, got)
	assert.ErrorContains(t, err, "cp-3 rpc error: denied")
}

func TestFileProbeScript_ListsEachServicesFileThatHoldsALineAndNeverTheLine(t *testing.T) {
	dir := t.TempDir()
	written := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	for name, content := range map[string]string{"etcd.log": secretLine, "etcd.log.1": secretLine, "cri.log": secretLine, "empty.log": "",
		"kubelet.log": "", "kubelet.log.1": secretLine} {
		file, at := filepath.Join(dir, name), written
		if name == "etcd.log.1" {
			at = written.Add(-time.Hour)
		}
		require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
		require.NoError(t, os.Chtimes(file, at, at))
	}
	require.NoError(t, os.Chmod(filepath.Join(dir, "cri.log"), 0))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "pods.log"), 0o700))

	out, err := exec.Command("bash", "-c", fileProbeScript(dir)).CombinedOutput()
	require.NoError(t, err, "the script printed:\n%s", out)
	files, err := parseFiles(string(out))

	require.NoError(t, err)
	assert.NotContains(t, string(out), secretLine)
	assert.Equal(t, []logFile{{service: "cri", written: written}, {service: "etcd", written: written, readable: true},
		{service: "kubelet", written: written, readable: true}}, files,
		"each service once, at the later time of its current and its rotated file, readable where the probe opened both; an empty file and a directory are none")
}

func TestParseFiles_RefusesAProbeThatListedNoFile(t *testing.T) {
	_, err := parseFiles("bash: stat: command not found\n")

	assert.ErrorContains(t, err, "stat: command not found")
}

type telemetryJob struct {
	Spec struct {
		Template struct {
			Metadata struct {
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
			Spec struct {
				NodeName        string              `json:"nodeName"`
				NodeSelector    map[string]string   `json:"nodeSelector"`
				Tolerations     []map[string]string `json:"tolerations"`
				SecurityContext struct {
					RunAsUser          int   `json:"runAsUser"`
					RunAsGroup         int   `json:"runAsGroup"`
					SupplementalGroups []int `json:"supplementalGroups"`
				} `json:"securityContext"`
				Containers []struct {
					VolumeMounts []struct {
						Name      string `json:"name"`
						MountPath string `json:"mountPath"`
						ReadOnly  bool   `json:"readOnly"`
					} `json:"volumeMounts"`
				} `json:"containers"`
				Volumes []struct {
					Name     string `json:"name"`
					HostPath struct {
						Path string `json:"path"`
					} `json:"hostPath"`
					Secret struct {
						SecretName string `json:"secretName"`
					} `json:"secret"`
					EmptyDir struct {
						Medium string `json:"medium"`
					} `json:"emptyDir"`
				} `json:"volumes"`
			} `json:"spec"`
		} `json:"template"`
	} `json:"spec"`
}

func TestFileProbeJob_OpensTheFilesOnItsNodeWithTheNodeCopysUserAndGroups(t *testing.T) {
	built := fileProbeJob(inputs{label: "mit7286", toolsImage: testToolsImage}, "cp-1")

	assertRestricted(t, asJSON[probeJob](t, built).Spec.Template.Spec.Containers[0])
	pod := asJSON[telemetryJob](t, built).Spec.Template.Spec
	assert.Equal(t, "cp-1", pod.NodeName)
	assert.Equal(t, []map[string]string{{"operator": "Exists"}}, pod.Tolerations, "a probe runs on a node whatever taint it holds")
	assert.Equal(t, 10001, pod.SecurityContext.RunAsUser)
	assert.Equal(t, 10001, pod.SecurityContext.RunAsGroup)
	assert.Equal(t, []int{0}, pod.SecurityContext.SupplementalGroups)
	require.Len(t, pod.Volumes, 1)
	assert.Equal(t, "/var/log", pod.Volumes[0].HostPath.Path)
	require.Len(t, pod.Containers[0].VolumeMounts, 1)
	assert.True(t, pod.Containers[0].VolumeMounts[0].ReadOnly, "the probe writes nothing on the node")
}

func TestForwardingJob_ReadsWithTheRunsOwnTalosIdentityFromAControlPlaneNodeAndKeepsItOffTheDisk(t *testing.T) {
	built := forwardingJob(inputs{label: "mit7286", toolsImage: testToolsImage}, nil)

	assertRestricted(t, asJSON[probeJob](t, built).Spec.Template.Spec.Containers[0])
	job := asJSON[telemetryJob](t, built).Spec.Template
	assert.NotEmpty(t, job.Metadata.Labels[appLabel], "the label the kit's app-label policy asks of a pod")
	assert.Contains(t, job.Spec.NodeSelector, "node-role.kubernetes.io/control-plane", "only a control-plane node reaches every node's Talos API")
	require.Len(t, job.Spec.Volumes, 2)
	assert.Equal(t, forwardingIdentity, job.Spec.Volumes[0].Secret.SecretName, "the talosconfig Talos writes for the run's identity")
	assert.Equal(t, "Memory", job.Spec.Volumes[1].EmptyDir.Medium)
}

// fakeTelemetryCluster answers the API calls of one telemetry check on a cluster of one node, and records what it was asked.
type fakeTelemetryCluster struct {
	mu        sync.Mutex
	asked     []string
	jobs      []string
	hostCopy  bool
	logging   string
	token     string
	failJobs  bool
	etcdMtime time.Time
	onJob     func()
	// nodesUnread fails each read of the nodes.
	nodesUnread bool
	// identityCutShort makes the Talos identity but answers its creation with an error.
	identityCutShort bool
	// earlier is what the stand-in took before the node's copies started.
	earlier []arrival
	// silent is whether nothing arrived since they did.
	silent bool
	// unready is whether no Collector pod is ready.
	unready bool
	// notRolled is whether the Collector's pods are still those of an earlier kit.
	notRolled bool
	// clusterCopyNotRolled is whether the cluster copy's pod alone is.
	clusterCopyNotRolled bool
	// clusterCopySilent is whether the cluster copy alone sent nothing since it started.
	clusterCopySilent bool
}

const fakeCollector = "docker.io/otel/opentelemetry-collector-contrib:0.163.1@sha256:1175"

func (f *fakeTelemetryCluster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, r.Method+" "+r.URL.Path)
	ready := map[bool]string{false: "True", true: "False"}[f.unready]
	pod := func(namespace, name, app string, hostNetwork bool, image string, started time.Time) string {
		config := "rendered"
		if f.notRolled || f.clusterCopyNotRolled && app == "mitstack-telemetry-cluster" {
			config = "earlier"
		}
		return fmt.Sprintf(`{"metadata":{"namespace":%q,"name":%q,"labels":{"app.kubernetes.io/name":%q},"annotations":{"mitstack.dev/config-sha256":%q}},
"spec":{"nodeName":"cp-1","hostNetwork":%t,"containers":[{"image":%q}]},
"status":{"conditions":[{"type":"Ready","status":%q}],"containerStatuses":[{"state":{"running":{"startedAt":%q}}}]}}`,
			namespace, name, app, config, hostNetwork, image, ready, started.Format(time.RFC3339))
	}
	const image = fakeCollector
	switch path := r.URL.Path; {
	case f.identityCutShort && r.Method == http.MethodPatch:
		w.WriteHeader(http.StatusGatewayTimeout)
	case path == "/api/v1/nodes":
		if f.nodesUnread {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		fmt.Fprint(w, `{"items":[{"metadata":{"name":"cp-1","labels":{"node-role.kubernetes.io/control-plane":""}},"status":{"nodeInfo":{"bootID":"boot-1"},"addresses":[{"type":"Hostname","address":"cp-1"},{"type":"InternalIP","address":"10.0.0.2"}]}}]}`)
	case path == "/api/v1/pods":
		pods := []string{pod("kube-system", "mitstack-telemetry-node-a", "mitstack-telemetry-node", false, image, copyStart),
			pod("kube-system", "mitstack-telemetry-node-on-its-way-out", "mitstack-telemetry-node", false, image, copyStart.Add(-time.Hour)),
			pod("mitstack-telemetry", "mitstack-telemetry-cluster-a", "mitstack-telemetry-cluster", false, image, copyStart),
			pod("argocd", "server-0", "argocd-server", false, "argocd:1", copyStart)}
		if f.hostCopy {
			pods = append(pods, pod("kube-system", "mitstack-telemetry-host-a", "mitstack-telemetry-host", true, image, copyStart))
		}
		fmt.Fprintf(w, `{"items":[%s]}`, strings.Join(pods, ","))
	case path == "/api/v1/namespaces/kube-system/secrets/mitstack-telemetry-token":
		fmt.Fprintf(w, `{"data":{"token":%q}}`, f.token)
	case path == "/apis/batch/v1/namespaces/mitstack-node/cronjobs/mitstack-telemetry-lease":
		fmt.Fprint(w, `{"spec":{"jobTemplate":{"spec":{"template":{"spec":{"serviceAccountName":"mitstack-telemetry-lease"}}}}}}`)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/jobs"):
		var job struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		}
		_ = json.NewDecoder(r.Body).Decode(&job)
		f.jobs = append(f.jobs, job.Metadata.Name)
		if f.onJob != nil {
			f.onJob()
		}
		if !f.failJobs && strings.HasPrefix(job.Metadata.Name, "telemetry-lease-") {
			f.token = "bGVhc2Vk"
		}
	case strings.HasSuffix(path, "/jobs"):
		end := "Complete"
		if f.failJobs {
			end = "Failed"
		}
		fmt.Fprintf(w, `{"object":{"status":{"conditions":[{"type":%q,"status":"True"}]}}}`, end)
	case strings.HasSuffix(path, "/pods"):
		fmt.Fprint(w, `{"items":[{"metadata":{"name":"probe-pod"}}]}`)
	case strings.HasSuffix(path, "/pods/probe-pod/log"):
		if strings.HasPrefix(f.jobs[len(f.jobs)-1], "telemetry-files-") {
			fmt.Fprintf(w, "file etcd %d 10 yes\n", f.etcdMtime.Unix())
			return
		}
		fmt.Fprintf(w, "logging cp-1 %s\n", f.logging)
	}
}

// telemetryCheckOn is the check of cluster against a stand-in that already took what the node cp-1 sent.
func telemetryCheckOn(t *testing.T, cluster *fakeTelemetryCluster, hostCopyRendered bool) telemetryCheck {
	t.Helper()
	api := httptest.NewServer(cluster)
	t.Cleanup(api.Close)
	sink := newLoggedStandIn()
	sink.run = netip.MustParseAddr("127.0.0.1")
	arrivals := cluster.earlier
	if !cluster.silent {
		arrivals = append(movedReading().arrivals, arrivals...)
	}
	if !cluster.silent && !cluster.clusterCopySilent {
		arrivals = append(arrivals, clusterSent(clusterMetrics, 6))
	}
	for i := range arrivals {
		arrivals[i].Sender = collectorAgent
	}
	sink.serveTelemetry(pushTokenForTest, nil, nil)
	sink.addArrivals(arrivals)
	platform := httptest.NewServer(sink)
	t.Cleanup(platform.Close)
	rendered := map[string]collectorCopy{nodeCopyName: {image: fakeCollector, config: "rendered"}}
	rendered[clusterCopyName] = rendered[nodeCopyName]
	if hostCopyRendered {
		rendered[hostCopyName] = rendered[nodeCopyName]
	}
	return telemetryCheck{in: inputs{label: "mit7286", toolsImage: testToolsImage, platform: platform.URL}, api: &access{kube: api.Client(), base: api.URL},
		client: platform.Client(), rendered: rendered, bootFile: filepath.Join(t.TempDir(), "boot-ids.json"),
		every: time.Millisecond, within: 50 * time.Millisecond}
}

func TestTelemetryCheck_LeasesTheTokenReadsTheClusterAndSavesTheBootIDsWhereTheKitKeepsTheHostCopy(t *testing.T) {
	cluster := &fakeTelemetryCluster{hostCopy: true, logging: "yes"}
	check := telemetryCheckOn(t, cluster, true)

	err := check.run(context.Background())

	require.NoError(t, err)
	require.Len(t, cluster.jobs, 2, "the lease and the machine.logging Job, and no file probe")
	assert.True(t, strings.HasPrefix(cluster.jobs[0], "telemetry-lease-mit7286-"), cluster.jobs[0])
	saved, err := readJSON[map[string]string](check.bootFile)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"cp-1": "boot-1"}, saved)
	assert.Contains(t, cluster.asked, "DELETE /apis/talos.dev/v1alpha1/namespaces/mitstack-node/serviceaccounts/"+forwardingIdentity,
		"the run's Talos identity goes once its Job ended")
}

func TestTelemetryCheck_JudgesTheMoveAgainstTheSavedBootIDsWhereTheKitDroppedTheHostCopy(t *testing.T) {
	for name, c := range map[string]struct {
		cluster *fakeTelemetryCluster
		saved   string
		want    string
	}{
		"every node moved":         {cluster: &fakeTelemetryCluster{logging: "no"}, saved: "boot-1"},
		"the host copy never went": {cluster: &fakeTelemetryCluster{logging: "no", hostCopy: true}, saved: "boot-1", want: "node cp-1 still runs a host copy"},
		"the node rebooted":        {cluster: &fakeTelemetryCluster{logging: "no"}, saved: "boot-0", want: "node cp-1 rebooted"},
		"the node still sends":     {cluster: &fakeTelemetryCluster{logging: "yes"}, saved: "boot-1", want: "machine.logging is still set on node cp-1"},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := c.cluster
			cluster.token, cluster.etcdMtime = "bGVhc2Vk", copyStart
			check := telemetryCheckOn(t, cluster, false)
			require.NoError(t, writeJSON(check.bootFile, map[string]string{"cp-1": c.saved}))

			err := check.run(context.Background())

			require.Len(t, cluster.jobs, 2, "the machine.logging Job and the node's file probe, and no lease beside the token the cluster holds")
			if c.want == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, c.want)
			}
			saved, readErr := readJSON[map[string]string](check.bootFile)
			require.NoError(t, readErr)
			assert.Equal(t, c.saved, saved["cp-1"], "the ids of the earlier run stay for a rerun")
		})
	}
}

// earlierCopy is what a copy of the same release sent of etcd until a second before the copy that runs now started.
func earlierCopy(noTime int) []arrival {
	sent := talosArrival(collectorAgent, "etcd", 50)
	sent.NoTime, sent.Last = noTime, copyStart.Add(-time.Second)
	return []arrival{sent}
}

func TestTelemetryCheck_CountsNothingAnEarlierCopyOfTheSameReleaseSent(t *testing.T) {
	for name, c := range map[string]struct {
		cluster  *fakeTelemetryCluster
		hostCopy bool
		want     string
	}{
		"its bad records fail no new copy":       {cluster: &fakeTelemetryCluster{logging: "no", earlier: earlierCopy(50)}},
		"its good records pass no silent copy":   {cluster: &fakeTelemetryCluster{logging: "no", earlier: earlierCopy(0), silent: true}, want: "node cp-1 sent no record of etcd"},
		"nor a silent node beside its host copy": {cluster: &fakeTelemetryCluster{logging: "yes", hostCopy: true, earlier: earlierCopy(0), silent: true}, hostCopy: true, want: "no Talos line arrived from node cp-1"},
	} {
		t.Run(name, func(t *testing.T) {
			c.cluster.token, c.cluster.etcdMtime = "bGVhc2Vk", copyStart

			err := telemetryCheckOn(t, c.cluster, c.hostCopy).run(context.Background())

			if c.want == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, c.want)
			}
		})
	}
}

func TestTelemetryCheck_CountsNothingFromBeforeTheRunBesideAHostCopyThatStandsSinceAnEarlierRun(t *testing.T) {
	check := telemetryCheckOn(t, &fakeTelemetryCluster{hostCopy: true, logging: "yes"}, true)
	check.in.started = copyStart.Add(time.Hour)

	err := check.run(context.Background())

	assert.ErrorContains(t, err, "no Talos line arrived from node cp-1")
}

func TestTelemetryCheck_FailsANodeWhoseCopiesAreNotReadyWhateverArrivedFromIt(t *testing.T) {
	err := telemetryCheckOn(t, &fakeTelemetryCluster{hostCopy: true, logging: "yes", token: "bGVhc2Vk", unready: true}, true).run(context.Background())

	assert.ErrorContains(t, err, "node cp-1 runs no ready node copy")
	assert.ErrorContains(t, err, "node cp-1 runs no ready host copy")
	assert.ErrorContains(t, err, "node cp-1 runs no ready cluster copy")
}

func TestJudgeClusterCopy_FailsEachNodeWithoutOneThoughAnotherNodesIsReady(t *testing.T) {
	r := movedReading()
	r.nodes[0].clusterStart = copyStart
	r.nodes = append(r.nodes, secondNode(&r))

	assert.EqualError(t, judgeClusterCopy(r), "node cp-2 runs no ready cluster copy of this kit")
}

func TestTelemetryCheck_FailsWhereTheClusterCopyIsNotThisKitsOrSentNothingSinceItAndTheRunStarted(t *testing.T) {
	const nothing = "no event and no cluster metric arrived from the cluster copy"
	before := clusterSent(clusterMetrics, 50)
	before.Last = copyStart.Add(-time.Second)
	for name, c := range map[string]struct {
		notRolled, silent bool
		started           time.Time
		want              string
	}{
		"its pod is still an earlier kit's":  {notRolled: true, want: "node cp-1 runs no ready cluster copy of this kit"},
		"only an earlier pod of it sent":     {silent: true, want: nothing},
		"it stopped sending before this run": {started: copyStart.Add(time.Hour), want: nothing},
	} {
		for kit, hostCopy := range map[string]bool{"with the host copy": true, "without it": false} {
			t.Run(name+" "+kit, func(t *testing.T) {
				check := telemetryCheckOn(t, &fakeTelemetryCluster{hostCopy: hostCopy, logging: "no", token: "bGVhc2Vk", etcdMtime: copyStart,
					clusterCopyNotRolled: c.notRolled, clusterCopySilent: c.silent, earlier: []arrival{before}}, hostCopy)
				check.in.started = c.started

				assert.ErrorContains(t, check.run(context.Background()), c.want)
			})
		}
	}
}

func TestTelemetryCheck_FailsANodeWhoseReadyCopyIsStillAnEarlierKits(t *testing.T) {
	for name, hostCopy := range map[string]bool{"a kit without the host copy": false, "a kit with it": true} {
		t.Run(name, func(t *testing.T) {
			cluster := &fakeTelemetryCluster{hostCopy: hostCopy, logging: "no", token: "bGVhc2Vk", etcdMtime: copyStart, notRolled: true}

			err := telemetryCheckOn(t, cluster, hostCopy).run(context.Background())

			assert.ErrorContains(t, err, "node cp-1 runs no ready node copy of this kit")
		})
	}
}

func TestTelemetryCheck_FailsOnARerunWhoseNodeStoppedSendingBeforeIt(t *testing.T) {
	check := telemetryCheckOn(t, &fakeTelemetryCluster{logging: "no", token: "bGVhc2Vk", etcdMtime: copyStart}, false)
	check.in.started = copyStart.Add(time.Hour)

	assert.ErrorContains(t, check.run(context.Background()), "no kubelet metric arrived from node cp-1 since the run started")
}

func TestTelemetryCheck_FailsWhenTheLeaseJobFails(t *testing.T) {
	err := telemetryCheckOn(t, &fakeTelemetryCluster{hostCopy: true, logging: "yes", failJobs: true}, true).run(context.Background())

	assert.ErrorContains(t, err, "leasing the Collector's push token")
}

func TestTelemetryCheck_KeepsTheSavedBootIDsWhenItCannotReadTheNodesAgain(t *testing.T) {
	cluster := &fakeTelemetryCluster{hostCopy: true, logging: "yes", token: "bGVhc2Vk"}
	cluster.onJob = func() { cluster.nodesUnread = true }
	check := telemetryCheckOn(t, cluster, true)

	err := check.run(context.Background())

	require.Error(t, err)
	saved, readErr := readJSON[map[string]string](check.bootFile)
	require.NoError(t, readErr)
	assert.Equal(t, map[string]string{"cp-1": "boot-1"}, saved)
}

func TestTelemetryCheck_SavesNoBootIDAfterTheMoveSoARerunClaimsNoComparison(t *testing.T) {
	check := telemetryCheckOn(t, &fakeTelemetryCluster{logging: "no", token: "bGVhc2Vk", etcdMtime: copyStart}, false)

	require.NoError(t, check.run(context.Background()))

	assert.NoFileExists(t, check.bootFile)
}

func TestTelemetryCheck_RemovesItsTalosIdentityWhenItsJobFailsOrTheRunIsInterrupted(t *testing.T) {
	for name, interrupted := range map[string]bool{"the Job fails": false, "the run is interrupted": true} {
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			cluster := &fakeTelemetryCluster{hostCopy: true, token: "bGVhc2Vk", failJobs: true}
			if interrupted {
				cluster.onJob = stop
			}

			err := telemetryCheckOn(t, cluster, true).run(ctx)

			require.Error(t, err)
			cluster.mu.Lock()
			defer cluster.mu.Unlock()
			assert.Contains(t, cluster.asked, "DELETE /apis/talos.dev/v1alpha1/namespaces/mitstack-node/serviceaccounts/"+forwardingIdentity)
		})
	}
}

func TestTelemetryCheck_RemovesATalosIdentityWhoseCreationWasCutShort(t *testing.T) {
	cluster := &fakeTelemetryCluster{hostCopy: true, token: "bGVhc2Vk", identityCutShort: true}

	err := telemetryCheckOn(t, cluster, true).run(context.Background())

	require.Error(t, err)
	assert.Contains(t, cluster.asked, "DELETE /apis/talos.dev/v1alpha1/namespaces/mitstack-node/serviceaccounts/"+forwardingIdentity)
}

func TestTelemetryCheck_FailsWhenTheStandInShowsItNoCounts(t *testing.T) {
	check := telemetryCheckOn(t, &fakeTelemetryCluster{hostCopy: true, logging: "yes"}, true)
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	t.Cleanup(refusing.Close)
	check.in.platform = refusing.URL

	err := check.run(context.Background())

	assert.ErrorContains(t, err, "answered 403")
}
