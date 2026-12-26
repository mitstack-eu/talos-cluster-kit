package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/operator"
	"go.yaml.in/yaml/v4"
)

const (
	hostCopyName       = "mitstack-telemetry-host"
	nodeCopyName       = "mitstack-telemetry-node"
	clusterCopyName    = "mitstack-telemetry-cluster"
	collectorImageName = "opentelemetry-collector"
	podNameLabel       = "app.kubernetes.io/name"
	controlPlaneLabel  = "node-role.kubernetes.io/control-plane"
	leaseCronJob       = "mitstack-telemetry-lease"
	pushSecretPath     = "/api/v1/namespaces/kube-system/secrets/mitstack-telemetry-token"
	// forwardingIdentity names the run's own Talos identity, and so the Secret Talos writes its talosconfig into.
	forwardingIdentity = "scratch-telemetry-forwarding"
	bootFileName       = "boot-ids.json"
	// configHashAnnotation is where the kit writes the hash of a Collector pod's configuration.
	configHashAnnotation = "mitstack.dev/config-sha256"

	telemetryAsk    = 20 * time.Second
	telemetrySettle = 10 * time.Minute
	// readsBack is how far back a node copy reads Talos's files as it starts, less the minutes a line may wait in Talos's
	// buffer and in the copy.
	readsBack = time.Hour - 2*time.Minute
	// maxArrivals bounds one answer of the stand-in's counts.
	maxArrivals = 16 << 20
)

var (
	// levelledServices write a level on their lines that the kit's node copy reads, as the kubelet's JSON does not.
	levelledServices = []string{"etcd", "cri", "containerd", "kernel"}
	// timedServices write a time on their lines that the kit's node copy reads.
	timedServices = append([]string{"kubelet"}, levelledServices...)
)

// telemetryBinding is the store the cluster ships its telemetry to, the run's stand-in, and none without -telemetry.
func telemetryBinding(in inputs) map[string]map[string]string {
	if !in.telemetry {
		return map[string]map[string]string{}
	}
	return map[string]map[string]string{operator.LogStoreRequirement: {"otlpTokenHeader": pushTokenHeader,
		"otlpMetricsEndpoint": in.platform + metricsPushPath, "otlpLogsEndpoint": in.platform + logsPushPath}}
}

type logFile struct {
	service  string
	written  time.Time
	readable bool
}

type telemetryNode struct {
	name, address, boot string
	controlPlane        bool
	hostCopy            bool
	// hostNetworkPods are the Collector's pods on the node's own network, as namespace/name.
	hostNetworkPods []string
	// hostStart, copyStart and clusterStart are when the host copy, the node copy and the cluster copy of the run's kit
	// started, zero while none is ready.
	hostStart, copyStart, clusterStart time.Time
	copyVersion                        string
	// arrivals are the counts since the node's own copies started.
	arrivals []arrival
	// forwards is yes while the node's configuration sets machine.logging, no once it does not, and empty when unread.
	forwards string
	files    []logFile
}

type telemetryReading struct {
	nodes []telemetryNode
	// podNodes is the node of each pod, by its namespace/name.
	podNodes map[string]string
	// arrivals are the counts since the stand-in's first start.
	arrivals   []arrival
	savedBoots map[string]string
	started    time.Time
	// clusterArrivals are the counts since each node's cluster copy and the run started.
	clusterArrivals []arrival
}

// checkTelemetry judges what reached the stand-in from the cluster and from each node, by whether this kit still renders
// the Collector's host copy.
func checkTelemetry(ctx context.Context, in inputs, a *access) error {
	if !in.telemetry {
		return nil
	}
	c, err := newTelemetryCheck(in, a)
	if err != nil {
		return err
	}
	return c.run(ctx)
}

func newTelemetryCheck(in inputs, a *access) (telemetryCheck, error) {
	outputs := telemetryBinding(in)[operator.LogStoreRequirement]
	manifests, err := components.HostingServed().TelemetryCollector(components.TelemetryExport{Resource: operator.LogStoreRequirement,
		MetricsEndpoint: outputs["otlpMetricsEndpoint"], LogsEndpoint: outputs["otlpLogsEndpoint"], TokenHeader: outputs["otlpTokenHeader"]},
		in.label.subscription())
	if err != nil {
		return telemetryCheck{}, err
	}
	rendered, err := renderedCopies(manifests)
	if err != nil {
		return telemetryCheck{}, err
	}
	return telemetryCheck{in: in, api: a, client: &http.Client{Timeout: 30 * time.Second}, rendered: rendered,
		bootFile: filepath.Join(stateDir(in.label), bootFileName), every: telemetryAsk, within: telemetrySettle}, nil
}

// collectorCopy tells the pods of one render of a Collector's workload from those of another.
type collectorCopy struct {
	image string
	// config is the hash of its configuration, which the kit writes on its pods.
	config string
}

// renderedCopies is what each DaemonSet and Deployment of manifests makes of its pods, by its name.
func renderedCopies(manifests []components.Manifest) (map[string]collectorCopy, error) {
	copies := map[string]collectorCopy{}
	for _, m := range manifests {
		docs := yaml.NewDecoder(bytes.NewReader(m.Bytes))
		for {
			var doc struct {
				Kind     string `yaml:"kind"`
				Metadata struct {
					Name string `yaml:"name"`
				} `yaml:"metadata"`
				Spec struct {
					Template struct {
						Metadata struct {
							Annotations map[string]string `yaml:"annotations"`
						} `yaml:"metadata"`
						Spec struct {
							Containers []struct {
								Image string `yaml:"image"`
							} `yaml:"containers"`
						} `yaml:"spec"`
					} `yaml:"template"`
				} `yaml:"spec"`
			}
			err := docs.Decode(&doc)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("decoding the manifest %s: %w", m.Name, err)
			}
			if pod := doc.Spec.Template; (doc.Kind == "DaemonSet" || doc.Kind == "Deployment") && len(pod.Spec.Containers) > 0 {
				copies[doc.Metadata.Name] = collectorCopy{image: pod.Spec.Containers[0].Image, config: pod.Metadata.Annotations[configHashAnnotation]}
			}
		}
	}
	for _, name := range []string{nodeCopyName, clusterCopyName} {
		if copies[name].config == "" {
			return nil, fmt.Errorf("the kit renders no %s with the annotation %s, so the run cannot tell its pods from an earlier kit's",
				name, configHashAnnotation)
		}
	}
	return copies, nil
}

type telemetryCheck struct {
	in     inputs
	api    *access
	client *http.Client
	// rendered are the Collector's copies in the run's kit, by name.
	rendered      map[string]collectorCopy
	bootFile      string
	every, within time.Duration
}

// hostCopyRendered is whether the run's kit still renders the host copy, which picks the judgement.
func (c telemetryCheck) hostCopyRendered() bool {
	_, rendered := c.rendered[hostCopyName]
	return rendered
}

func (c telemetryCheck) run(ctx context.Context) error {
	if err := c.settle(ctx, func() error { return c.leaseToken(ctx) }); err != nil {
		return fmt.Errorf("leasing the Collector's push token: %w", err)
	}
	var r telemetryReading
	copies := c.settle(ctx, func() error {
		if err := c.readNodes(ctx, &r); err != nil {
			return err
		}
		return errors.Join(copiesSettled(r.nodes, c.hostCopyRendered()), judgeClusterCopy(r))
	})
	if len(r.nodes) == 0 {
		return copies
	}
	if copies != nil {
		say("the Collector's copies did not settle within %s: %v", c.within, copies)
		c.within = 0
	}
	forwards, unread := c.readForwarding(ctx, r.nodes)
	files := map[string][]logFile{}
	if !c.hostCopyRendered() {
		for _, n := range r.nodes {
			listed, err := c.readFiles(ctx, n.name)
			files[n.name], unread = listed, errors.Join(unread, err)
		}
	}
	saved, err := readJSON[map[string]string](c.bootFile)
	if err != nil {
		return errors.Join(unread, err)
	}
	var lines []string
	judged := c.settle(ctx, func() (err error) {
		if err := c.readNodes(ctx, &r); err != nil {
			return err
		}
		for i, n := range r.nodes {
			r.nodes[i].forwards, r.nodes[i].files = forwards[n.name], files[n.name]
			if since := c.countsFrom(n); !since.IsZero() {
				if r.nodes[i].arrivals, err = c.readArrivals(ctx, since); err != nil {
					return err
				}
			}
		}
		if r.arrivals, err = c.readArrivals(ctx, time.Time{}); err != nil {
			return err
		}
		started := c.in.started
		for _, n := range r.nodes {
			started = latest(started, n.clusterStart)
		}
		if r.clusterArrivals, err = c.readArrivals(ctx, started); err != nil {
			return err
		}
		r.savedBoots, r.started = saved, c.in.started
		lines, err = c.judge(r)
		return err
	})
	sayAll(lines)
	if c.hostCopyRendered() {
		boots := map[string]string{}
		for _, n := range r.nodes {
			boots[n.name] = n.boot
		}
		judged = errors.Join(judged, writeJSON(c.bootFile, boots))
	}
	return errors.Join(unread, judged)
}

// countsFrom is when what arrives starts to count for node n: from its node copy's start, zero while none is ready, or
// while the kit renders the host copy from the latest of that, the host copy's start and the run's.
func (c telemetryCheck) countsFrom(n telemetryNode) time.Time {
	if c.hostCopyRendered() {
		return latest(n.copyStart, n.hostStart, c.in.started)
	}
	return n.copyStart
}

func latest(times ...time.Time) time.Time {
	return slices.MaxFunc(times, time.Time.Compare)
}

func (c telemetryCheck) judge(r telemetryReading) ([]string, error) {
	judgeNodes := judgeNodeCopyStep
	if c.hostCopyRendered() {
		judgeNodes = judgeHostCopyStep
	}
	lines, failed := judgeNodes(r)
	line, silent := judgeClusterSignals(r.clusterArrivals)
	return append(lines, line), errors.Join(failed, judgeClusterCopy(r), silent)
}

// settle asks check again until it passes or the check's time is over, and returns its last answer.
func (c telemetryCheck) settle(ctx context.Context, check func() error) error {
	deadline := time.Now().Add(c.within)
	for {
		err := check()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		if waited := askAgain(ctx, c.every); waited != nil {
			return errors.Join(err, waited)
		}
	}
}

// leaseToken starts the lease job of its own CronJob, which runs only each quarter of an hour, unless the cluster holds
// a push token.
func (c telemetryCheck) leaseToken(ctx context.Context) error {
	var secret struct {
		Data struct {
			Token string `json:"token"`
		} `json:"data"`
	}
	if err := c.api.get(ctx, pushSecretPath, &secret); err != nil {
		return err
	}
	if secret.Data.Token != "" {
		return nil
	}
	var cron struct {
		Spec struct {
			JobTemplate struct {
				Spec json.RawMessage `json:"spec"`
			} `json:"jobTemplate"`
		} `json:"spec"`
	}
	namespace := nodeconfig.TalosAPINamespace
	if err := c.api.get(ctx, "/apis/batch/v1/namespaces/"+namespace+"/cronjobs/"+leaseCronJob, &cron); err != nil {
		return err
	}
	_, err := runProbeJob(ctx, c.api, namespace, probeName(c.in, "telemetry-lease"), map[string]any{"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"labels": map[string]string{loopLabel: string(c.in.label)}}, "spec": cron.Spec.JobTemplate.Spec})
	return err
}

type clusterNodes struct {
	Items []struct {
		Metadata struct {
			Name   string            `json:"name"`
			Labels map[string]string `json:"labels"`
		} `json:"metadata"`
		Status struct {
			NodeInfo struct {
				BootID string `json:"bootID"`
			} `json:"nodeInfo"`
			Addresses []struct {
				Type    string `json:"type"`
				Address string `json:"address"`
			} `json:"addresses"`
		} `json:"status"`
	} `json:"items"`
}

type clusterPod struct {
	Metadata struct {
		Namespace   string            `json:"namespace"`
		Name        string            `json:"name"`
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
	} `json:"metadata"`
	Spec struct {
		NodeName    string `json:"nodeName"`
		HostNetwork bool   `json:"hostNetwork"`
		Containers  []struct {
			Image string `json:"image"`
		} `json:"containers"`
	} `json:"spec"`
	Status struct {
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
		ContainerStatuses []struct {
			State struct {
				Running *struct {
					StartedAt time.Time `json:"startedAt"`
				} `json:"running"`
			} `json:"state"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func (p clusterPod) isCollector() bool {
	return len(p.Spec.Containers) > 0 && strings.Contains(p.Spec.Containers[0].Image, collectorImageName)
}

// started is when the first container of a ready pod of want started, and zero while the pod is not ready or is of
// another render, such as an earlier kit's.
func (p clusterPod) started(want collectorCopy) time.Time {
	if len(p.Spec.Containers) == 0 || want != (collectorCopy{image: p.Spec.Containers[0].Image, config: p.Metadata.Annotations[configHashAnnotation]}) {
		return time.Time{}
	}
	for _, c := range p.Status.Conditions {
		if c.Type == "Ready" && c.Status == "True" && len(p.Status.ContainerStatuses) > 0 && p.Status.ContainerStatuses[0].State.Running != nil {
			return p.Status.ContainerStatuses[0].State.Running.StartedAt
		}
	}
	return time.Time{}
}

func imageTag(ref string) string {
	named, _, _ := strings.Cut(ref, "@")
	return named[strings.LastIndex(named, ":")+1:]
}

// readNodes reads r's nodes and their pods anew, and leaves r as it was when it cannot.
func (c telemetryCheck) readNodes(ctx context.Context, r *telemetryReading) error {
	var listed clusterNodes
	var pods struct {
		Items []clusterPod `json:"items"`
	}
	if err := errors.Join(c.api.get(ctx, "/api/v1/nodes", &listed), c.api.get(ctx, "/api/v1/pods", &pods)); err != nil {
		return err
	}
	if len(listed.Items) == 0 {
		return errors.New("the cluster lists no node, so the run judges no telemetry")
	}
	nodes, at := make([]telemetryNode, len(listed.Items)), map[string]*telemetryNode{}
	for i, item := range listed.Items {
		_, controlPlane := item.Metadata.Labels[controlPlaneLabel]
		nodes[i] = telemetryNode{name: item.Metadata.Name, boot: item.Status.NodeInfo.BootID, controlPlane: controlPlane}
		for _, address := range item.Status.Addresses {
			if address.Type == "InternalIP" && nodes[i].address == "" {
				nodes[i].address = address.Address
			}
		}
		at[nodes[i].name] = &nodes[i]
	}
	podNodes := map[string]string{}
	for _, p := range pods.Items {
		name, n := p.Metadata.Namespace+"/"+p.Metadata.Name, at[p.Spec.NodeName]
		if n == nil {
			continue
		}
		podNodes[name] = n.name
		if p.isCollector() && p.Spec.HostNetwork {
			n.hostNetworkPods = append(n.hostNetworkPods, name)
		}
		switch p.Metadata.Labels[podNameLabel] {
		case hostCopyName:
			n.hostCopy = true
			if start := p.started(c.rendered[hostCopyName]); start.After(n.hostStart) {
				n.hostStart = start
			}
		case nodeCopyName:
			if start := p.started(c.rendered[nodeCopyName]); start.After(n.copyStart) {
				n.copyStart, n.copyVersion = start, imageTag(p.Spec.Containers[0].Image)
			}
		case clusterCopyName:
			n.clusterStart = latest(n.clusterStart, p.started(c.rendered[clusterCopyName]))
		}
	}
	r.nodes, r.podNodes = nodes, podNodes
	return nil
}

// copiesSettled is nil once each node runs a ready node copy and, as the kit renders it or not, a ready host copy or none.
func copiesSettled(nodes []telemetryNode, hostCopyRendered bool) error {
	var waits []error
	for _, n := range nodes {
		waits = append(waits, judgeCopies(n, hostCopyRendered))
	}
	return errors.Join(waits...)
}

func judgeCopies(n telemetryNode, hostCopyRendered bool) error {
	var failed []error
	if n.copyStart.IsZero() {
		failed = append(failed, fmt.Errorf("node %s runs no ready node copy of this kit", n.name))
	}
	if hostCopyRendered && n.hostStart.IsZero() {
		failed = append(failed, fmt.Errorf("node %s runs no ready host copy of this kit", n.name))
	}
	if n.hostCopy && !hostCopyRendered {
		failed = append(failed, fmt.Errorf("node %s still runs a host copy", n.name))
	}
	return errors.Join(failed...)
}

func (c telemetryCheck) readArrivals(ctx context.Context, since time.Time) ([]arrival, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.in.platform+arrivalsSince(since), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("reading the stand-in's telemetry counts: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("reading the stand-in's telemetry counts answered %d", resp.StatusCode)
	}
	var arrivals []arrival
	return arrivals, json.NewDecoder(io.LimitReader(resp.Body, maxArrivals)).Decode(&arrivals)
}

// readForwarding reads whether each node's configuration still sets machine.logging, with a Talos identity of the run's
// own that it deletes pass or fail, since Talos shows a configuration to os:admin alone.
func (c telemetryCheck) readForwarding(ctx context.Context, nodes []telemetryNode) (forwards map[string]string, result error) {
	path := "/apis/talos.dev/v1alpha1/namespaces/" + nodeconfig.TalosAPINamespace + "/serviceaccounts/" + forwardingIdentity
	defer func() {
		// An interrupt cancels ctx, and a create it cut short may still have landed, so the identity goes in every case.
		if err := c.api.do(context.WithoutCancel(ctx), http.MethodDelete, path, nil, nil); err != nil {
			result = errors.Join(result, fmt.Errorf("deleting the run's Talos identity %s: %w", forwardingIdentity, err))
		}
	}()
	if err := c.api.apply(ctx, path, map[string]any{"apiVersion": "talos.dev/v1alpha1", "kind": "ServiceAccount",
		"metadata": map[string]string{"name": forwardingIdentity, "namespace": nodeconfig.TalosAPINamespace},
		"spec":     map[string]any{"roles": []string{"os:admin"}}}); err != nil {
		return nil, fmt.Errorf("making the run's Talos identity: %w", err)
	}
	log, err := runProbeJob(ctx, c.api, nodeconfig.TalosAPINamespace, probeName(c.in, "telemetry-forwarding"), forwardingJob(c.in, nodes))
	if err != nil {
		return nil, err
	}
	return parseForwarding(log)
}

// forwardingScript prints "logging <node> <yes|no>", or "unread <node> <why>", and nothing of a node's configuration.
func forwardingScript(nodes []telemetryNode) string {
	var endpoints, calls []string
	for _, n := range nodes {
		if n.controlPlane {
			endpoints = append(endpoints, n.address)
		}
		calls = append(calls, "ask "+n.name+" "+n.address)
	}
	return `set -uo pipefail
work=$(mktemp -d)
cat "${TALOSCONFIG:-/var/run/secrets/talos.dev/config}" >"$work/talosconfig" || exit 1
export TALOSCONFIG=$work/talosconfig
talosctl config endpoint ` + strings.Join(endpoints, " ") + ` || exit 1
ask() {
  local answer
  if answer=$(timeout 60 talosctl -n "$2" get machineconfig v1alpha1 -o 'jsonpath={.spec}' 2>"$work/err" | awk '
    /^[^ #]/ { machine = /^machine:/; if (machine) seen = 1 }
    machine && /^ +[^ #]/ {
      if (!depth) { match($0, /^ +/); depth = RLENGTH }
      if (match($0, /^ +/) && RLENGTH == depth && substr($0, depth + 1) ~ /^logging:/) found = 1
    }
    END { if (!seen) exit 1; print found ? "yes" : "no" }'); then
    echo "logging $1 $answer"
  else
    echo "unread $1 $(head -n 1 "$work/err" | cut -c 1-300)"
  fi
}
` + strings.Join(calls, "\n") + "\n"
}

func parseForwarding(log string) (map[string]string, error) {
	forwards := map[string]string{}
	var unread []error
	for _, line := range strings.Split(log, "\n") {
		fields := strings.Fields(line)
		switch {
		case len(fields) == 3 && fields[0] == "logging":
			forwards[fields[1]] = fields[2]
		case len(fields) > 0:
			unread = append(unread, fmt.Errorf("reading whether each node still sets machine.logging: %s", line))
		}
	}
	return forwards, errors.Join(unread...)
}

func forwardingJob(in inputs, nodes []telemetryNode) map[string]any {
	job := probeJobOf(in, probePod{script: forwardingScript(nodes), app: "telemetry-forwarding-probe"})
	pod := podSpecOf(job)
	pod["nodeSelector"] = map[string]string{controlPlaneLabel: ""}
	pod["tolerations"] = []any{map[string]string{"key": controlPlaneLabel, "operator": "Exists", "effect": "NoSchedule"}}
	pod["securityContext"] = map[string]any{"runAsUser": 65532}
	pod["volumes"] = []any{
		map[string]any{"name": "talos", "secret": map[string]string{"secretName": forwardingIdentity}},
		// The configurations hold the cluster's keys, so nothing the script holds of them touches the node's disk.
		map[string]any{"name": "tmp", "emptyDir": map[string]string{"medium": "Memory"}},
	}
	container := pod["containers"].([]any)[0].(map[string]any)
	container["volumeMounts"] = []any{
		map[string]any{"name": "talos", "mountPath": "/var/run/secrets/talos.dev", "readOnly": true},
		map[string]any{"name": "tmp", "mountPath": "/tmp"},
	}
	container["env"] = []any{map[string]string{"name": "HOME", "value": "/tmp"}}
	container["resources"] = map[string]any{"limits": map[string]string{"cpu": "500m", "memory": "256Mi"},
		"requests": map[string]string{"cpu": "10m", "memory": "64Mi"}}
	return job
}

func podSpecOf(job map[string]any) map[string]any {
	return job["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
}

func (c telemetryCheck) readFiles(ctx context.Context, node string) ([]logFile, error) {
	log, err := runProbeJob(ctx, c.api, "kube-system", probeName(c.in, "telemetry-files"), fileProbeJob(c.in, node))
	if err != nil {
		return nil, fmt.Errorf("listing Talos's files on node %s: %w", node, err)
	}
	return parseFiles(log)
}

// fileProbeScript prints "file <service> <when written> <bytes> <yes|no>" for each service's current file in dir and the
// one Talos rotated last, by whether the probe could open it, and nothing a file holds.
func fileProbeScript(dir string) string {
	return `shopt -s nullglob
for file in ` + dir + `/*.log ` + dir + `/*.log.1; do
  [ -f "$file" ] || continue
  opened=no
  if { : <"$file"; } 2>/dev/null; then opened=yes; fi
  name=${file##*/}
  name=${name%.1}
  echo "file ${name%.log} $(stat -c '%Y %s' "$file") $opened"
done
`
}

// parseFiles reads the probe's lines, leaving out a file that holds no line and taking a service's two files as one,
// last written when the later of them was.
func parseFiles(log string) ([]logFile, error) {
	services := map[string]logFile{}
	for _, line := range strings.Split(log, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 5 || fields[0] != "file" {
			continue
		}
		written, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("the probe printed no time in %q: %w", line, err)
		}
		if fields[3] == "0" {
			continue
		}
		f := logFile{service: fields[1], written: time.Unix(written, 0).UTC(), readable: fields[4] == "yes"}
		if other, two := services[f.service]; two {
			f.readable = f.readable && other.readable
			if other.written.After(f.written) {
				f.written = other.written
			}
		}
		services[f.service] = f
	}
	if len(services) == 0 {
		return nil, fmt.Errorf("the probe listed no file of Talos's; it printed:\n%s", log)
	}
	return slices.SortedFunc(maps.Values(services), func(a, b logFile) int { return strings.Compare(a.service, b.service) }), nil
}

// fileProbeJob opens the files on node with the node copy's own user and groups, whatever taint the node holds.
func fileProbeJob(in inputs, node string) map[string]any {
	const files = "/var/log"
	job := probeJobOf(in, probePod{script: fileProbeScript(files), app: "telemetry-files-probe"})
	pod := podSpecOf(job)
	pod["nodeName"] = node
	pod["tolerations"] = []any{map[string]string{"operator": "Exists"}}
	pod["securityContext"] = map[string]any{"runAsUser": 10001, "runAsGroup": 10001, "supplementalGroups": []int{0}}
	pod["volumes"] = []any{map[string]any{"name": "files", "hostPath": map[string]string{"path": files}}}
	pod["containers"].([]any)[0].(map[string]any)["volumeMounts"] = []any{
		map[string]any{"name": "files", "mountPath": files, "readOnly": true}}
	return job
}

func yesNo(v bool) string {
	if v {
		return "yes"
	}
	return "no"
}

// senderLines names each sender once, by the User-Agent of its pushes.
func senderLines(arrivals []arrival) []string {
	type sent struct {
		records int
		last    time.Time
	}
	senders := map[string]sent{}
	for _, a := range arrivals {
		s := senders[a.Sender]
		s.records += a.Records
		if a.Last.After(s.last) {
			s.last = a.Last
		}
		senders[a.Sender] = s
	}
	var lines []string
	for _, name := range slices.Sorted(maps.Keys(senders)) {
		lines = append(lines, fmt.Sprintf("the sender %q pushed %d records, the last at %s", name, senders[name].records, clock(senders[name].last)))
	}
	return lines
}

// sentBy is what arrived from node n: its Talos services' counts by name, its containers' and its kubelet's.
func (r telemetryReading) sentBy(n telemetryNode, counts func(arrival) bool) (services map[string]arrival, containers int, kubelet arrival) {
	services = map[string]arrival{}
	for _, a := range n.arrivals {
		if !counts(a) {
			continue
		}
		switch {
		case a.Kind == talosLines && a.Node == n.name:
			services[a.Name] = services[a.Name].plus(a)
		case a.Kind == containerLines && r.podNodes[a.Name] == n.name:
			containers += a.Records
		case a.Kind == kubeletMetrics && a.Node == n.name:
			kubelet = kubelet.plus(a)
		}
	}
	return services, containers, kubelet
}

func nodeLine(n telemetryNode, boot string) string {
	forwards := n.forwards
	if forwards == "" {
		forwards = "unread"
	}
	return fmt.Sprintf("node %s: host copy %s, machine.logging %s, boot id %s%s", n.name, yesNo(n.hostCopy), forwards, n.boot, boot)
}

func serviceLine(node, service string, a arrival) string {
	return fmt.Sprintf("node %s, service %s: %d records, %d with their own time, %d with no usable time, %d with a level",
		node, service, a.Records, a.OwnTime, a.NoTime, a.Levelled)
}

// judgeSignals fails a node with no line of any Talos service or container, or with no kubelet metric, which a node
// sends every minute, since the run started.
func judgeSignals(node string, services, containers int, kubelet arrival, started time.Time) ([]string, []error) {
	var failed []error
	if services == 0 {
		failed = append(failed, fmt.Errorf("no Talos line arrived from node %s", node))
	}
	if containers == 0 {
		failed = append(failed, fmt.Errorf("no container log line arrived from node %s", node))
	}
	if kubelet.Records == 0 || kubelet.Last.Before(started.Truncate(time.Second)) {
		failed = append(failed, fmt.Errorf("no kubelet metric arrived from node %s since the run started", node))
	}
	return []string{fmt.Sprintf("node %s, container logs: %d records", node, containers),
		fmt.Sprintf("node %s, kubelet metrics: %d points", node, kubelet.Records)}, failed
}

// judgeClusterCopy fails each node without a ready cluster copy, since no other node's scrapes the pods it runs.
func judgeClusterCopy(r telemetryReading) error {
	var failed []error
	for _, n := range r.nodes {
		if n.clusterStart.IsZero() {
			failed = append(failed, fmt.Errorf("node %s runs no ready cluster copy of this kit", n.name))
		}
	}
	return errors.Join(failed...)
}

// judgeClusterSignals passes on either of the two kinds one cluster copy alone sends, since a quiet cluster has no event.
func judgeClusterSignals(arrivals []arrival) (string, error) {
	records := map[string]int{}
	for _, a := range arrivals {
		records[a.Kind] += a.Records
	}
	line := fmt.Sprintf("cluster copy: %d events, %d cluster metric points", records[clusterEvents], records[clusterMetrics])
	if records[clusterEvents]+records[clusterMetrics] == 0 {
		return line, errors.New("no event and no cluster metric arrived from the cluster copy")
	}
	return line, nil
}

// judgeHostCopyStep prints how each node sends its lines while the kit still renders the host copy, and fails where a
// copy is not ready or nothing arrives.
func judgeHostCopyStep(r telemetryReading) ([]string, error) {
	lines := senderLines(r.arrivals)
	var failed []error
	for _, n := range r.nodes {
		lines, failed = append(lines, nodeLine(n, "")), append(failed, judgeCopies(n, true))
		services, containers, kubelet := r.sentBy(n, func(arrival) bool { return true })
		for _, service := range slices.Sorted(maps.Keys(services)) {
			lines = append(lines, serviceLine(n.name, service, services[service]))
		}
		more, silent := judgeSignals(n.name, len(services), containers, kubelet, r.started)
		lines, failed = append(lines, more...), append(failed, silent...)
	}
	return lines, errors.Join(failed...)
}

// judgeNodeCopyStep fails on whatever is left of the host copy, on a reboot, and on a node whose own copy did not ship
// each file Talos wrote since readsBack before it started.
func judgeNodeCopyStep(r telemetryReading) ([]string, error) {
	lines := senderLines(r.arrivals)
	var failed []error
	fail := func(format string, args ...any) { failed = append(failed, fmt.Errorf(format, args...)) }
	standing := map[string]bool{}
	for _, n := range r.nodes {
		standing[n.name] = true
		lines = append(lines, nodeLine(n, judgeBoot(r.savedBoots, n, fail)))
		failed = append(failed, judgeCopies(n, false))
		judgeNodeNetwork(n, fail)
		services, containers, kubelet := r.sentBy(n, func(a arrival) bool {
			return strings.Contains(a.Sender, "/"+n.copyVersion+" ")
		})
		sent := len(services)
		lines = append(lines, judgeServices(n, services, fail)...)
		more, silent := judgeSignals(n.name, sent, containers, kubelet, r.started)
		lines, failed = append(lines, more...), append(failed, silent...)
	}
	for _, name := range slices.Sorted(maps.Keys(r.savedBoots)) {
		if !standing[name] {
			fail("node %s of the earlier run is gone, so nothing shows it took the change without a reboot", name)
		}
	}
	return lines, errors.Join(failed...)
}

func judgeBoot(saved map[string]string, n telemetryNode, fail func(string, ...any)) string {
	before, known := saved[n.name]
	switch {
	case len(saved) == 0:
		return ", a reboot not checked since no earlier run saved the boot ids"
	case !known:
		return ", a node the earlier run did not have"
	case before != n.boot:
		fail("node %s rebooted: its boot id was %s and is %s", n.name, before, n.boot)
		return ", another than before the upgrade"
	}
	return ", the same as before the upgrade"
}

func judgeNodeNetwork(n telemetryNode, fail func(string, ...any)) {
	for _, pod := range n.hostNetworkPods {
		fail("the Collector pod %s is on the network of node %s", pod, n.name)
	}
	switch n.forwards {
	case "no":
	case "":
		fail("machine.logging of node %s was not read", n.name)
	default:
		fail("machine.logging is still set on node %s", n.name)
	}
}

// judgeServices holds each service's count against its file, passing one with no record whose file was last written
// before what the copy reads back.
func judgeServices(n telemetryNode, services map[string]arrival, fail func(string, ...any)) []string {
	if len(n.files) == 0 {
		fail("the probe listed no Talos file on node %s", n.name)
	}
	written := map[string]time.Time{}
	for _, f := range n.files {
		written[f.service] = f.written
		if !f.readable {
			fail("the node copy's user cannot open the file of %s on node %s", f.service, n.name)
		}
		if _, sent := services[f.service]; !sent {
			services[f.service] = arrival{}
		}
	}
	var lines []string
	for _, service := range slices.Sorted(maps.Keys(services)) {
		sent, at := services[service], written[service]
		if sent.Records == 0 && at.Before(n.copyStart.Add(-readsBack)) {
			lines = append(lines, fmt.Sprintf("node %s, service %s: 0 records, its file last written at %s, too long before the copy started for it to read",
				n.name, service, clock(at)))
			continue
		}
		lines = append(lines, serviceLine(n.name, service, sent))
		if sent.Records == 0 {
			fail("node %s sent no record of %s, whose file was written at %s", n.name, service, clock(at))
			continue
		}
		if sent.Levelled == 0 && slices.Contains(levelledServices, service) {
			fail("no record of %s from node %s names a level", service, n.name)
		}
		if sent.OwnTime == 0 && slices.Contains(timedServices, service) {
			fail("no record of %s from node %s carries its own time", service, n.name)
		}
		if sent.NoTime > 0 {
			fail("%d records of %s from node %s name no usable time", sent.NoTime, service, n.name)
		}
	}
	return lines
}
