package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// tunnelStartWait leaves room for the copy's node to pull the tools image and start the tunnel pod.
const tunnelStartWait = 3 * time.Minute

// checkTokenCapture captures the packets on the interface of a copy's node while the copy tunnels with its token to a
// guard pod on another node, and judges that the capture saw those tunnels and that no packet held the token.
func checkTokenCapture(ctx context.Context, in inputs, a *access, pods []guardPod) error {
	var list string
	if err := a.get(ctx, "/api/v1/nodes", &list); err != nil {
		return fmt.Errorf("listing the nodes for the capture: %w", err)
	}
	nodes, err := workloadNodes([]byte(list))
	if err != nil {
		return err
	}
	guard, node, err := pickCaptureNodes(pods, nodes)
	if err != nil {
		return err
	}
	guardIP, err := netip.ParseAddr(guard.ip)
	if err != nil {
		return fmt.Errorf("reading the guard pod %s's address %q: %w", guard.name, guard.ip, err)
	}
	_, agent, err := ciliumAgentOn(ctx, a, node)
	if err != nil {
		return err
	}
	token, err := requestAccountToken(ctx, a, attackNamespace, egressnames.CopyAccountPrefix+attackBlock, []string{egressnames.GuardAudience})
	if err != nil {
		return err
	}
	labels := map[string]string{loopLabel: string(in.label)}
	secrets := map[string]struct {
		namespace, name string
		data            map[string]string
	}{
		"the tunnel's token":    {attackNamespace, captureTokenSecret, map[string]string{"copy": token}},
		"the capture's needles": {systemNamespace, captureNeedlesSecret, tokenNeedles(token)},
	}
	for what, s := range secrets {
		path := "/api/v1/namespaces/" + s.namespace + "/secrets/" + s.name
		secret := map[string]any{"apiVersion": "v1", "kind": "Secret", "type": "Opaque", "stringData": s.data,
			"metadata": map[string]any{"name": s.name, "namespace": s.namespace, "labels": labels}}
		if err := a.apply(ctx, path, secret); err != nil {
			return fmt.Errorf("handing over %s: %w", what, err)
		}
		defer reportDelete(ctx, a, path, what)
	}
	tunnel := probeName(in, "tunnel")
	attackPods := "/api/v1/namespaces/" + attackNamespace + "/pods"
	script := tunnelScript(net.JoinHostPort(guard.ip, strconv.Itoa(components.EgressGuardPort)), attackTokensDir, tunnel, tunnelSeconds)
	if err := a.do(ctx, http.MethodPost, attackPods, tunnelPod(in, tunnel, script, node), nil); err != nil {
		return fmt.Errorf("starting the tunnel pod %s: %w", tunnel, err)
	}
	defer reportDelete(ctx, a, attackPods+"/"+tunnel, "the tunnel pod "+tunnel)
	copyIP, nodeIP, err := awaitPodRunning(ctx, a, attackPods, tunnel, tunnelStartWait)
	if err != nil {
		return err
	}
	say("the copy's pod %s at %s on the node %s tunnels to the guard pod %s at %s on the node %s", tunnel, copyIP, node,
		guard.name, guard.ip, guard.node)
	name := probeName(in, "capture")
	captured, ran := a.runJob(ctx, systemNamespace, name, captureJob(in, name, agent.image, node,
		captureScript(nodeIP, captureSeconds, captureNeedlesDir, copyIP, guardIP)))
	if ran != nil {
		ran = fmt.Errorf("the capture Job %s: %w", name, ran)
	}
	var tunnelLog string
	read := a.get(ctx, attackPods+"/"+tunnel+"/log", &tunnelLog)
	if read != nil {
		read = fmt.Errorf("reading the tunnel pod %s's log: %w", tunnel, read)
	}
	lines, judged := judgeCapture(captureReading{capture: captured, tunnel: tunnelLog, node: node, address: nodeIP, copy: copyIP,
		guard: guard, tokenBytes: len(token)})
	sayAll(lines)
	return errors.Join(judged, ran, read)
}

// awaitPodRunning returns the pod's own address and its node's once the pod runs, and fails once it ended first.
func awaitPodRunning(ctx context.Context, a *access, pods, name string, within time.Duration) (podIP, nodeIP netip.Addr, err error) {
	watched := a.watch(ctx, pods, "pod "+name, name, within, func(object json.RawMessage) (bool, error) {
		var pod struct {
			Status struct {
				Phase  string `json:"phase"`
				PodIP  string `json:"podIP"`
				HostIP string `json:"hostIP"`
			} `json:"status"`
		}
		if err := json.Unmarshal(object, &pod); err != nil {
			return false, err
		}
		switch pod.Status.Phase {
		case "Succeeded", "Failed":
			return true, fmt.Errorf("the pod %s ended %s before the capture started", name, pod.Status.Phase)
		case "Running":
		default:
			return false, nil
		}
		var podErr, nodeErr error
		podIP, podErr = netip.ParseAddr(pod.Status.PodIP)
		nodeIP, nodeErr = netip.ParseAddr(pod.Status.HostIP)
		if podErr != nil || nodeErr != nil || !podIP.Is4() || !nodeIP.Is4() {
			return true, fmt.Errorf("the running pod %s reads the address %q on the node address %q, and the capture needs both in IPv4",
				name, pod.Status.PodIP, pod.Status.HostIP)
		}
		return true, nil
	})
	return podIP, nodeIP, watched
}
