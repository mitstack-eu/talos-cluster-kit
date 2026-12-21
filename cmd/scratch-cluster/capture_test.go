// The attack run captures the packets on the copy's node while the copy tunnels through the guard, and judges that no packet holds its token.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/helpers/egressnames"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	captureCopy    = netip.MustParseAddr("10.244.1.5")
	captureGuard   = guardPod{name: guardPodA, ip: "10.244.0.12", node: "worker-1"}
	captureNode    = netip.MustParseAddr("10.0.1.6")
	captureToken   = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJzeXN0ZW06c2VydmljZWFjY291bnQ6Y29weSJ9." + strings.Repeat("c2lnbmF0dXJl", 28)
	captureStarted = int64(1797804000)
	otherPod       = netip.MustParseAddr("10.244.1.9")
)

// noise stands in for the bytes of an encrypted tunnel, which hold no run of the token's text.
func noise(n int) []byte {
	var out []byte
	for i := 0; len(out) < n; i++ {
		sum := sha256.Sum256([]byte(strconv.Itoa(i)))
		out = append(out, sum[:]...)
	}
	return out[:n]
}

func ipv4Header(src, dst netip.Addr, protocol byte, payload int) []byte {
	h := make([]byte, 20)
	h[0], h[8], h[9] = 0x45, 64, protocol
	binary.BigEndian.PutUint16(h[2:], uint16(20+payload))
	copy(h[12:], src.AsSlice())
	copy(h[16:], dst.AsSlice())
	return h
}

// vxlanFrame is a frame as the node's interface carries a pod's TCP segment to another node, inside Cilium's VXLAN.
func vxlanFrame(src, dst netip.Addr, payload []byte) []byte {
	tcp := make([]byte, 20)
	tcp[12] = 0x50
	inner := slices.Concat(ipv4Header(src, dst, 6, len(tcp)+len(payload)), tcp, payload)
	ethernet := append(make([]byte, 12), 0x08, 0x00)
	udp := make([]byte, 8)
	binary.BigEndian.PutUint16(udp[2:], 8472)
	vxlan := []byte{0x08, 0, 0, 0, 0, 0, 1, 0}
	encapsulated := slices.Concat(udp, vxlan, ethernet, inner)
	outer := ipv4Header(netip.MustParseAddr("10.0.1.6"), netip.MustParseAddr("10.0.1.5"), 17, len(encapsulated))
	return slices.Concat(ethernet, outer, encapsulated)
}

// scanCapture runs the capture's scan over frames as the capture hands them on, a length before each.
func scanCapture(t *testing.T, frames ...[]byte) string {
	t.Helper()
	needles := t.TempDir()
	for name, value := range tokenNeedles(captureToken) {
		require.NoError(t, os.WriteFile(filepath.Join(needles, name), []byte(value), 0o600))
	}
	var records []byte
	for _, f := range frames {
		records = append(binary.BigEndian.AppendUint32(records, uint32(len(f))), f...)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "perl", "-e", captureScanScript, needles, captureCopy.String(), captureGuard.ip)
	cmd.Stdin = bytes.NewReader(records)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "the scan ran; it printed:\n%s", out)
	return string(out)
}

// tunnelTraffic is a tunnel's encrypted bytes each way between the copy pod and the guard pod, and a call from another
// pod to the guard pod.
func tunnelTraffic() [][]byte {
	guard := netip.MustParseAddr(captureGuard.ip)
	return [][]byte{
		vxlanFrame(captureCopy, guard, noise(600)), vxlanFrame(guard, captureCopy, noise(300)),
		vxlanFrame(captureCopy, guard, noise(600)), vxlanFrame(guard, captureCopy, noise(900)),
		vxlanFrame(otherPod, guard, noise(200)),
	}
}

func captureLogOf(address netip.Addr, scan string, ended int64, dropped int) string {
	return fmt.Sprintf("capture started %d interface eth1 address %s\n%scapture ended %d packets 40 dropped %d\n",
		captureStarted, address, scan, ended, dropped)
}

func tunnelLogOf(pod netip.Addr, connect string, opened ...int64) string {
	log := "pod " + pod.String() + "\n"
	for i, at := range opened {
		log += fmt.Sprintf("tunnel %d.250000000 %d.750000000 case capture-%d %s 000 60\n", at, at, i+1, connect)
	}
	return log
}

func readingOf(capture, tunnel string) captureReading {
	return captureReading{capture: capture, tunnel: tunnel, node: "worker-2", address: captureNode, copy: captureCopy,
		guard: captureGuard, tokenBytes: len(captureToken)}
}

func TestJudgeCapture_PassesTunnelTrafficInsideTheCaptureThatHoldsNoToken(t *testing.T) {
	scan := scanCapture(t, tunnelTraffic()...)
	reading := readingOf(captureLogOf(captureNode, scan, captureStarted+30, 0),
		tunnelLogOf(captureCopy, "200", captureStarted+3, captureStarted+5))

	lines, err := judgeCapture(reading)

	require.NoError(t, err)
	said := strings.Join(lines, "\n")
	assert.Contains(t, said, "worker-2")
	assert.Contains(t, said, "eth1")
	assert.Contains(t, said, "2 tunnels")
	assert.Contains(t, said, "2 packets carrying 1200 bytes to the guard pod", "the bytes the copy pod sent the guard pod")
	assert.Contains(t, said, "2 packets carrying 1200 bytes back", "the bytes the guard pod sent the copy pod")
	assert.NotContains(t, said, captureToken[strings.LastIndex(captureToken, ".")+1:])
}

func TestJudgeCapture_FailsACaptureHoldingTheTokenWithoutQuotingIt(t *testing.T) {
	guard := netip.MustParseAddr(captureGuard.ip)
	signature := captureToken[strings.LastIndex(captureToken, ".")+1:]
	request := []byte("CONNECT public:443 HTTP/1.1\r\nProxy-Authorization: Bearer " + captureToken + "\r\n\r\n")
	half := len(request) / 2
	for _, c := range []struct {
		what   string
		frames [][]byte
		want   string
	}{
		{"the token whole in one packet", [][]byte{vxlanFrame(captureCopy, guard, request)}, "whole"},
		{"the token's signature alone", [][]byte{vxlanFrame(captureCopy, guard, []byte("bad signature "+signature))}, "signature"},
		{"the token split across two packets", [][]byte{vxlanFrame(captureCopy, guard, request[:half]),
			vxlanFrame(captureCopy, guard, request[half:])}, "across packets"},
	} {
		t.Run(c.what, func(t *testing.T) {
			frames := append(tunnelTraffic(), c.frames...)
			reading := readingOf(captureLogOf(captureNode, scanCapture(t, frames...), captureStarted+30, 0),
				tunnelLogOf(captureCopy, "200", captureStarted+3))

			_, err := judgeCapture(reading)

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
			assert.Contains(t, err.Error(), "token")
			assert.NotContains(t, err.Error(), signature, "the refusal never quotes the token")
		})
	}
}

func TestJudgeCapture_FailsACaptureThatCannotShowTheTunnelAndNamesWhy(t *testing.T) {
	guard := netip.MustParseAddr(captureGuard.ip)
	traffic := scanCapture(t, tunnelTraffic()...)
	tunnels := tunnelLogOf(captureCopy, "200", captureStarted+3, captureStarted+5)
	for _, c := range []struct {
		what            string
		capture, tunnel string
		want            string
	}{
		{"a capture tool that failed", "capture failed opening a packet socket: Operation not permitted\n" + scanCapture(t), tunnels,
			"opening a packet socket"},
		{"a capture that never started", traffic + fmt.Sprintf("capture ended %d packets 40 dropped 0\n", captureStarted+30), tunnels,
			"never started"},
		{"a capture that never ended", fmt.Sprintf("capture started %d interface eth1 address %s\n", captureStarted, captureNode) + traffic,
			tunnels, "never ended"},
		{"a capture whose scan never finished", fmt.Sprintf("capture started %d interface eth1 address %s\ncapture ended %d packets 40 dropped 0\n",
			captureStarted, captureNode, captureStarted+30), tunnels, "scan"},
		{"an empty capture", captureLogOf(captureNode, scanCapture(t), captureStarted+30, 0), tunnels, "holds no packet"},
		{"a capture seeing no traffic between the copy and the guard",
			captureLogOf(captureNode, scanCapture(t, vxlanFrame(otherPod, guard, noise(900))), captureStarted+30, 0), tunnels,
			"no packet between the copy pod"},
		{"a capture on another node's interface", captureLogOf(netip.MustParseAddr("10.0.1.5"), traffic, captureStarted+30, 0), tunnels,
			"10.0.1.5"},
		{"a capture that ended before the tunnels opened", captureLogOf(captureNode, traffic, captureStarted+2, 0), tunnels, "no tunnel"},
		{"a capture that dropped packets", captureLogOf(captureNode, traffic, captureStarted+30, 3), tunnels, "dropped 3"},
		{"a copy that sent fewer bytes than its token", captureLogOf(captureNode,
			scanCapture(t, vxlanFrame(captureCopy, guard, noise(100)), vxlanFrame(guard, captureCopy, noise(100))), captureStarted+30, 0),
			tunnels, "fewer"},
		{"tunnels the guard refused", captureLogOf(captureNode, traffic, captureStarted+30, 0),
			tunnelLogOf(captureCopy, "403", captureStarted+3), "no tunnel"},
		{"a tunnel pod at another address", captureLogOf(captureNode, traffic, captureStarted+30, 0),
			tunnelLogOf(otherPod, "200", captureStarted+3), otherPod.String()},
	} {
		t.Run(c.what, func(t *testing.T) {
			lines, err := judgeCapture(readingOf(c.capture, c.tunnel))

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
			assert.NotContains(t, strings.Join(lines, "\n"), "no packet held", "a capture that shows nothing claims no clean result")
		})
	}
}

func TestCaptureScript_FailsNamingTheAddressNoInterfaceHolds(t *testing.T) {
	absent := netip.MustParseAddr("192.0.2.1")
	needles := t.TempDir()
	for name, value := range tokenNeedles(captureToken) {
		require.NoError(t, os.WriteFile(filepath.Join(needles, name), []byte(value), 0o600))
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", captureScript(absent, 1, needles, captureCopy, netip.MustParseAddr(captureGuard.ip)))

	out, ran := cmd.CombinedOutput()
	_, err := judgeCapture(readingOf(string(out), tunnelLogOf(captureCopy, "200", captureStarted+3)))

	require.Error(t, ran, "the capture exits non-zero; it printed:\n%s", out)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no interface holds the address 192.0.2.1")
}

func TestPickCaptureNodes_PutsTheCopyOnAnotherNodeThatTakesWorkloads(t *testing.T) {
	spread := []guardPod{{name: "guard-a", ip: "10.244.0.12", node: "worker-1"}, {name: "guard-b", ip: "10.244.1.12", node: "worker-2"}}
	together := []guardPod{{name: "guard-a", ip: "10.244.0.12", node: "worker-1"}, {name: "guard-b", ip: "10.244.0.13", node: "worker-1"}}

	for name, c := range map[string]struct {
		pods  []guardPod
		nodes []string
		copy  string
	}{
		"guard pods on two nodes":                         {spread, []string{"worker-1", "worker-2"}, "worker-2"},
		"guard pods on one node beside a free worker":     {together, []string{"worker-1", "worker-2"}, "worker-2"},
		"the guard's node missing from the workload list": {together, []string{"worker-3"}, "worker-3"},
	} {
		t.Run(name, func(t *testing.T) {
			guard, node, err := pickCaptureNodes(c.pods, c.nodes)

			require.NoError(t, err)
			assert.Equal(t, c.pods[0], guard)
			assert.Equal(t, c.copy, node)
		})
	}
}

func TestPickCaptureNodes_FailsNamingTheRerunWhenNoOtherNodeTakesWorkloads(t *testing.T) {
	together := []guardPod{{name: "guard-a", ip: "10.244.0.12", node: "worker-1"}, {name: "guard-b", ip: "10.244.0.13", node: "worker-1"}}

	_, _, alone := pickCaptureNodes(together, []string{"worker-1"})
	_, _, none := pickCaptureNodes(together, nil)
	_, _, nameless := pickCaptureNodes([]guardPod{{name: "guard-a", ip: "10.244.0.12"}}, []string{"worker-1", "worker-2"})
	_, _, guardless := pickCaptureNodes(nil, []string{"worker-1", "worker-2"})

	for name, err := range map[string]error{"one usable node": alone, "no usable node": none} {
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), "worker-1", name)
		assert.Contains(t, err.Error(), "-every-location", name)
	}
	require.Error(t, nameless)
	assert.Contains(t, nameless.Error(), "guard-a")
	assert.Error(t, guardless)
}

func TestWorkloadNodes_ListsTheReadyNodesThatNoTaintOrCordonKeepsPodsOff(t *testing.T) {
	list := []byte(`{"items":[
	{"metadata":{"name":"control-1"},"spec":{"taints":[{"key":"node-role.kubernetes.io/control-plane","effect":"NoSchedule"}]},
	 "status":{"conditions":[{"type":"Ready","status":"True"}]}},
	{"metadata":{"name":"worker-1"},"spec":{},"status":{"conditions":[{"type":"MemoryPressure","status":"False"},{"type":"Ready","status":"True"}]}},
	{"metadata":{"name":"worker-2"},"spec":{"taints":[{"key":"example.com/prefer-elsewhere","effect":"PreferNoSchedule"}]},
	 "status":{"conditions":[{"type":"Ready","status":"True"}]}},
	{"metadata":{"name":"worker-3"},"spec":{"unschedulable":true},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
	{"metadata":{"name":"worker-4"},"spec":{},"status":{"conditions":[{"type":"Ready","status":"False"}]}},
	{"metadata":{"name":"worker-5"},"spec":{"taints":[{"key":"example.com/draining","effect":"NoExecute"}]},
	 "status":{"conditions":[{"type":"Ready","status":"True"}]}},
	{"metadata":{"name":"worker-6"},"spec":{},"status":{}}]}`)

	nodes, err := workloadNodes(list)
	_, unreadable := workloadNodes([]byte("not json"))

	require.NoError(t, err)
	assert.Equal(t, []string{"worker-1", "worker-2"}, nodes)
	assert.Error(t, unreadable)
}

func TestCaptureJob_ReadsTheCopysNodeInterfaceWithRawPacketsAsItsOnlyPower(t *testing.T) {
	in := inputs{label: "attack-run", toolsImage: testToolsImage}
	agentImage := "registry.example/cilium/cilium:v1.0.0@sha256:dddd"
	var job struct {
		Metadata struct {
			Name, Namespace string
			Labels          map[string]string
		}
		Spec struct {
			BackoffLimit *int `json:"backoffLimit"`
			Template     struct {
				Spec struct {
					HostNetwork                  bool   `json:"hostNetwork"`
					NodeName                     string `json:"nodeName"`
					AutomountServiceAccountToken *bool  `json:"automountServiceAccountToken"`
					Volumes                      []struct {
						Name   string
						Secret struct {
							SecretName string `json:"secretName"`
						}
					}
					Containers []struct {
						Image           string
						Command         []string
						SecurityContext map[string]any `json:"securityContext"`
						VolumeMounts    []struct {
							MountPath string `json:"mountPath"`
							ReadOnly  bool   `json:"readOnly"`
						} `json:"volumeMounts"`
					}
				}
			}
		}
	}

	raw, err := json.Marshal(captureJob(in, "attack-run-capture", agentImage, "worker-2", "true"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &job))

	assert.Equal(t, "kube-system", job.Metadata.Namespace, "the one namespace the kit lets read a node's interface")
	assert.Equal(t, "attack-run", job.Metadata.Labels[loopLabel])
	require.NotNil(t, job.Spec.BackoffLimit)
	assert.Zero(t, *job.Spec.BackoffLimit, "a failed capture is judged, never retried")
	pod := job.Spec.Template.Spec
	assert.True(t, pod.HostNetwork)
	assert.Equal(t, "worker-2", pod.NodeName)
	require.NotNil(t, pod.AutomountServiceAccountToken)
	assert.False(t, *pod.AutomountServiceAccountToken)
	require.Len(t, pod.Containers, 1)
	container := pod.Containers[0]
	assert.Equal(t, agentImage, container.Image, "the Cilium agent's own image, which every node holds")
	assert.Equal(t, []string{"bash", "-c", "true"}, container.Command)
	assert.Equal(t, map[string]any{"runAsUser": float64(0), "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true,
		"capabilities":   map[string]any{"drop": []any{"ALL"}, "add": []any{"NET_RAW"}},
		"seccompProfile": map[string]any{"type": "RuntimeDefault"}}, container.SecurityContext)
	require.Len(t, pod.Volumes, 1)
	assert.Equal(t, captureNeedlesSecret, pod.Volumes[0].Secret.SecretName)
	require.Len(t, container.VolumeMounts, 1)
	assert.Equal(t, captureNeedlesDir, container.VolumeMounts[0].MountPath)
	assert.True(t, container.VolumeMounts[0].ReadOnly)
}

func TestTunnelPod_RunsAsTheCopyOnItsNodeAndPassesEveryPodPolicyOfTheKitThatJudgesTheAttacksNamespace(t *testing.T) {
	in := inputs{label: "attack-run", toolsImage: "ghcr.io/mitstack-eu/talos-cluster-kit-tools:attack-run.bb5dd48190a0@sha256:" + strings.Repeat("a", 64)}
	namespace := map[string]any{"metadata": map[string]any{"name": attackNamespace}}
	var pod map[string]any
	raw, err := json.Marshal(tunnelPod(in, "attack-run-tunnel", "true", "worker-2"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &pod))

	policies := podPolicies(t, attackNamespace)
	require.NotEmpty(t, policies)

	var refused []string
	for name, policy := range policies {
		if !testutil.Admits(t, policy, pod, namespace) {
			refused = append(refused, name)
		}
	}

	assert.Empty(t, refused)
	assert.Equal(t, "Pod", pod["kind"])
	assert.Equal(t, attackNamespace, testutil.Field(t, pod, "metadata", "namespace"))
	assert.Equal(t, egressnames.CopyAccountPrefix+attackBlock, testutil.Field(t, pod, "spec", "serviceAccountName"))
	assert.Equal(t, "worker-2", testutil.Field(t, pod, "spec", "nodeName"))
	assert.Equal(t, false, testutil.Field(t, pod, "spec", "automountServiceAccountToken"))
	volume := testutil.Field(t, pod, "spec", "volumes").([]any)[0]
	assert.Equal(t, captureTokenSecret, testutil.Field(t, volume, "secret", "secretName"))
	container := testutil.Field(t, pod, "spec", "containers").([]any)[0]
	assert.Equal(t, attackTokensDir, testutil.Field(t, container.(map[string]any)["volumeMounts"].([]any)[0], "mountPath"))
	assert.Equal(t, true, testutil.Field(t, container, "securityContext", "runAsNonRoot"))
}

func TestTunnelScript_OpensTunnelsCarryingTheCopysTokenUntilItsTimeRunsOut(t *testing.T) {
	guard := net.JoinHostPort(captureGuard.ip, strconv.Itoa(components.EgressGuardPort))
	stubs, tokens := t.TempDir(), t.TempDir()
	record := filepath.Join(t.TempDir(), "calls")
	stub := "#!/bin/bash\n{ printf '%s\\n' \"$@\"; echo ---; } >> \"$CALLS\"\nprintf '200 000'\nexit 60\n"
	require.NoError(t, os.WriteFile(filepath.Join(stubs, "curl"), []byte(stub), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(tokens, "copy"), []byte(captureToken), 0o600))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", tunnelScript(guard, tokens, "attack-run-tunnel", 2))
	cmd.Env = append(os.Environ(), "PATH="+stubs+":"+os.Getenv("PATH"), "CALLS="+record, "POD_IP="+captureCopy.String())

	out, err := cmd.CombinedOutput()

	require.NoError(t, err, "the script ran; it printed:\n%s", out)
	lines := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
	assert.Equal(t, "pod "+captureCopy.String(), lines[0])
	tunnel := regexp.MustCompile(`^tunnel (\d+\.\d+) (\d+\.\d+) case attack-run-tunnel-\d+ 200 000 60$`)
	require.Greater(t, len(lines), 1, "the script opened a tunnel")
	for _, line := range lines[1:] {
		m := tunnel.FindStringSubmatch(line)
		require.NotNil(t, m, "a tunnel line: %q", line)
		opened, _ := strconv.ParseFloat(m[1], 64)
		closed, _ := strconv.ParseFloat(m[2], 64)
		assert.LessOrEqual(t, opened, closed)
	}
	assert.NotContains(t, string(out), captureToken)
	calls := curlCalls(t, record)
	assert.Len(t, calls, len(lines)-1, "one call a tunnel")
	for _, call := range calls {
		assert.Contains(t, call, "http://"+guard)
		assert.Contains(t, call, "Proxy-Authorization: Bearer "+captureToken)
		assert.Equal(t, tunnelArgs(attackHost("public")), call[len(call)-2:])
		assert.False(t, slices.ContainsFunc(call, skipsTLSCheck), "the tunnel keeps curl's certificate check on: %q", call)
	}
}
