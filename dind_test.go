//go:build dind

// A job's privileged Docker daemon, started in its node's cgroup namespace as containerd starts the dind container
// the scale set renders, runs each container it starts on the cores of its own container alone, shares the job's
// /tmp, gives its containers no search domain of the pod's, and keeps their calls to each other past the mesh's redirect.
package talosclusterkit

import (
	"bufio"
	"context"
	"fmt"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	// dindCores are the cores the dind container holds, fewer than the whole host on any host of two cores or more.
	dindCores = "1"
	// dindProbeImage looks names up through musl, as Alpine does, which stops at a search domain a name server fails on.
	dindProbeImage  = "docker.io/library/busybox:1.37.0-musl@sha256:ab3c17bffe320906cb217e1ef8d840a2c188a4a133b53216f6f10acb6360981d"
	dindProbeTag    = "talos-cluster-kit-dind-probe:busybox"
	dindReadyLine   = "API listen on /var/run/docker.sock"
	dindReadyWithin = 2 * time.Minute
)

// podDNS are the docker run flags of the search domains and the option the kubelet writes into a job pod's resolv.conf.
var podDNS = []string{"--dns-search", components.RunnersNamespace + ".svc.cluster.local", "--dns-search", "svc.cluster.local",
	"--dns-search", "cluster.local", "--dns-option", "ndots:5"}

// kubeletVar matches a $(NAME) reference, which the kubelet replaces in a container's command and args from its env.
var kubeletVar = regexp.MustCompile(`\$\(([A-Za-z_][A-Za-z0-9_]*)\)`)

func TestDind_APrivilegedDaemonsContainerRunsOnlyOnTheCoresOfTheDindContainer(t *testing.T) {
	testutil.Docker(t, "pull", "--quiet", dindProbeImage)
	testutil.Docker(t, "tag", dindProbeImage, dindProbeTag)
	pod := renderedJobPod(t)
	name := startDind(t, pod, emptyDirs(t, pod))

	nested := testutil.Docker(t, "exec", name, "docker", "run", "--rm", dindProbeTag, "grep", "Cpus_allowed_list", "/proc/self/status")

	assert.Equal(t, "Cpus_allowed_list:\t"+dindCores, strings.TrimSpace(nested), "the cores a container of the daemon runs on, in a dind container on cores %s", dindCores)
}

func TestDind_AFileAJobWritesUnderTmpReachesTheContainerItStartsAndBackAndTmpIsStickyAsOnAHostedRunner(t *testing.T) {
	testutil.Docker(t, "pull", "--quiet", dindProbeImage)
	testutil.Docker(t, "tag", dindProbeImage, dindProbeTag)
	pod := renderedJobPod(t)
	volumes := emptyDirs(t, pod)
	startDind(t, pod, volumes)

	mode := runInJob(t, pod, volumes, "stat -c %a /tmp")
	exchanged := runInJob(t, pod, volumes, `mkdir /tmp/shared && echo from-the-job > /tmp/shared/in &&
		docker run --rm -v /tmp/shared:/m `+dindProbeTag+` sh -c 'cat /m/in && echo from-a-container > /m/out' && cat /tmp/shared/out`)

	assert.Equal(t, "1777", strings.TrimSpace(mode), "the mode of the job's /tmp, which GitHub's hosted runners keep sticky")
	assert.Equal(t, "from-the-job\nfrom-a-container\n", exchanged, "what a container read of the job's file, then what the job read of the container's")
}

func TestDind_AContainerOnAnInternalNetworkFindsAnotherByNameThoughTheJobsPodHasSearchDomains(t *testing.T) {
	testutil.Docker(t, "pull", "--quiet", dindProbeImage)
	testutil.Docker(t, "tag", dindProbeImage, dindProbeTag)
	pod := renderedJobPod(t)
	name := startDind(t, pod, emptyDirs(t, pod))
	testutil.Docker(t, "exec", name, "docker", "network", "create", "--internal", "inner")
	testutil.Docker(t, "exec", name, "docker", "run", "-d", "--name", "srv", "--network", "inner", dindProbeTag, "sleep", "600")
	podResolvConf := testutil.Docker(t, "exec", name, "cat", "/etc/resolv.conf")

	answer, err := exec.Command("docker", "exec", name, "docker", "run", "--rm", "--network", "inner", dindProbeTag,
		"sh", "-c", "cat /etc/resolv.conf && ping -c 1 -W 5 srv").CombinedOutput()

	require.Contains(t, podResolvConf, "search "+components.RunnersNamespace+".svc.cluster.local", "the resolv.conf of the job's pod")
	assert.NoError(t, err, "a musl container on an internal network looks up srv, a container beside it: %s", answer)
}

func TestDind_AContainersCallToAnotherOnItsNetworkSkipsTheMeshsRedirectOfTheBridge(t *testing.T) {
	testutil.Docker(t, "pull", "--quiet", dindProbeImage)
	testutil.Docker(t, "tag", dindProbeImage, dindProbeTag)
	pod := renderedJobPod(t)
	name := startDind(t, pod, emptyDirs(t, pod))
	// Istio's own rule for a rerouted interface, here to a port nobody listens on, so a redirected call is refused.
	testutil.Docker(t, "exec", name, "iptables", "-t", "nat", "-I", "PREROUTING", "-i", "br-+", "-p", "tcp", "-j", "REDIRECT", "--to-ports", "15001")
	testutil.Docker(t, "exec", name, "docker", "network", "create", "own")
	testutil.Docker(t, "exec", name, "docker", "run", "-d", "--name", "srv", "--hostname", "srv", "--network", "own", dindProbeTag, "httpd", "-f", "-p", "8080", "-h", "/etc")
	require.NotEmpty(t, testutil.Docker(t, "exec", name, "cat", "/proc/sys/net/bridge/bridge-nf-call-iptables"), "the kernel can send a bridge's own traffic through iptables, or this test proves nothing")

	answer, err := exec.Command("docker", "exec", name, "docker", "run", "--rm", "--network", "own", dindProbeTag,
		"wget", "-T", "10", "-qO-", "http://srv:8080/hostname").CombinedOutput()

	assert.NoError(t, err, "a container calls srv, a container beside it: %s", answer)
	assert.Equal(t, "srv\n", string(answer), "what the container beside it answered")
}

// renderedJobPod is the pod of a small job in the scale set the kit renders with IsolateJobs off.
func renderedJobPod(t *testing.T) any {
	t.Helper()
	set, err := components.Default().WithRunners(runnerInputs(), testutil.ToolsImage)
	require.NoError(t, err)
	scaleSet := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "mitstack-runner-scale-set", set.Inline).Bytes), "AutoscalingRunnerSet", "mitstack-ci")
	return testutil.Field(t, scaleSet, "spec", "template", "spec")
}

// emptyDirs is a Docker volume for each volume of the pod, by the pod's name for it, which root owns with mode 0777 as
// the kubelet makes an emptyDir.
func emptyDirs(t *testing.T, pod any) map[string]string {
	t.Helper()
	volumes := map[string]string{}
	for _, v := range testutil.Field(t, pod, "volumes").([]any) {
		require.Contains(t, v, "emptyDir", "a volume of the job's pod")
		name := testutil.Field(t, v, "name").(string)
		volumes[name] = fmt.Sprintf("talos-cluster-kit-dind-%s-%d", name, time.Now().UnixNano())
		testutil.Docker(t, "volume", "create", volumes[name])
		t.Cleanup(func() { _ = exec.Command("docker", "volume", "rm", volumes[name]).Run() })
		testutil.Docker(t, "run", "--rm", "-v", volumes[name]+":/volume", dindProbeTag, "chmod", "0777", "/volume")
	}
	return volumes
}

// environmentAndMounts are the docker run flags of the container's environment and of each volume it mounts.
func environmentAndMounts(t *testing.T, container any, volumes map[string]string) []string {
	t.Helper()
	var flags []string
	for key, value := range testutil.ContainerEnv(t, container) {
		flags = append(flags, "-e", key+"="+value)
	}
	for _, mount := range testutil.Field(t, container, "volumeMounts").([]any) {
		volume := volumes[testutil.Field(t, mount, "name").(string)]
		// Without nocopy Docker gives an empty volume the mode of the image's own folder, which the kubelet never does.
		flags = append(flags, "-v", fmt.Sprintf("%s:%v:nocopy", volume, testutil.Field(t, mount, "mountPath")))
	}
	return flags
}

// runInJob runs script as a step of the job would: as the runner image's own user, on the runner container's mounts.
func runInJob(t *testing.T, pod any, volumes map[string]string, script string) string {
	t.Helper()
	runner := testutil.Item(t, pod, "runner", "containers")
	image := testutil.Field(t, runner, "image").(string)
	testutil.Docker(t, "pull", "--quiet", image)
	run := append([]string{"run", "--rm", "--entrypoint", "bash"}, environmentAndMounts(t, runner, volumes)...)
	return testutil.Docker(t, append(run, image, "-c", script)...)
}

// startDind runs the pod's dind container under Docker as containerd's CRI runs a privileged one, in its node's cgroup
// namespace, runs its postStart hook as the kubelet does, and waits until its daemon serves.
func startDind(t *testing.T, pod any, volumes map[string]string) string {
	t.Helper()
	dind := testutil.Item(t, pod, "dind", "initContainers")
	require.Equal(t, true, testutil.Field(t, dind, "securityContext", "privileged"), "the dind container's privileged flag with IsolateJobs off")
	name := fmt.Sprintf("talos-cluster-kit-dind-%d", time.Now().UnixNano())
	env := testutil.ContainerEnv(t, dind)
	run := []string{"run", "-d", "--name", name, "--cpuset-cpus", dindCores, "--privileged", "--cgroupns=host"}
	run = append(run, podDNS...)
	run = append(run, environmentAndMounts(t, dind, volumes)...)
	command := kubeletExpanded(dind["command"], env)
	if len(command) > 0 {
		run = append(run, "--entrypoint", command[0])
	}
	run = append(run, testutil.Field(t, dind, "image").(string))
	run = append(run, slices.Concat(command[min(1, len(command)):], kubeletExpanded(dind["args"], env))...)

	testutil.Docker(t, run...)
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", name).Run() })
	if dind["lifecycle"] != nil {
		hook := []string{"exec", name}
		for _, word := range testutil.Field(t, dind, "lifecycle", "postStart", "exec", "command").([]any) {
			hook = append(hook, word.(string))
		}
		testutil.Docker(t, hook...)
	}

	waitForLogLine(t, name, dindReadyLine)
	load := exec.Command("sh", "-c", `docker save "$1" | docker exec -i "$2" docker load`, "sh", dindProbeTag, name)
	out, err := load.CombinedOutput()
	require.NoError(t, err, "loading %s into the daemon: %s", dindProbeTag, out)
	return name
}

func kubeletExpanded(list any, env map[string]string) []string {
	items, _ := list.([]any)
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = kubeletVar.ReplaceAllStringFunc(item.(string), func(ref string) string {
			if value, ok := env[kubeletVar.FindStringSubmatch(ref)[1]]; ok {
				return value
			}
			return ref
		})
	}
	return out
}

// waitForLogLine follows the container's log until a line holds want, so the wait ends on the daemon's own signal.
func waitForLogLine(t *testing.T, name, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), dindReadyWithin)
	defer cancel()
	logs := exec.CommandContext(ctx, "docker", "logs", "--follow", name)
	stream, err := logs.StdoutPipe()
	require.NoError(t, err)
	logs.Stderr = logs.Stdout
	require.NoError(t, logs.Start())
	defer func() { _ = logs.Process.Kill(); _ = logs.Wait() }()
	var seen []string
	for scanner := bufio.NewScanner(stream); scanner.Scan(); {
		if strings.Contains(scanner.Text(), want) {
			return
		}
		seen = append(seen, scanner.Text())
	}
	require.FailNow(t, "the daemon never served", "no line holding %q within %s; its log:\n%s", want, dindReadyWithin, strings.Join(seen, "\n"))
}
