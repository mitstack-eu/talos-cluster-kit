//go:build dind

// A job's privileged Docker daemon, started in its node's cgroup namespace as containerd starts the dind container
// the scale set renders, runs each container it starts on the cores of its own container alone.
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
	dindCores       = "1"
	dindProbeImage  = "docker.io/library/busybox:1.37.0@sha256:bdf57e528e45e4433820e045b29b4597825a1c9e38353532d90a01445013f82e"
	dindProbeTag    = "talos-cluster-kit-dind-probe:busybox"
	dindReadyLine   = "API listen on /var/run/docker.sock"
	dindReadyWithin = 2 * time.Minute
)

// kubeletVar matches a $(NAME) reference, which the kubelet replaces in a container's command and args from its env.
var kubeletVar = regexp.MustCompile(`\$\(([A-Za-z_][A-Za-z0-9_]*)\)`)

func TestDind_APrivilegedDaemonsContainerRunsOnlyOnTheCoresOfTheDindContainer(t *testing.T) {
	dockerOutput(t, "pull", "--quiet", dindProbeImage)
	dockerOutput(t, "tag", dindProbeImage, dindProbeTag)
	name := startDind(t, renderedDind(t))

	nested := dockerOutput(t, "exec", name, "docker", "run", "--rm", dindProbeTag, "grep", "Cpus_allowed_list", "/proc/self/status")
	after := dockerOutput(t, "exec", name, "docker", "info", "--format", "{{.ServerVersion}}")

	assert.Equal(t, "Cpus_allowed_list:\t"+dindCores, strings.TrimSpace(nested), "the cores a container of the daemon runs on, in a dind container on cores %s", dindCores)
	assert.NotEmpty(t, strings.TrimSpace(after), "an exec into the dind container once its daemon has started a container")
}

// renderedDind is the dind container of a job's pod in the scale set the kit renders with IsolateJobs off.
func renderedDind(t *testing.T) map[string]any {
	t.Helper()
	in := components.RunnerInputs{Organization: "acme-org", Group: "mitstack-shared", ScaleSet: "mitstack-ci",
		RunnerImage: "ghcr.io/actions/actions-runner:2.338.2@sha256:6d0b2d80d80f143f77dcb676e50920100bbb547e39e883454d57f45ab8c31300",
		DindImage:   "docker.io/library/docker:29.10.0-dind@sha256:4bbc7223f81db790097c6dea42fb93e05b8fead4f0431fbe6ccaba6e8473201c",
		MaxRunners:  1, LeaseResource: "runner-token"}
	set, err := components.Default().WithRunners(in, testutil.ToolsImage)
	require.NoError(t, err)
	scaleSet := testutil.Named(t, testutil.Documents(t, testutil.Manifest(t, "mitstack-runner-scale-set", set.Inline).Bytes), "AutoscalingRunnerSet", "mitstack-ci")
	for _, c := range testutil.Field(t, scaleSet, "spec", "template", "spec", "initContainers").([]any) {
		if testutil.Field(t, c, "name") == "dind" {
			return c.(map[string]any)
		}
	}
	require.FailNow(t, "the job's pod renders no dind container")
	return nil
}

// startDind runs the container under Docker as containerd's CRI runs a privileged one, in its node's cgroup
// namespace, and waits until its daemon serves.
func startDind(t *testing.T, dind map[string]any) string {
	t.Helper()
	require.Equal(t, true, testutil.Field(t, dind, "securityContext", "privileged"), "the dind container's privileged flag with IsolateJobs off")
	name := fmt.Sprintf("talos-cluster-kit-dind-%d", time.Now().UnixNano())
	env := map[string]string{}
	run := []string{"run", "-d", "--name", name, "--cpuset-cpus", dindCores, "--privileged", "--cgroupns=host"}
	for _, e := range dind["env"].([]any) {
		key, value := testutil.Field(t, e, "name").(string), testutil.Field(t, e, "value").(string)
		env[key] = value
		run = append(run, "-e", key+"="+value)
	}
	command := kubeletExpanded(dind["command"], env)
	if len(command) > 0 {
		run = append(run, "--entrypoint", command[0])
	}
	run = append(run, testutil.Field(t, dind, "image").(string))
	run = append(run, slices.Concat(command[min(1, len(command)):], kubeletExpanded(dind["args"], env))...)

	dockerOutput(t, run...)
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })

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

func dockerOutput(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", args, out)
	return string(out)
}
