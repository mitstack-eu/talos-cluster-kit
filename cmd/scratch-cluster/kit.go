package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// toolsRepository is where the kit's CI pushes the tools image, which need not be the organisation that holds the
// cluster's repository.
var toolsRepository, _, _ = strings.Cut(tools.Image, ":")

var toolsOwner, toolsPackage = path.Base(path.Dir(toolsRepository)), path.Base(toolsRepository)

var imageLine = regexp.MustCompile(`(?m)^const Image = ".*"$`)

var digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// pinToolsImage writes ref into tools.go's Image line, as the release job does in the commit it tags, since the gateway
// serves the tools image only at the digest the render names.
func pinToolsImage(src []byte, ref string) ([]byte, error) {
	if !strings.Contains(ref, "@sha256:") {
		return nil, fmt.Errorf("the tools image %s names no digest, and the gateway serves an image only by its digest", ref)
	}
	if !imageLine.Match(src) {
		return nil, errors.New("tools/tools.go holds no `const Image = \"...\"` line to pin")
	}
	return imageLine.ReplaceAllLiteral(src, []byte(`const Image = "`+ref+`"`)), nil
}

// buildInCommit runs this command again inside the named commit's tree, so the cluster runs that commit's code with
// the tools image the kit's CI built from it.
func buildInCommit(ctx context.Context, in inputs) error {
	gh := newGitHub(in)
	if err := guardOwner(ctx, gh, in.label); err != nil {
		return err
	}
	root, err := output(ctx, "", "git", "rev-parse", "--show-toplevel")
	if err != nil {
		return err
	}
	if in.commit == "" {
		if in.commit, err = output(ctx, root, "git", "rev-parse", "HEAD"); err != nil {
			return err
		}
	}
	if err := in.checkToolsImage(); err != nil {
		return err
	}
	if err := checkPullableWithNoLogin(ctx, in.toolsImage); err != nil {
		return err
	}
	tree, err := checkoutCommit(ctx, root, in)
	if err != nil {
		return err
	}
	toolsFile := filepath.Join(tree, "tools", "tools.go")
	src, err := os.ReadFile(toolsFile)
	if err != nil {
		return err
	}
	pinned, err := pinToolsImage(src, in.toolsImage)
	if err != nil {
		return err
	}
	if err := os.WriteFile(toolsFile, pinned, 0o644); err != nil {
		return err
	}
	command := filepath.Join(tree, "cmd", "scratch-cluster")
	if err := copyCommand(filepath.Join(root, "cmd", "scratch-cluster"), command); err != nil {
		return err
	}
	if err := keepUpdateCheck(root, in); err != nil {
		return err
	}
	say("building the cluster from %s with the tools image %s", in.commit, in.toolsImage)
	// go run puts its own toolchain's bin first on PATH, so "go" is the go that runs this command. The run is a program
	// of its own, since `go run` passes no stop on to the program it starts.
	program := filepath.Join(command, "scratch-cluster")
	for _, cmd := range []*exec.Cmd{
		exec.CommandContext(ctx, "go", "build", "-buildvcs=false", "-o", program, "."),
		stoppable(ctx, program, commitRunArgs(in)...),
	} {
		cmd.Dir, cmd.Stdout, cmd.Stderr = command, os.Stdout, os.Stderr
		cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod")
		if err := cmd.Run(); err != nil {
			return err
		}
	}
	return nil
}

// stoppable is a command that is asked to end once ctx does, and waited for, since it may first have to switch on again
// what it switched off.
func stoppable(ctx context.Context, program string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	return cmd
}

// commitRunArgs are the arguments of the run inside the named commit's tree.
func commitRunArgs(in inputs) []string {
	args := []string{"-label", string(in.label), "-commit", in.commit, "-tools-image", in.toolsImage, "-in-commit-tree"}
	switch {
	case in.harborOnDisk:
		args = append(args, "-harbor-on-disk")
	case in.harbor:
		args = append(args, "-harbor")
	}
	if in.harborSlowPush > 0 {
		args = append(args, "-harbor-slow-push", in.harborSlowPush.String())
	}
	if in.autoscaler {
		args = append(args, "-autoscaler")
	}
	if in.routeKeeper {
		args = append(args, "-route-keeper")
	}
	if in.everyLocation {
		args = append(args, "-every-location")
	}
	if in.telemetry {
		args = append(args, "-telemetry")
	}
	if in.podSecurityRules {
		args = append(args, "-pod-security-rules")
	}
	if len(in.gatewayEgressPorts) > 0 {
		args = append(args, "-gateway-egress-ports", joinPorts(in.gatewayEgressPorts))
	}
	if in.reachHosts != "" {
		args = append(args, "-reach-hosts", in.reachHosts)
	}
	if in.reachHostsNext != "" {
		args = append(args, "-reach-hosts-next", in.reachHostsNext)
	}
	if in.attack {
		args = append(args, "-attack")
	}
	if in.replace != "" {
		args = append(args, "-replace", in.replace)
	}
	if in.callsThroughCluster {
		args = append(args, "-calls-through-cluster")
	}
	args = append(args, outageRunArgs(in)...)
	return args
}

// checkoutCommit keeps one worktree per label, so a rerun on a newer commit moves the same tree and reuses the cluster.
func checkoutCommit(ctx context.Context, root string, in inputs) (string, error) {
	tree := filepath.Join(stateDir(in.label), "kit")
	if _, err := output(ctx, root, "git", "cat-file", "-e", in.commit+"^{commit}"); err != nil {
		if _, err := output(ctx, root, "git", "fetch", "origin", in.commit); err != nil {
			return "", err
		}
	}
	if _, err := os.Stat(tree); err == nil {
		if _, err := output(ctx, tree, "git", "checkout", "--force", "--detach", in.commit); err != nil {
			return "", err
		}
		_, err := output(ctx, tree, "git", "clean", "-fdx")
		return tree, err
	}
	if err := os.MkdirAll(filepath.Dir(tree), 0o700); err != nil {
		return "", err
	}
	_, err := output(ctx, root, "git", "worktree", "add", "--detach", tree, in.commit)
	return tree, err
}

// checkToolsImage refuses any image but the run's own tag for the commit in the kit's package, named by its digest,
// since the run's teardown deletes only that tag there.
func (in inputs) checkToolsImage() error {
	want := toolsRepository + ":" + in.label.toolsTag(in.commit)
	tagged, digest, found := strings.Cut(in.toolsImage, "@")
	if !found || tagged != want || !digestPattern.MatchString(digest) {
		return refuse("-tools-image %s is not %s@sha256:<digest>, the image the kit's CI pushes for the commit %s under the "+
			"run's label in the kit's own package, where the run's teardown deletes it", in.toolsImage, want, in.commit)
	}
	return nil
}

// checkPullableWithNoLogin refuses an image a private package holds, since the nodes pull it with no login.
func checkPullableWithNoLogin(ctx context.Context, ref string) error {
	noLogin, err := os.MkdirTemp("", "scratch-docker-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(noLogin)
	inspect := exec.CommandContext(ctx, "docker", "buildx", "imagetools", "inspect", ref)
	inspect.Env = append(os.Environ(), "DOCKER_CONFIG="+noLogin)
	if out, err := inspect.CombinedOutput(); err != nil {
		return refuse("the tools image %s cannot be pulled with no login, and the nodes pull it with none: make the package %s "+
			"public in the organisation's package settings, then run again (%s)", ref, toolsPackage, bytes.TrimSpace(out))
	}
	return nil
}

// copyCommand copies this command's source into the named commit's tree, which may predate it.
func copyCommand(from, to string) error {
	if err := os.MkdirAll(to, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(from)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || strings.HasSuffix(name, "_test.go") || !strings.HasSuffix(name, ".go") && name != "go.mod" && name != "go.sum" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(from, name))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(to, name), data, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func output(ctx context.Context, dir, name string, args ...string) (string, error) {
	return outputWith(ctx, dir, nil, name, args...)
}

// outputWith adds env to the run's own environment, and no failure repeats it.
func outputWith(ctx context.Context, dir string, env []string, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir, cmd.Env = dir, append(os.Environ(), env...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, bytes.TrimSpace(stderr.Bytes()))
	}
	return strings.TrimSpace(string(out)), nil
}

// stateDir holds the run's worktree, its cluster keys and its kubeconfig, readable by the user alone.
func stateDir(label runLabel) string {
	return filepath.Join(cacheBase(), "scratch-cluster", string(label))
}

// cacheBase is the user's cache directory, where every directory the run keeps on the workstation lies.
func cacheBase() string {
	base, err := os.UserCacheDir()
	if err != nil {
		return os.TempDir()
	}
	return base
}

// memoryDir holds the Scaleway signing config in memory; the cluster's keys stay in stateDir, which only the user can
// read.
const memoryDir = "/dev/shm"

func say(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "scratch-cluster: "+format+"\n", args...)
}
