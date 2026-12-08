package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
)

const toolsPackage = "talos-cluster-kit-tools"

var imageLine = regexp.MustCompile(`(?m)^const Image = ".*"$`)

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

// buildInCommit checks out the named commit beside the checkout, builds and pushes its tools image, pins it, and runs
// this command again inside that tree, so the cluster runs the named commit's code with its own tools.
func buildInCommit(ctx context.Context, in inputs) error {
	gh := newGitHub(in)
	if err := guardOwner(ctx, gh); err != nil {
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
	tree, err := checkoutCommit(ctx, root, in)
	if err != nil {
		return err
	}
	ref, err := pushToolsImage(ctx, tree, in)
	if err != nil {
		return err
	}
	toolsFile := filepath.Join(tree, "tools", "tools.go")
	src, err := os.ReadFile(toolsFile)
	if err != nil {
		return err
	}
	pinned, err := pinToolsImage(src, ref)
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
	args := []string{"run", ".", "-label", string(in.label), "-commit", in.commit, "-tools-image", ref}
	if in.harbor {
		args = append(args, "-harbor")
	}
	say("building the cluster from %s with the tools image %s", in.commit, ref)
	cmd := exec.CommandContext(ctx, filepath.Join(runtime.GOROOT(), "bin", "go"), args...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = command, os.Stdout, os.Stderr
	cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod")
	return cmd.Run()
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

// pushToolsImage pushes the tree's tools image to the test organisation and refuses one a node cannot pull with no login.
func pushToolsImage(ctx context.Context, tree string, in inputs) (string, error) {
	login, err := os.MkdirTemp(shm(), "scratch-docker-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(login)
	env := append(os.Environ(), "DOCKER_CONFIG="+login)
	cmd := exec.CommandContext(ctx, "docker", "login", "ghcr.io", "-u", "scratch", "--password-stdin")
	cmd.Env, cmd.Stdin = env, strings.NewReader(in.githubToken)
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("docker login to ghcr.io with %s: %s", keyGitHubToken, out)
	}
	image := "ghcr.io/" + strings.ToLower(in.githubOwner) + "/" + toolsPackage + ":" + in.label.toolsTag(in.commit)
	metadata := filepath.Join(login, "build.json")
	say("building and pushing the tools image %s", image)
	build := exec.CommandContext(ctx, "docker", "buildx", "build", "--push", "--metadata-file", metadata,
		"-t", image, "-f", "tools/Dockerfile", ".")
	build.Dir, build.Env, build.Stdout, build.Stderr = tree, env, os.Stderr, os.Stderr
	if err := build.Run(); err != nil {
		return "", fmt.Errorf("building the tools image: %w", err)
	}
	raw, err := os.ReadFile(metadata)
	if err != nil {
		return "", err
	}
	var built struct {
		Digest string `json:"containerimage.digest"`
	}
	if err := json.Unmarshal(raw, &built); err != nil || built.Digest == "" {
		return "", fmt.Errorf("the build named no digest: %s", raw)
	}
	ref := image + "@" + built.Digest
	anonymous := exec.CommandContext(ctx, "docker", "buildx", "imagetools", "inspect", ref)
	anonymous.Env = append(os.Environ(), "DOCKER_CONFIG="+filepath.Join(login, "none"))
	if out, err := anonymous.CombinedOutput(); err != nil {
		return "", refuse("the tools image %s cannot be pulled with no login, and the nodes pull it with none: make the package %s "+
			"public in the organisation's package settings, then run again (%s)", ref, toolsPackage, bytes.TrimSpace(out))
	}
	return ref, nil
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
		if e.IsDir() || strings.HasSuffix(name, "_test.go") || !(strings.HasSuffix(name, ".go") || name == "go.mod" || name == "go.sum") {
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
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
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
	base, err := os.UserCacheDir()
	if err != nil {
		base = os.TempDir()
	}
	return filepath.Join(base, "scratch-cluster", string(label))
}

// shm keeps a file holding a credential in memory, where it never reaches a disk.
func shm() string {
	if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
		return "/dev/shm"
	}
	return os.TempDir()
}

func say(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "scratch-cluster: "+format+"\n", args...)
}
