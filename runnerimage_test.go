//go:build runnerimage

// The runner image the Go template builds runs as the user a job runs as, and runs every check its tool list
// names, a race-enabled Go test, Docker Compose on a file and the AWS CLI and GitHub CLI releases its pins name, and the kit's constant names its published package.
package talosclusterkit

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
)

// runnerToolList holds one tool per line: its pinned package, a command that succeeds once it is installed, and the
// job that needs it, separated by a bar, so a check may hold a pipe of its own.
const runnerToolList = "runner/tools.txt"

func TestRunnerImage_RunsTheCheckOfEachToolItAddsAsTheRunnerUser(t *testing.T) {
	built := os.Getenv("RUNNER_IMAGE")
	require.NotEmpty(t, built, "RUNNER_IMAGE names the runner image to run, as the Go template's image gate passes it to scripts/image-check.sh")
	list, err := os.ReadFile(runnerToolList)
	require.NoError(t, err, "the runner image's tool list")
	checks := []string{
		`id -un | tee /dev/stderr | grep -qx runner`,
		`aws --version | tee /dev/stderr | grep -q "^aws-cli/${AWSCLI_VERSION:?} "`,
		`gh --version | tee /dev/stderr | grep -q "^gh version ${GH_VERSION:?} "`,
		`cd "$(mktemp -d)" && export PATH="$PATH:/usr/local/go/bin" && go mod init race && printf 'package race\nimport "testing"\nfunc TestRace(*testing.T) {}\n' >race_test.go && go test -race .`,
		`cd "$(mktemp -d)" && printf 'services:\n  web:\n    image: busybox\n' >web.yml && docker compose -f web.yml config | tee /dev/stderr | grep -q 'image: busybox'`,
	}
	for line := range strings.Lines(string(list)) {
		if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		_, rest, _ := strings.Cut(line, "|")
		end := strings.LastIndex(rest, "|")
		require.Positive(t, end, "the tool list's line %q holds a package, a check and the job that needs it", line)
		checks = append(checks, strings.TrimSpace(rest[:end]))
	}
	require.Contains(t, checks, "python3 -c 'import yaml'", "the tool list holds PyYAML's check")

	pins, err := filepath.Glob("runner/*.env")
	require.NoError(t, err)
	require.NotEmpty(t, pins, "the files that pin a tool's release")
	goroot, err := exec.Command("go", "env", "GOROOT").Output()
	require.NoError(t, err, "the Go a job brings, which the image lacks")
	run := []string{"run", "--rm", "-v", strings.TrimSpace(string(goroot)) + ":/usr/local/go:ro"}
	for _, pin := range pins {
		run = append(run, "--env-file", pin)
	}

	results := map[string]string{}
	for _, check := range checks {
		out, err := exec.Command("docker", append(slices.Clone(run), built, "bash", "-c", check)...).CombinedOutput()
		if err != nil {
			results[check] = string(out)
		}
	}

	assert.Empty(t, results, "the checks that failed in %s, each with its output", built)
}

func TestRunnerImage_TheKitsConstantNamesItsPackageByTagAndDigest(t *testing.T) {
	assert.Regexp(t, `^ghcr\.io/mitstack-eu/talos-cluster-kit-runner:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}$`, components.RunnerImage)
}
