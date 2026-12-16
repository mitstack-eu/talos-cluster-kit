// The Go template's image gate runs the kit's own checks of each image it built, before any push.
package talosclusterkit

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const imageCheck = "scripts/image-check.sh"

// imageCheckStubs puts a go that records each call with the image it was handed, failing one whose arguments hold
// STUB_GO_FAIL, and a docker whose cat answers with the kit's own copy of the script, or with STUB_CAT when that is set.
func imageCheckStubs(t *testing.T) (dir, calls string) {
	t.Helper()
	dir, work := t.TempDir(), t.TempDir()
	calls = filepath.Join(work, "calls")
	goStub := `#!/usr/bin/env bash
printf 'go %s TOOLS_IMAGE=%s RUNNER_IMAGE=%s\n' "$*" "${TOOLS_IMAGE:-}" "${RUNNER_IMAGE:-}" >> "$STUB_CALLS"
if [ -n "${STUB_GO_FAIL:-}" ] && [[ "$*" == *"$STUB_GO_FAIL"* ]]; then exit 1; fi
`
	dockerStub := `#!/usr/bin/env bash
printf 'docker %s\n' "$*" >> "$STUB_CALLS"
last="${*: -1}"
if [ "${*: -2:1}" = cat ]; then
  if [ -n "${STUB_CAT:-}" ]; then echo "$STUB_CAT"; else cat "$(find . -name "$(basename "$last")" -path '*/scripts/*' -not -path '*/testdata/*')"; fi
fi
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go"), []byte(goStub), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte(dockerStub), 0o755))
	return dir, calls
}

func runImageCheck(t *testing.T, ref string, env ...string) (string, []string, error) {
	t.Helper()
	stubs, calls := imageCheckStubs(t)
	check := exec.Command("bash", imageCheck, ref)
	check.Env = append(os.Environ(), "PATH="+stubs+string(os.PathListSeparator)+os.Getenv("PATH"), "STUB_CALLS="+calls)
	check.Env = append(check.Env, env...)
	out, err := check.CombinedOutput()
	raw, _ := os.ReadFile(calls)
	return string(out), strings.Split(strings.TrimSpace(string(raw)), "\n"), err
}

func TestImageCheck_RunsTheToolsImagesSuitesAgainstTheImageTheTemplateBuilt(t *testing.T) {
	const ref = "block-kit-ci/talos-cluster-kit-tools:6778357a4d46"

	out, calls, err := runImageCheck(t, ref)

	require.NoError(t, err, out)
	for _, suite := range []string{
		"test -tags apiserver -count=1 -run ^TestAPIServer_ .",
		"test -tags apiserver,collector -count=1 -run ^TestCollector_ .",
		"test -tags toolsimage -count=1 -run ^TestToolsImage_ .",
	} {
		assert.Contains(t, calls, "go "+suite+" TOOLS_IMAGE="+ref+" RUNNER_IMAGE=", "the check runs `go %s` on the built image", suite)
	}
	assert.Contains(t, calls, "docker run --rm "+ref+" kubescape version", "the check runs each of the image's commands")
}

func TestImageCheck_RunsEverySuiteWhenAnEarlierOneFailsAndThenFails(t *testing.T) {
	const ref = "block-kit-ci/talos-cluster-kit-tools:6778357a4d46"

	out, calls, err := runImageCheck(t, ref, "STUB_GO_FAIL=TestAPIServer_")

	assert.Error(t, err, "a failed suite fails the image gate; output: %s", out)
	assert.Contains(t, calls, "go test -tags apiserver,collector -count=1 -run ^TestCollector_ . TOOLS_IMAGE="+ref+" RUNNER_IMAGE=",
		"the Collector runs even when an earlier suite failed")
}

func TestImageCheck_FailsAToolsImageWhoseCopyOfAScriptDiffersFromTheKits(t *testing.T) {
	out, _, err := runImageCheck(t, "block-kit-ci/talos-cluster-kit-tools:6778357a4d46", "STUB_CAT=echo stale")

	assert.Error(t, err, "an image carrying another report.sh than the kit holds; output: %s", out)
}

func TestImageCheck_RunsTheRunnerImagesSuiteAgainstTheImageTheTemplateBuilt(t *testing.T) {
	const ref = "block-kit-ci/talos-cluster-kit-runner:6778357a4d46"

	out, calls, err := runImageCheck(t, ref)

	require.NoError(t, err, out)
	assert.Equal(t, []string{"go test -tags runnerimage -count=1 -run ^TestRunnerImage_ . TOOLS_IMAGE= RUNNER_IMAGE=" + ref}, calls)
}

func TestImageCheck_RefusesAnImageItHoldsNoCheckFor(t *testing.T) {
	out, _, err := runImageCheck(t, "block-kit-ci/talos-cluster-kit-unknown:6778357a4d46")

	assert.Error(t, err, "an image the kit names no check for; output: %s", out)
}
