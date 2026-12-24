// The Go template's image gate runs the kit's own checks of each image it built, before any push.
package talosclusterkit

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const imageCheck = "scripts/image-check.sh"

// runImageCheck checks ref with a go that logs each run as ran with the images it was handed, failing one whose
// arguments hold STUB_GO_FAIL, and a docker whose cat answers with the kit's own copy of the script, or STUB_CAT when
// set, and which fails a command whose arguments hold STUB_DOCKER_FAIL.
func runImageCheck(t *testing.T, ref string, env ...string) (string, []string, error) {
	t.Helper()
	tools := testutil.NewTools(t, map[string]string{
		"ran": "",
		"go": `ran "$* TOOLS_IMAGE=${TOOLS_IMAGE:-} RUNNER_IMAGE=${RUNNER_IMAGE:-}"
[ -z "${STUB_GO_FAIL:-}" ] || [[ "$*" != *"$STUB_GO_FAIL"* ]]`,
		"docker": `[ -z "${STUB_DOCKER_FAIL:-}" ] || [[ "$*" != *"$STUB_DOCKER_FAIL"* ]] || exit 1
[ "${*: -2:1}" = cat ] || exit 0
if [ -n "${STUB_CAT:-}" ]; then echo "$STUB_CAT"; else cat "$(find . -name "$(basename "${*: -1}")" -path '*/scripts/*' -not -path '*/testdata/*')"; fi`,
	})
	out, err := testutil.RunBash(t, `bash `+imageCheck+` "$1"`, tools.Env(env...), ref)
	return out, tools.Calls(t), err
}

const toolsImageRef = "block-kit-ci/talos-cluster-kit-tools:6778357a4d46"

func TestImageCheck_RunsTheToolsImagesSuitesAgainstTheImageTheTemplateBuilt(t *testing.T) {
	out, calls, err := runImageCheck(t, toolsImageRef)

	require.NoError(t, err, out)
	for _, suite := range []string{
		"-tags apiserver -count=1 -timeout 20m -run ^TestAPIServer_ .",
		"-tags apiserver,collector -count=1 -timeout 20m -run ^TestCollector_ .",
		"-tags toolsimage -count=1 -timeout 20m -run ^TestToolsImage_ .",
	} {
		assert.Contains(t, calls, "ran test "+suite+" TOOLS_IMAGE="+toolsImageRef+" RUNNER_IMAGE=", "the check runs `go test %s` on the built image", suite)
	}
	assert.Contains(t, calls, "docker run --rm "+toolsImageRef+" kubescape version", "the check runs each of the image's commands")
}

// Every check runs even after one fails, so one run reports them all, and any failure fails the image gate.
func TestImageCheck_RunsEveryCheckAndThenFailsOnAFailedSuiteCommandOrAnotherCopyOfAScript(t *testing.T) {
	for name, env := range map[string]string{
		"a failed suite":           "STUB_GO_FAIL=TestAPIServer_",
		"a failed command":         "STUB_DOCKER_FAIL=kubescape version",
		"another copy of a script": "STUB_CAT=echo stale",
	} {
		out, calls, err := runImageCheck(t, toolsImageRef, env)

		assert.Error(t, err, "the image gate passed %s; output: %s", name, out)
		assert.Contains(t, calls, "ran test -tags apiserver,collector -count=1 -timeout 20m -run ^TestCollector_ . TOOLS_IMAGE="+toolsImageRef+" RUNNER_IMAGE=",
			"the Collector runs after %s", name)
	}
}

func TestImageCheck_RunsTheRunnerImagesSuiteAgainstTheImageTheTemplateBuilt(t *testing.T) {
	const ref = "block-kit-ci/talos-cluster-kit-runner:6778357a4d46"

	out, calls, err := runImageCheck(t, ref)

	require.NoError(t, err, out)
	assert.Equal(t, []string{"go test -tags runnerimage -count=1 -timeout 20m -run ^TestRunnerImage_ .", "ran test -tags runnerimage -count=1 -timeout 20m -run ^TestRunnerImage_ . TOOLS_IMAGE= RUNNER_IMAGE=" + ref}, calls)
}

func TestImageCheck_RefusesAnImageItHoldsNoCheckFor(t *testing.T) {
	out, _, err := runImageCheck(t, "block-kit-ci/talos-cluster-kit-unknown:6778357a4d46")

	assert.Error(t, err, "an image the kit names no check for; output: %s", out)
}
