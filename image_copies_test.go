// scripts/image-copies.sh copies each image of another registry the kit pins to GitHub, and says when one has no copy.
package talosclusterkit

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	kittools "github.com/mitstack-eu/talos-cluster-kit/tools"
)

const imageCopiesRun = `exec bash scripts/image-copies.sh "$@"`

const (
	onQuay       = "quay.io/acme/tool:v1@sha256:11"
	onQuayCopy   = "ghcr.io/example/images:tool@sha256:11"
	onDocker     = "docker.io/acme/base:v2@sha256:22"
	onDockerCopy = "ghcr.io/example/images:base@sha256:22"
	copier       = "quay.io/skopeo/stable:v1@sha256:33"
	copierCopy   = "ghcr.io/example/images:skopeo@sha256:33"
	onGitHub     = "ghcr.io/acme/own:v3@sha256:44"
)

// fakeGo stands in for go run ./cmd/image-copies, which prints a pair for each image it is asked for or for all.
const fakeGo = `
[ "$1 $2" = "run ./cmd/image-copies" ] || exit 9
shift 2
for ref in "${@:-` + onQuay + " " + copier + " " + onDocker + `}"; do
  for one in $ref; do
    case $one in
      ` + onQuay + `) echo "$one ` + onQuayCopy + `" ;;
      ` + onDocker + `) echo "$one ` + onDockerCopy + `" ;;
      ` + copier + `) echo "$one ` + copierCopy + `" ;;
      *) echo "$one $one" ;;
    esac
  done
done`

// runImageCopies runs the script with a docker that finds the held copies and the copier's, and fails a call naming failing.
func runImageCopies(t *testing.T, held, failing string, args ...string) (out string, err error, calls string) {
	t.Helper()
	docker := `
case "$*" in
  "buildx imagetools inspect --raw "*) case " ` + copierCopy + " " + held + ` " in *" $5 "*) echo '{}' ;; *) echo "$5: not found" >&2; exit 1 ;; esac ;;
  "login "*) cat > /dev/null ;;
  pull*) echo "a line of docker's own" ;;
esac
if [ -n "` + failing + `" ]; then case "$*" in *"` + failing + `"*) echo refused >&2; exit 1 ;; esac; fi`
	tools := testutil.NewTools(t, map[string]string{"go": fakeGo, "docker": docker})
	out, err = testutil.RunBash(t, imageCopiesRun, tools.Env("REGISTRY_TOKEN=secret-token", "GITHUB_ACTOR=ci", "HOME="+t.TempDir()), args...)
	return out, err, strings.Join(tools.Calls(t), "\n")
}

func TestImageCopies_CopyCopiesEachMissingImageWholeByItsDigestAndSkipsOneAlreadyThere(t *testing.T) {
	out, err, calls := runImageCopies(t, onQuayCopy, "", "copy")

	require.NoError(t, err, out)
	assert.Regexp(t, `docker run .* `+copierCopy+` copy --all --preserve-digests --retry-times 3 docker://docker\.io/acme/base@sha256:22 docker://ghcr\.io/example/images:base(\n|$)`, calls)
	assert.NotContains(t, calls, "docker://ghcr.io/example/images:tool", "the package holds this image already")
	assert.Contains(t, calls, "docker login ghcr.io")
	assert.NotContains(t, calls+out, "secret-token", "the token reaches docker through its input alone")
}

func TestImageCopies_CopyGoesOnPastAFailedImageAndThenFailsNamingIt(t *testing.T) {
	out, err, calls := runImageCopies(t, "", "docker://quay.io/acme/tool@sha256:11", "copy")

	require.Error(t, err)
	assert.Contains(t, out, "::error::"+onQuay)
	assert.Contains(t, calls, "docker://ghcr.io/example/images:base", "one refused image keeps no other from its copy")
}

func TestImageCopies_CheckRefusesAPinWithNoCopyAndSaysHowToMakeOne(t *testing.T) {
	out, err, calls := runImageCopies(t, onDockerCopy, "", "check")

	require.Error(t, err)
	assert.Contains(t, out, "::error::"+onQuay)
	assert.Contains(t, out, "copy_images", "it names the dispatch that makes the copy")
	assert.Contains(t, out, "public", "it says a new package starts private")
	assert.NotContains(t, out, "::error::"+onDocker, "this image has its copy")
	assert.NotContains(t, calls, "docker login", "a gateway pulls with no login, so the check does too")

	out, err, _ = runImageCopies(t, onQuayCopy+" "+onDockerCopy, "", "check")
	assert.NoError(t, err, out)
}

func TestImageCopies_CheckOnlyWarnsOfAMissingCopyOfAnImageTheBaseCommitPinnedToo(t *testing.T) {
	pinnedBefore, pinnedNow := kittools.Pin("TALOS_HCLOUD_INSTALLER"), "docker.io/acme/new:v2@sha256:"+strings.Repeat("5e", 32)
	tools := testutil.NewTools(t, map[string]string{
		"go":     "echo '" + pinnedBefore + " missing-copy'; echo '" + pinnedNow + " missing-copy'",
		"docker": "echo not found >&2; exit 1",
	})

	out, err := testutil.RunBash(t, imageCopiesRun, tools.Env(), "check", "HEAD")

	require.Error(t, err, "the new pin fails the check")
	assert.Contains(t, out, "::warning::"+pinnedBefore)
	assert.Contains(t, out, "::error::"+pinnedNow)
}

func TestImageCopies_CheckAsksAgainAfterAFailedRequestAndNeverCallsAnUnansweredOneAMissingCopy(t *testing.T) {
	for name, c := range map[string]struct {
		refusals string
		passes   bool
	}{
		"the registry fails twice, then answers": {"2", true},
		"the registry never answers":             {"9", false},
	} {
		t.Run(name, func(t *testing.T) {
			tools := testutil.NewTools(t, map[string]string{
				"go": "echo '" + onQuay + " " + onQuayCopy + "'",
				"docker": `asked=$(cat "$HOME/asked" 2> /dev/null || echo 0)
echo $((asked + 1)) > "$HOME/asked"
[ "$asked" -ge ` + c.refusals + ` ] || { echo "unexpected status from HEAD request: 503 Service Unavailable" >&2; exit 1; }`,
			})

			out, err := testutil.RunBash(t, imageCopiesRun, tools.Env("HOME="+t.TempDir()), "check")

			assert.NotContains(t, out, "copy_images", "no answer is no proof that the copy is missing")
			if c.passes {
				assert.NoError(t, err, out)
				return
			}
			require.Error(t, err)
			assert.Contains(t, out, "::error::"+onQuay)
			assert.Contains(t, out, "503 Service Unavailable")
		})
	}
}

func TestImageCopies_SourceAndPullNameTheCopyAndFallBackToTheImageItselfOnlyWhileItHasNone(t *testing.T) {
	for name, c := range map[string]struct {
		verb, ref, held, want string
		pulls                 bool
	}{
		"the source of a copied image":     {"source", onQuay, onQuayCopy, onQuayCopy, false},
		"the source of an uncopied image":  {"source", onQuay, "", onQuay, false},
		"the source of an image on GitHub": {"source", onGitHub, "", onGitHub, false},
		"a pull of a copied image":         {"pull", onQuay, onQuayCopy, onQuayCopy, true},
		"a pull of an uncopied image":      {"pull", onQuay, "", onQuay, true},
		"a pull of an image on GitHub":     {"pull", onGitHub, "", onGitHub, true},
	} {
		t.Run(name, func(t *testing.T) {
			out, err, calls := runImageCopies(t, c.held, "", c.verb, c.ref)

			require.NoError(t, err, out)
			lines := strings.Split(strings.TrimSpace(out), "\n")
			assert.Equal(t, c.want, lines[len(lines)-1], "the reference it prints: %s", out)
			assert.Equal(t, c.want == c.ref && c.ref != onGitHub, strings.Contains(out, "::warning::"+c.ref), "it warns of an image with no copy: %s", out)
			assert.Equal(t, c.pulls, strings.Contains(calls, "docker pull --platform linux/amd64 "+c.want), "the platform nodes run: %s", calls)
		})
	}
}

func TestImageCopies_PullFailsWhenTheImageItselfDoesNotPull(t *testing.T) {
	out, err, _ := runImageCopies(t, "", "pull", "pull", onQuay)

	require.Error(t, err)
	assert.Contains(t, out, "refused")
}
