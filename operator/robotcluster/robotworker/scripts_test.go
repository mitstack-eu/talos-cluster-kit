package robotworker

// The image server's build script, run with bash against fake commands and the real zstd.

import (
	"context"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/image"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	imagerSecret = "a cluster key imager printed"
	testRouter   = "10.0.0.1"
	// buildRunLimit ends a run that waits on something no fake ever sends.
	buildRunLimit = 30 * time.Second
)

// buildRun is one run of the build script: the router already leased, a registry that answers, an imager that writes
// the compressed image, and a sleep that fails. overrides replaces any of those fakes.
type buildRun struct {
	tools       *testutil.Tools
	config, out string
	env         []string
}

func newBuildRun(t *testing.T, overrides map[string]string, env ...string) *buildRun {
	fakes := map[string]string{
		"ip":   `[ "$1" != -4 ] || echo "` + testRouter + ` dev enp7s0 src 10.0.0.5 uid 0"`,
		"curl": "",
		"docker": `[ "$1" = run ] || exit 0
echo "` + imagerSecret + `" && echo "` + imagerSecret + `" >&2
for a in "$@"; do
  case $a in *:/out) printf 'metal image' | zstd -q -o "${a%:/out}/metal-amd64.raw.zst" ;; esac
done`,
		"python3": `cp "$7" "$HOME/served"`,
		"sleep":   failingSleep,
	}
	maps.Copy(fakes, overrides)
	tools := testutil.NewTools(t, fakes)
	dir := t.TempDir()
	r := &buildRun{tools: tools, config: filepath.Join(dir, "config.yaml"), out: filepath.Join(dir, "out")}
	writeFile(t, r.config, "a worker configuration")
	netClass := filepath.Join(dir, "net")
	require.NoError(t, os.MkdirAll(filepath.Join(netClass, "enp7s0"), 0o755))
	r.env = tools.Env(append([]string{"SERVE_OUT_DIR=" + r.out, "SERVE_RESOLV_CONF=" + filepath.Join(dir, "resolv.conf"), "SERVE_NET_CLASS=" + netClass}, env...)...)
	return r
}

// run runs the script, ending it and every command it started once buildRunLimit passes.
func (r *buildRun) run(t *testing.T) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), buildRunLimit)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", buildAndServeScript, "build-and-serve", image.PinnedImager, r.config, testRouter,
		"python3", "-I", "serve.py", "10.0.1.2", "8443", "tls.crt", "tls.key", r.out+"/image.raw")
	cmd.Env = r.env
	cmd.WaitDelay = time.Second
	out, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err(), "the build script still ran after %s:\n%s", buildRunLimit, out)
	return string(out), err
}

func TestBuildAndServe_WaitsForTheImagersRegistryThroughCurlsRetriesThenBuildsAndServesTheMetalImage(t *testing.T) {
	registry, _, _ := strings.Cut(image.PinnedImager, "/")
	r := newBuildRun(t, nil)

	output, err := r.run(t)

	require.NoError(t, err, output)
	assert.NotContains(t, output, imagerSecret)
	assert.NoFileExists(t, r.config, "the configuration is deleted once built into the image")
	ask := "curl -sS --proto =https --connect-timeout 5 --max-time 30 --retry 30 --retry-delay 10 --retry-all-errors -o /dev/null https://" + registry + "/v2/"
	pull := "docker pull --quiet " + image.PinnedImager
	assert.Equal(t, []string{"ip route replace default via " + testRouter, ask, pull,
		"docker run --rm --privileged -v /dev:/dev -v " + r.config + ":/in/config.yaml:ro -v " + r.out + ":/out " + image.PinnedImager + " metal --arch amd64 --embedded-config-path /in/config.yaml",
		"python3 -I serve.py 10.0.1.2 8443 tls.crt tls.key " + r.out + "/image.raw",
	}, slices.DeleteFunc(r.tools.Calls(t), func(c string) bool { return strings.HasPrefix(c, "ip -4") }),
		"the registry is asked once with curl's own retries, before the one pull, and no sleep runs")
	served, err := os.ReadFile(filepath.Join(r.tools.Dir, "served"))
	require.NoError(t, err)
	assert.Equal(t, "metal image", string(served), "the image is served decompressed")
}

func TestBuildAndServe_WithNoLeaseYetRoutesOnceTheKernelReportsTheLeasesRoute(t *testing.T) {
	r := newBuildRun(t, map[string]string{
		// The lease lands as the route watch opens, and the watch stays open, as the kernel's does.
		"ip": `case "$*" in
  "-4 -o route get "*) [ ! -e "$HOME/leased" ] || echo "$5 dev enp7s0 src 10.0.0.5 uid 0" ;;
  "-4 -o monitor route") touch "$HOME/leased"; echo "` + testRouter + ` dev enp7s0 proto dhcp scope link"; exec tail -f /dev/null ;;
esac`,
		// The watch runs with no deadline, so the run ends only if the script proceeds on the route event.
		"timeout": `shift; exec "$@"`,
	})

	output, err := r.run(t)

	require.NoError(t, err, "the run failed, as it does when the script runs sleep: %s", output)
	calls := r.tools.Calls(t)
	assert.Contains(t, calls, "timeout 120 ip -4 -o monitor route", "the route watch runs under the default 120-second wait")
	assert.Less(t, slices.Index(calls, "ip -4 -o monitor route"), slices.Index(calls, "ip route replace default via "+testRouter),
		"the default route goes to the router once the lease's route is reported: %v", calls)
}

func TestBuildAndServe_FailsNamingTheWaitThatEndedAndPullsNothing(t *testing.T) {
	registry, _, _ := strings.Cut(image.PinnedImager, "/")
	for name, tc := range map[string]struct {
		fakes   map[string]string
		env     []string
		message string
	}{
		"no lease within the wait": {map[string]string{"ip": `[ "$*" != "-4 -o monitor route" ] || exec tail -f /dev/null`}, []string{"SERVE_ADDRESS_WAIT=1"},
			"the private interface enp7s0 has no route to " + testRouter + " within 1 seconds"},
		"a registry that never answers": {map[string]string{"curl": "exit 28"}, nil, "the registry " + registry + " gave no answer after 30 retries"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newBuildRun(t, tc.fakes, tc.env...)

			output, err := r.run(t)

			require.Error(t, err, output)
			assert.Contains(t, output, tc.message)
			assert.False(t, slices.ContainsFunc(r.tools.Calls(t), func(c string) bool { return strings.HasPrefix(c, "docker") }), "nothing is pulled")
		})
	}
}
