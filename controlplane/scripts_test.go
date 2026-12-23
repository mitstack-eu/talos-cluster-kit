package controlplane_test

// The builder's, the gateway's and the cluster's scripts, run with bash against fake commands that log each call.

import (
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testImager = "ghcr.io/siderolabs/imager:v1.14.4@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// imagerPeakBytes is the most imager v1.14.4 held in /out building an hcloud image: its whole raw disk, before compressing it.
const imagerPeakBytes = 4426580 * 1024

// testPrivateInterface is the builder's one ethernet interface, its private network's, as a cpx32 names it.
const testPrivateInterface = "enp7s0"

// fakeLoader is the dynamic loader fake ldd names for every program, and fakeLibraries the libraries it names.
const fakeLoader = "ld-linux-x86-64.so.2"

var fakeLibraries = []string{"libtinfo.so.6", "liblzma.so.5", "libc.so.6"}

// buildFakes stand in for the builder's commands, docker run failing as imager does when /out lies on a tmpfs smaller
// than imagerPeakBytes, fsfreeze turning every fake left on the disk into a recorder, sleep recording what the disk and
// the sysrq trigger held when it ran, ip finding no route to the router on the private interface until it has been
// asked more than FAKE_LEASE_AFTER times, and FAKE_FAILING naming one to fail.
func buildFakes(imagerExit int) map[string]string {
	exit := strconv.Itoa(imagerExit)
	return map[string]string{
		"ip": `if [ "$*" = "-4 -o route get ` + controlplane.RouterAddress + `" ]; then
  if [ "$(grep -c '^ip -4 -o route get ' "$(dirname "$0")/calls.log")" -le "${FAKE_LEASE_AFTER:-0}" ]; then
    echo "RTNETLINK answers: Network is unreachable" >&2
    exit 2
  fi
  echo "` + controlplane.RouterAddress + ` dev ` + testPrivateInterface + ` src 10.0.0.4 uid 0"
fi`,
		"mountpoint": "exit 1",
		"mount":      `printf '%s %s\n' "${@: -1}" "${4#size=}" >> "$(dirname "$0")/tmpfs"`,
		"sync":       "",
		"fsfreeze": `find "$BUILD_WORK_DIR" -type f > "$HOME/tmpfs-at-freeze"
for fake in "$HOME"/*; do
  if [ -f "$fake" ] && [ -x "$fake" ] && [ "$fake" != "$0" ]; then
    printf '#!/bin/sh\necho "$0" >> "$HOME/ran-after-freeze"\nexit 1\n' > "$fake"
  fi
done`,
		"ldd": `printf '\tlinux-vdso.so.1 (0x00007ffcc3563000)\n'
case ${1##*/} in
  bash) printf '\tlibtinfo.so.6 => %s/lib/libtinfo.so.6 (0x00007f87e5459000)\n' "$HOME" ;;
  zstd) printf '\tliblzma.so.5 => %s/lib/liblzma.so.5 (0x00007f87e5254000)\n' "$HOME" ;;
esac
[ "${FAKE_FAILING:-}" != ldd ] || printf '\tlibmissing.so.1 => not found\n'
printf '\tlibc.so.6 => %s/lib/libc.so.6 (0x00007f87e4e92000)\n\t%s/` + fakeLoader + ` (0x00005574bf12e000)\n' "$HOME" "$HOME"`,
		fakeLoader: `printf '%s\n' "${LC_ALL-unset}" >> "$HOME/loader-locales"
while [ "$#" -gt 0 ]; do
  case $1 in
    --library-path) shift 2 ;;
    --*) shift ;;
    *) break ;;
  esac
done
exec "$@"`,
		"zstd": `echo "zstd: a diagnostic on stderr" >&2
[ "${FAKE_FAILING:-}" != zstd ] || exit 1
cat "$2"`,
		"dd": `echo "dd: a diagnostic on stderr" >&2
[ "${FAKE_FAILING:-}" != dd ] || exit 1
cat > "${BUILD_DISK}"`,
		"sleep": `printf 'disk %s, sysrq-trigger %s\n' "$(cat "$BUILD_DISK")" "$(cat "$BUILD_PROC/sysrq-trigger" 2> /dev/null || echo unwritten)" \
  >> "$HOME/at-pause"`,
		"docker": `if [ "$1" = run ]; then
  out=$(printf '%s\n' "$@" | sed -n 's#^\(.*\):/out$#\1#p')
  cp "$(printf '%s\n' "$@" | sed -n 's#^\(.*\):/in:ro$#\1#p')/config.yaml" "$HOME/imager-config"
  echo "every key of the cluster"
  [ ` + exit + ` -eq 0 ] || exit ` + exit + `
  while read -r target size; do
    case "$out/" in "$target"/*)
      [ "$(numfmt --from=iec "${size^^}")" -ge ` + strconv.Itoa(imagerPeakBytes) + ` ] ||
        { echo "write /out/hcloud-amd64.raw: no space left on device"; exit 7; } ;;
    esac
  done < <(cat "$(dirname "$0")/tmpfs" 2> /dev/null)
  printf 'talos image' > "$out/hcloud-amd64.raw.zst"
fi`,
	}
}

func (r scriptRun) tmpfsTargets(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(r.tools.Dir, "tmpfs"))
	require.NoError(t, err, "the build mounted no tmpfs")
	var targets []string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		targets = append(targets, strings.Fields(line)[0])
	}
	return targets
}

// scriptRun is one run of a script: its output and exit error, its fakes' calls, and its scratch directory.
type scriptRun struct {
	out   string
	err   error
	tools *testutil.Tools
	dir   string
}

func runBuild(t *testing.T, imagerExit int, extraEnv ...string) scriptRun {
	t.Helper()
	return runBuildOf(t, imagerExit, "machine: {token: secret}", nil, extraEnv...)
}

// runBuildOf runs the build on config, with fetch as the hosting set's URL and key pin when it holds them, against a
// gateway mirror that answers at once.
func runBuildOf(t *testing.T, imagerExit int, config string, fetch []string, extraEnv ...string) scriptRun {
	t.Helper()
	return runBuildAgainst(t, newGatewayMirror(t, 0), imagerExit, config, fetch, extraEnv...)
}

// gatewayMirror stands in for the gateway's mirror over TLS, refusing the first unready requests with 503, and
// records for each request whether imager had run and whether the disk had been written.
type gatewayMirror struct {
	server  *httptest.Server
	ca      string
	unready int
	tools   string
	disk    string
	mu      sync.Mutex
	seen    []mirrorRequest
}

type mirrorRequest struct {
	path                      string
	imagerHadRun, diskWritten bool
}

func newGatewayMirror(t *testing.T, unready int) *gatewayMirror {
	t.Helper()
	m := &gatewayMirror{unready: unready}
	m.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		_, imagerErr := os.Stat(filepath.Join(m.tools, "imager-config"))
		_, diskErr := os.Stat(m.disk)
		m.seen = append(m.seen, mirrorRequest{path: r.URL.Path, imagerHadRun: imagerErr == nil, diskWritten: diskErr == nil})
		if len(m.seen) <= m.unready {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(m.server.Close)
	m.ca = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: m.server.Certificate().Raw}))
	return m
}

// watch names the run's fake commands, where imager's record lands, and its disk.
func (m *gatewayMirror) watch(tools, disk string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tools, m.disk = tools, disk
}

func (m *gatewayMirror) requests() []mirrorRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.seen)
}

// rootDocument is the document by which a machine configuration trusts ca under name, as Talos writes it.
func rootDocument(name, ca string) string {
	return "---\napiVersion: v1alpha1\nkind: TrustedRootsConfig\nname: " + name + "\ncertificates: |\n    " +
		strings.ReplaceAll(strings.TrimSuffix(ca, "\n"), "\n", "\n    ") + "\n"
}

// gatewayRoot is the document by which a machine configuration trusts the gateway's CA.
var gatewayRoot = regexp.MustCompile(`---\napiVersion: v1alpha1\nkind: TrustedRootsConfig\nname: mitstack-gateway\ncertificates: \|\n(?:    .*\n)+`)

// runBuildAgainst runs the build against mirror on config, which trusts the CA the mirror's certificate is issued under
// in place of the gateway's.
func runBuildAgainst(t *testing.T, mirror *gatewayMirror, imagerExit int, config string, fetch []string, extraEnv ...string) scriptRun {
	t.Helper()
	config = gatewayRoot.ReplaceAllLiteralString(config, "") + "\n" + rootDocument("mitstack-gateway", mirror.ca)
	return runBuildOn(t, mirror, imagerExit, config, fetch, extraEnv...)
}

// runBuildOn runs the build against mirror on config as it is.
func runBuildOn(t *testing.T, mirror *gatewayMirror, imagerExit int, config string, fetch []string, extraEnv ...string) scriptRun {
	t.Helper()
	dir := t.TempDir()
	tools := testutil.NewTools(t, buildFakes(imagerExit))
	require.NoError(t, os.MkdirAll(filepath.Join(tools.Dir, "lib"), 0o755))
	for _, library := range fakeLibraries {
		require.NoError(t, os.WriteFile(filepath.Join(tools.Dir, "lib", library), []byte(library), 0o644))
	}
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "proc"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "net", testPrivateInterface), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "net", "lo"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "net", "docker0"), 0o755))
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(config), 0o600))
	mirror.watch(tools.Dir, filepath.Join(dir, "disk"))
	env := tools.Env(append([]string{"BUILD_WORK_DIR=" + filepath.Join(dir, "work"), "BUILD_OUT_DIR=" + filepath.Join(dir, "out"),
		"BUILD_DISK=" + filepath.Join(dir, "disk"), "BUILD_RESOLV_CONF=" + filepath.Join(dir, "resolv.conf"),
		"BUILD_PROC=" + filepath.Join(dir, "proc"), "BUILD_PULL_ATTEMPTS=1", "BUILD_NET_CLASS=" + filepath.Join(dir, "net"),
		"BUILD_ADDRESS_WAIT=5", "BUILD_MIRROR_DELAY=1"}, extraEnv...)...)
	args := append([]string{testImager, configPath, controlplane.RouterAddress, mirror.server.URL + "/v2/"}, fetch...)
	out, err := testutil.RunBash(t, shippedBuildImageScript(t), env, args...)
	return scriptRun{out: out, err: err, tools: tools, dir: dir}
}

// shippedBuildImageScript is the build script as the builder's user data carries it, which is what the builder runs.
func shippedBuildImageScript(t *testing.T) string {
	t.Helper()
	data, err := controlplane.BuilderUserData([]byte("machine: {}"))
	require.NoError(t, err)
	return decodeCloudConfig(t, data).file(t, controlplane.BuilderScriptPath).Content
}

// loaderRun is one program the build ran through the loader, with the directory it took the libraries from, and its
// index among the calls.
type loaderRun struct {
	program, libraries string
	inhibitsCache      bool
	call               int
}

func (r scriptRun) loaderRuns(t *testing.T) []loaderRun {
	t.Helper()
	var runs []loaderRun
	for i, call := range r.tools.Calls(t) {
		args, ok := strings.CutPrefix(call, fakeLoader+" ")
		if !ok {
			continue
		}
		run := loaderRun{call: i}
		fields := strings.Fields(args)
		for j := 0; j < len(fields) && run.program == ""; j++ {
			switch {
			case fields[j] == "--inhibit-cache":
				run.inhibitsCache = true
			case fields[j] == "--library-path":
				require.Less(t, j+1, len(fields), "--library-path without a path: %s", call)
				j++
				run.libraries = fields[j]
			case !strings.HasPrefix(fields[j], "--"):
				run.program = fields[j]
			}
		}
		runs = append(runs, run)
	}
	return runs
}

func (r scriptRun) tmpfsAtFreeze(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(r.tools.Dir, "tmpfs-at-freeze"))
	require.NoError(t, err, "the build never froze its root filesystem")
	return strings.Fields(string(data))
}

func (r scriptRun) recorded(name string) string {
	data, _ := os.ReadFile(filepath.Join(r.tools.Dir, name))
	return string(data)
}

func TestBuildImage_RoutesThroughTheGatewayBuildsWritesTheDiskAndPowersOff(t *testing.T) {
	run := runBuild(t, 0)

	require.NoError(t, run.err, run.out)
	dir := run.dir
	calls := run.tools.Calls(t)
	route := slices.Index(calls, "ip route replace default via "+controlplane.RouterAddress)
	require.GreaterOrEqual(t, route, 0, "calls: %v", calls)
	require.Less(t, route+1, len(calls), "calls: %v", calls)
	assert.Equal(t, "docker pull --quiet "+testImager, calls[route+1])
	assert.Contains(t, calls, "docker run --rm --privileged -v /dev:/dev -v "+filepath.Join(dir, "work")+"/in:/in:ro -v "+
		filepath.Join(dir, "out")+":/out "+testImager+" hcloud --arch amd64 --embedded-config-path /in/config.yaml")
	disk, _ := os.ReadFile(filepath.Join(dir, "disk"))
	assert.Equal(t, "talos image", string(disk), "the disk holds the image")
	sysrq, _ := os.ReadFile(filepath.Join(dir, "proc", "sysrq-trigger"))
	assert.Equal(t, "o", string(sysrq), "the builder powers off with the single character the sysrq trigger reads")
	resolv, _ := os.ReadFile(filepath.Join(dir, "resolv.conf"))
	assert.Equal(t, "nameserver 185.12.64.1\nnameserver 185.12.64.2\n", string(resolv))
	assert.NoFileExists(t, filepath.Join(dir, "config.yaml"), "the configuration outlives the build")
	assert.NotContains(t, run.out, "every key of the cluster", "imager's output reached the log")
}

func TestBuildImage_HandsImagerEachSystemExtensionImageItIsGivenAfterThePositionalArguments(t *testing.T) {
	const extension = "ghcr.io/siderolabs/crun:1.29.1@sha256:7806402f908d9dea16e22b55be1ae60d3147853b1a2658bc89804df7d3da1096"

	run := runBuildOf(t, 0, "machine: {token: secret}", []string{"--system-extension-image", extension})

	require.NoError(t, run.err, run.out)
	assert.Contains(t, run.tools.Calls(t), "docker run --rm --privileged -v /dev:/dev -v "+filepath.Join(run.dir, "work")+"/in:/in:ro -v "+
		filepath.Join(run.dir, "out")+":/out "+testImager+" hcloud --arch amd64 --embedded-config-path /in/config.yaml --system-extension-image "+extension)
}

func TestBuildImage_RefusesAnExtensionFlagWithNoImageBeforeRouting(t *testing.T) {
	run := runBuildOf(t, 0, "machine: {token: secret}", []string{"--system-extension-image"})

	require.Error(t, run.err)
	assert.Contains(t, run.out, "--system-extension-image names no image")
	assert.NotContains(t, run.tools.Calls(t), "ip route replace default via "+controlplane.RouterAddress, "the build routed through the gateway")
}

func TestBuildImage_WritesTheDiskOnlyOnceTheGatewaysMirrorAnswersAndBuildsWhileItFills(t *testing.T) {
	mirror := newGatewayMirror(t, 2)

	run := runBuildAgainst(t, mirror, 0, "machine: {token: secret}", nil)

	require.NoError(t, run.err, run.out)
	requests := mirror.requests()
	require.Len(t, requests, 3, "the build asks the mirror until it answers, and no more")
	for i, r := range requests {
		assert.Equal(t, "/v2/", r.path, "request %d", i)
		assert.True(t, r.imagerHadRun, "request %d came before imager ran, so the build waited on the mirror instead of beside it", i)
		assert.False(t, r.diskWritten, "request %d came after the disk was written", i)
	}
	disk, _ := os.ReadFile(filepath.Join(run.dir, "disk"))
	assert.Equal(t, "talos image", string(disk), "the disk holds the image")
	sysrq, _ := os.ReadFile(filepath.Join(run.dir, "proc", "sysrq-trigger"))
	assert.Equal(t, "o", string(sysrq), "the builder powers off once the mirror answers")
}

func TestBuildImage_AMirrorThatNeverAnswersLeavesTheDiskUnwrittenAndTheBuilderRunning(t *testing.T) {
	mirror := newGatewayMirror(t, 1000)

	run := runBuildAgainst(t, mirror, 0, "machine: {token: secret}", nil, "BUILD_MIRROR_ATTEMPTS=1")

	require.Error(t, run.err)
	assert.Contains(t, run.out, "the gateway's mirror at "+mirror.server.URL+"/v2/ did not answer")
	assert.Len(t, mirror.requests(), 2, "the build asks once and retries BUILD_MIRROR_ATTEMPTS times")
	assert.NotContains(t, run.tools.Calls(t), "fsfreeze -f /", "the root filesystem froze before the mirror answered")
	assert.NoFileExists(t, filepath.Join(run.dir, "disk"), "the disk was written before the mirror answered")
	assert.NoFileExists(t, filepath.Join(run.dir, "proc", "sysrq-trigger"), "the builder powered off before the mirror answered")
}

func TestBuildImage_TrustsTheMirrorUnderTheGatewaysCAAndNoOtherRootItsConfigurationNames(t *testing.T) {
	mirror := newGatewayMirror(t, 0)
	ca, err := gateway.NewCA(time.Now(), time.Hour, controlplane.GatewayAddrs())
	require.NoError(t, err)
	config := "machine: {token: secret}\n" + rootDocument("before", mirror.ca) + rootDocument("mitstack-gateway", string(ca.Cert)) + rootDocument("after", mirror.ca)

	run := runBuildOn(t, mirror, 0, config, nil, "BUILD_MIRROR_ATTEMPTS=0")

	require.Error(t, run.err)
	assert.Contains(t, run.out, "curl: (60)", "curl's exit status for a certificate it cannot verify")
	assert.Empty(t, mirror.requests(), "the build sent a request to a mirror whose certificate the gateway's CA did not issue")
	assert.NoFileExists(t, filepath.Join(run.dir, "disk"), "the disk was written on an untrusted mirror's answer")
}

func TestBuildImage_AConfigurationThatNamesNoGatewayCAGetsNoBuildAndIsRemoved(t *testing.T) {
	mirror := newGatewayMirror(t, 0)

	run := runBuildOn(t, mirror, 0, "machine: {token: secret}\n"+rootDocument("other", mirror.ca), nil)

	require.Error(t, run.err)
	assert.Contains(t, run.out, "the configuration names no gateway CA")
	assert.Empty(t, run.recorded("imager-config"), "imager ran without a CA to trust the mirror under")
	assert.NoFileExists(t, filepath.Join(run.dir, "config.yaml"), "the configuration outlives the build on the disk")
	assert.NoFileExists(t, filepath.Join(run.dir, "work", "in", "config.yaml"), "the configuration outlives the build in the tmpfs")
}

func TestBuildImage_WaitsForThePrivateInterfacesLeaseBeforeRoutingThroughTheGateway(t *testing.T) {
	run := runBuild(t, 0, "FAKE_LEASE_AFTER=3")

	require.NoError(t, run.err, run.out)
	calls := run.tools.Calls(t)
	var asked []int
	for i, call := range calls {
		if call == "ip -4 -o route get "+controlplane.RouterAddress {
			asked = append(asked, i)
		}
	}
	route := slices.Index(calls, "ip route replace default via "+controlplane.RouterAddress)
	require.Len(t, asked, 4, "the build asks for the route to the router until the lease gives one: %v", calls)
	assert.Greater(t, route, asked[3], "the build routes through the gateway before the private interface has its lease: %v", calls)
}

func TestBuildImage_APrivateInterfaceWithNoAddressFailsTheBuildNamingIt(t *testing.T) {
	run := runBuild(t, 0, "FAKE_LEASE_AFTER=1000")

	require.Error(t, run.err, run.out)
	assert.Contains(t, run.out, testPrivateInterface, "the failure does not name the interface that got no address")
	calls := run.tools.Calls(t)
	assert.NotContains(t, calls, "ip route replace default via "+controlplane.RouterAddress, "the build routed through a gateway it cannot reach")
	assert.False(t, slices.ContainsFunc(calls, func(call string) bool { return strings.HasPrefix(call, "docker ") }),
		"the build went on to pull imager: %v", calls)
	assert.NoFileExists(t, filepath.Join(run.dir, "proc", "sysrq-trigger"), "the builder powered off")
}

func TestBuildImage_ABuilderWithoutExactlyOneEthernetInterfaceFailsBeforeRouting(t *testing.T) {
	for name, links := range map[string][]string{"none": {"lo"}, "two": {testPrivateInterface, "enp8s0"}} {
		t.Run(name, func(t *testing.T) {
			netClass := t.TempDir()
			for _, link := range links {
				require.NoError(t, os.MkdirAll(filepath.Join(netClass, link), 0o755))
			}

			run := runBuild(t, 0, "BUILD_NET_CLASS="+netClass)

			require.Error(t, run.err, run.out)
			assert.Contains(t, run.out, netClass, "the failure does not name where it looked for the interface")
			calls := run.tools.Calls(t)
			assert.NotContains(t, calls, "ip route replace default via "+controlplane.RouterAddress, "the build routed without knowing its interface")
			assert.False(t, slices.ContainsFunc(calls, func(call string) bool { return strings.HasPrefix(call, "docker ") }),
				"the build went on to pull imager: %v", calls)
		})
	}
}

func TestBuildImage_WritesTheDiskFromATmpfsNeverFromTheDiskItOverwrites(t *testing.T) {
	run := runBuild(t, 0)

	require.NoError(t, run.err, run.out)
	var reads []string
	for _, call := range run.tools.Calls(t) {
		if strings.HasPrefix(call, "zstd ") {
			reads = append(reads, strings.Fields(call)[2])
		}
	}
	require.Len(t, reads, 1, "calls: %v", run.tools.Calls(t))
	assert.True(t, slices.ContainsFunc(run.tmpfsTargets(t), func(target string) bool {
		return strings.HasPrefix(reads[0], target+"/")
	}), "dd writes the image read from %s, outside every tmpfs", reads[0])
	calls := run.tools.Calls(t)
	freeze := slices.Index(calls, "fsfreeze -f /")
	dd := slices.IndexFunc(calls, func(call string) bool { return strings.HasPrefix(call, "dd ") })
	assert.True(t, freeze >= 0 && freeze < dd, "the root filesystem, removed output included, is frozen before dd overwrites the disk: %v", calls)
	assert.NoDirExists(t, filepath.Join(run.dir, "out"), "imager's output outlives the build on the disk dd overwrites")
}

func TestBuildImage_FreezesTheRootThenOverwritesAndPowersOffFromTheTmpfsAlone(t *testing.T) {
	run := runBuild(t, 0)

	require.NoError(t, run.err, run.out)
	calls := run.tools.Calls(t)
	freeze := slices.Index(calls, "fsfreeze -f /")
	require.GreaterOrEqual(t, freeze, 0, "the root filesystem is never frozen: %v", calls)
	runs := run.loaderRuns(t)
	require.Len(t, runs, 4, "the loader runs bash, then zstd and dd, then sleep: %v", calls)
	assert.Equal(t, "bash", filepath.Base(runs[0].program), "the final stage runs in bash: %v", runs)
	assert.ElementsMatch(t, []string{"zstd", "dd"}, []string{filepath.Base(runs[1].program), filepath.Base(runs[2].program)},
		"the final stage pipes zstd into dd: %v", runs)
	assert.Equal(t, "sleep", filepath.Base(runs[3].program), "the final stage pauses after the write: %v", runs)
	atFreeze := run.tmpfsAtFreeze(t)
	for _, loaded := range runs {
		assert.Greater(t, loaded.call, freeze, "%s ran before the freeze: %v", loaded.program, calls)
		assert.Contains(t, atFreeze, loaded.program, "%s was not copied into the tmpfs before the freeze", loaded.program)
		assert.True(t, loaded.inhibitsCache, "the loader may read /etc/ld.so.cache from the disk for %s", loaded.program)
		for _, library := range fakeLibraries {
			assert.Contains(t, atFreeze, filepath.Join(loaded.libraries, library),
				"%s loads its libraries from %s, which held no copy of %s at the freeze", loaded.program, loaded.libraries, library)
		}
	}
	assert.Equal(t, "C\nC\nC\nC\n", run.recorded("loader-locales"),
		"bash, zstd, dd and sleep do not all run in the C locale, which reads no locale file")
	assert.Empty(t, run.recorded("ran-after-freeze"), "programs on the disk ran after the freeze")
	assert.Contains(t, calls, "dd of="+filepath.Join(run.dir, "disk")+" bs=4M oflag=direct conv=fsync status=none")
	assert.False(t, slices.ContainsFunc(calls, func(call string) bool { return strings.HasPrefix(call, "sync ") }),
		"sync ran, which the freeze and conv=fsync make redundant: %v", calls)
	sysrq, _ := os.ReadFile(filepath.Join(run.dir, "proc", "sysrq-trigger"))
	assert.Equal(t, "o", string(sysrq), "the final stage powers the builder off")
	assert.NotContains(t, run.out, "a diagnostic on stderr", "the final stage printed after the freeze")
}

func TestBuildImage_PausesASecondBetweenTheImageWriteAndThePowerOff(t *testing.T) {
	run := runBuild(t, 0)

	require.NoError(t, run.err, run.out)
	assert.Contains(t, run.tools.Calls(t), "sleep 1", "the final stage does not pause for one second")
	assert.Equal(t, "disk talos image, sysrq-trigger unwritten\n", run.recorded("at-pause"),
		"the pause does not come once, after dd wrote the whole image and before the power-off")
}

func TestBuildImage_AFailedOverwriteAfterTheFreezeKeepsTheBuilderRunning(t *testing.T) {
	for _, failing := range []string{"zstd", "dd"} {
		t.Run("a failing "+failing, func(t *testing.T) {
			run := runBuild(t, 0, "FAKE_FAILING="+failing)

			require.Error(t, run.err, run.out)
			assert.Contains(t, run.tools.Calls(t), "fsfreeze -f /", "the build failed before the final stage")
			assert.NoFileExists(t, filepath.Join(run.dir, "proc", "sysrq-trigger"),
				"the builder powered off after a failed overwrite, so the block would snapshot a broken disk")
			assert.NotContains(t, run.out, "a diagnostic on stderr", "the final stage printed after the freeze")
		})
	}
}

func TestBuildImage_ALibraryLddCannotResolveFailsTheBuildBeforeTheFreeze(t *testing.T) {
	run := runBuild(t, 0, "FAKE_FAILING=ldd")

	require.Error(t, run.err)
	assert.Contains(t, run.out, "libmissing.so.1", "the failure does not name the library ldd could not resolve")
	assert.NotContains(t, run.tools.Calls(t), "fsfreeze -f /", "the root filesystem froze with a library the final stage cannot load")
	assert.NoFileExists(t, filepath.Join(run.dir, "proc", "sysrq-trigger"), "the builder powered off")
}

func TestBuildImage_AFailedImagerWritesNothingAndKeepsTheBuilderRunning(t *testing.T) {
	run := runBuild(t, 1)

	require.Error(t, run.err)
	assert.Contains(t, run.out, "imager failed")
	assert.NotContains(t, run.out, "every key of the cluster", "imager's output reached the log")
	assert.NoFileExists(t, filepath.Join(run.dir, "disk"), "the disk was written")
	assert.NoFileExists(t, filepath.Join(run.dir, "proc", "sysrq-trigger"), "the builder powered off")
	for _, call := range run.tools.Calls(t) {
		assert.False(t, strings.HasPrefix(call, "dd "), "dd ran: %s", call)
	}
}

// servingRun starts the serving server's own program with the files and command a hosting install rendered for it,
// on a free local port, and returns the builder's configuration and its fetch pointed there.
func servingRun(t *testing.T) (config string, fetch []string, served string) {
	t.Helper()
	h := newHarness(t, hosting)
	require.NoError(t, h.converge())
	serving := decodeCloudConfig(t, h.cloud.SpecFor(t, controlplane.RoleServing).UserData)
	builder := decodeCloudConfig(t, h.cloud.SpecFor(t, controlplane.RoleBuilder).UserData)
	dir := t.TempDir()
	local := map[string]string{}
	for _, f := range serving.WriteFiles {
		local[f.Path] = filepath.Join(dir, filepath.Base(f.Path))
		require.NoError(t, os.WriteFile(local[f.Path], []byte(serving.file(t, f.Path).Content), 0o600))
	}
	port := testutil.FreePort(t)
	run := slices.Clone(serving.RunCmd[0])
	for i, arg := range run {
		if path, ok := local[arg]; ok {
			run[i] = path
		}
	}
	require.Equal(t, controlplane.BuilderAddress, run[3], "the one client the serving server serves")
	run[3], run[4] = "127.0.0.1", strconv.Itoa(port)
	server := exec.Command(run[0], run[1:]...)
	require.NoError(t, server.Start())
	t.Cleanup(func() { _ = server.Process.Kill(); _ = server.Wait() })
	require.Eventually(t, func() bool {
		conn, err := net.Dial("tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err == nil {
			_ = conn.Close()
		}
		return err == nil
	}, 10*time.Second, 50*time.Millisecond, "the serving server never listened")
	fetch = slices.Clone(builder.RunCmd[0][5:])
	fetch[0] = strings.Replace(fetch[0], controlplane.ServingAddress+":"+strconv.Itoa(serve.DefaultPort), "127.0.0.1:"+strconv.Itoa(port), 1)
	return builder.file(t, controlplane.BuilderConfigPath).Content, fetch, local[controlplane.ServingFile]
}

func TestBuildImage_HandsImagerTheConfigurationWithTheHostingSetTheServingServerServed(t *testing.T) {
	config, fetch, served := servingRun(t)

	run := runBuildOf(t, 0, config, fetch, "BUILD_FETCH_DELAY=1")

	require.NoError(t, run.err, run.out)
	docs := testutil.Documents(t, []byte(run.recorded("imager-config")))
	assert.Subset(t, names(docs), append([]string{"mitstack-node-report", "mitstack-cluster-tokens"}, hostingInline...),
		"the inline manifests imager embeds")
	assert.Equal(t, len(testutil.Documents(t, []byte(config)))+len(hostingInline), len(docs), "documents imager embeds")
	assert.NoFileExists(t, served, "the hosting set outlives its one fetch")
	assert.NoFileExists(t, filepath.Join(run.dir, "work", "in", "hosting.yaml"), "the fetched hosting set outlives the build")
}

func TestBuildImage_AServerThatFailsThePinGetsNoBuildAndTheConfigurationIsRemoved(t *testing.T) {
	config, fetch, served := servingRun(t)
	other, err := serve.NewKey("another server", time.Now())
	require.NoError(t, err)
	fetch[1] = other.Pin

	run := runBuildOf(t, 0, config, fetch, "BUILD_FETCH_ATTEMPTS=0")

	require.Error(t, run.err)
	assert.Contains(t, run.out, "could not fetch the hosting set")
	assert.Empty(t, run.recorded("imager-config"), "imager ran without the hosting set")
	assert.NoFileExists(t, filepath.Join(run.dir, "work", "in", "config.yaml"), "the configuration outlives the failed fetch")
	assert.FileExists(t, served, "the serving server served a client that failed the pin")
}

func TestBootstrapFirstNode_BootstrapsTheAddressWhoseTalosAPIProvesItIsTheClusters(t *testing.T) {
	dir := t.TempDir()
	flows := filepath.Join(dir, "flows.log")
	require.NoError(t, os.WriteFile(flows, []byte(
		"[NEW] udp 17 30 src=10.0.0.6 dst=185.12.64.1 sport=1 dport=53\n"+
			"[NEW] tcp 6 120 src=10.0.0.7 dst=10.0.0.2 sport=2 dport=443\n"+
			"[NEW] tcp 6 120 src=10.0.0.2 dst=10.0.0.7 sport=3 dport=50000\n"), 0o644))
	talosconfig := filepath.Join(dir, "admin-talosconfig")
	require.NoError(t, os.WriteFile(talosconfig, []byte("admin"), 0o600))
	tools := testutil.NewTools(t, map[string]string{
		"talosctl":                 `[ "$4" = 10.0.0.7 ]`,
		"mitstack-talos-bootstrap": `rm -f "$4"`,
	})
	env := tools.Env("BOOTSTRAP_FLOWS_LOG="+flows, "BOOTSTRAP_POLL_SECONDS=0")

	out, err := testutil.RunBash(t, controlplane.BootstrapFirstNodeScript, env, controlplane.SubnetPrefix, controlplane.GatewayAddress, talosconfig, "9999999999")

	require.NoError(t, err, out)
	var bootstraps []string
	for _, call := range tools.Calls(t) {
		if strings.HasPrefix(call, "mitstack-talos-bootstrap") {
			bootstraps = append(bootstraps, call)
		}
	}
	require.Len(t, bootstraps, 1, "bootstraps: %v", tools.Calls(t))
	assert.Contains(t, bootstraps[0], "--node 10.0.0.7 --talosconfig ")
	assert.NoFileExists(t, talosconfig, "the admin talosconfig outlives the bootstrap")
}

func TestBootstrapFirstNode_GivesUpAndDeletesTheTalosconfigOnceItExpires(t *testing.T) {
	dir := t.TempDir()
	talosconfig := filepath.Join(dir, "admin-talosconfig")
	require.NoError(t, os.WriteFile(talosconfig, []byte("admin"), 0o600))
	tools := testutil.NewTools(t, map[string]string{"talosctl": "exit 1", "mitstack-talos-bootstrap": ""})

	out, err := testutil.RunBash(t, controlplane.BootstrapFirstNodeScript, tools.Env("BOOTSTRAP_FLOWS_LOG="+filepath.Join(dir, "none")),
		controlplane.SubnetPrefix, controlplane.GatewayAddress, talosconfig, "1")

	require.Error(t, err)
	assert.Contains(t, out, "before the talosconfig expired")
	assert.NoFileExists(t, talosconfig)
}

// enrolmentAnswer is what the platform answers a first enrolment.
var enrolmentAnswer = map[string]string{"reportToken": "report-token", "repositoryToken": "repository-token", "notificationToken": "notification-token"}

// platform plays the enrolment and renewal routes and the Kubernetes API's Secret patch over one TLS server.
func platform(t *testing.T, enrolStatus int) (*httptest.Server, *[]string) {
	t.Helper()
	return platformAnswering(t, enrolStatus, enrolmentAnswer)
}

// platformAnswering is platform with answer as its enrolment answer.
func platformAnswering(t *testing.T, enrolStatus int, answer map[string]string) (*httptest.Server, *[]string) {
	t.Helper()
	return platformServing(t, enrolStatus, answer, nil)
}

// platformServing is platformAnswering with each of routes, keyed "<method> <path>", answering its own request.
func platformServing(t *testing.T, enrolStatus int, answer map[string]string, routes map[string]http.HandlerFunc) (*httptest.Server, *[]string) {
	t.Helper()
	var seen []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization"))
		if route, ok := routes[r.Method+" "+r.URL.Path]; ok {
			route(w, r)
			return
		}
		switch r.URL.Path {
		case "/v1/cluster-enrolments":
			w.WriteHeader(enrolStatus)
			_ = json.NewEncoder(w).Encode(answer)
		case "/v1/cluster-repository-tokens":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"repositoryToken": "fresh-token",
				"appRepositories": []map[string]string{{"project": "app-orbit", "repoUrl": "https://github.com/acme/orbit", "repositoryToken": "orbit-token"}},
			})
		case accessReviewPath:
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &seen
}

func runClusterTokens(t *testing.T, srv *httptest.Server, verb, token string, extraEnv ...string) scriptRun {
	t.Helper()
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(ca, certPEM(srv), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte(token), 0o600))
	script, err := os.ReadFile(filepath.Join("scripts", "cluster-tokens.sh"))
	require.NoError(t, err)
	tools := testutil.NewTools(t, map[string]string{"jq": recorded(t, "jq"), "curl": recorded(t, "curl"), "sleep": "",
		"date": `[ "$*" = "-u +%s" ] || { echo "date: unexpected arguments $*" >&2; exit 2; }
echo "$FAKE_NOW"`, "kubectl": `case $1 in
  apply) cat > /dev/null ;;
  get)
    case ${SECRETS_PRESENT:-no} in
      yes) ;;
      no) exit 1 ;;
      *) [[ " $SECRETS_PRESENT " == *" $3 "* ]] ;;
    esac ;;
  create)
    for arg in "$@"; do
      case $arg in
        --from-file=*=*) file=${arg#--from-file=}; printf '%s in %s: %s=%s\n' "$4" "$6" "${file%%=*}" "$(cat "${file#*=}")" ;;
        --from-literal=*) printf '%s in %s: %s\n' "$4" "$6" "${arg#--from-literal=}" ;;
      esac >> "$(dirname "$0")/secrets"
    done ;;
  *) cat ;;
esac`})
	env := tools.Env("PLATFORM_URL="+srv.URL, "SUBSCRIPTION_ID="+testSub, "REPO_URL="+testRepoURL, "REPOSITORY_CREDENTIAL=platform-token",
		"TOKEN_FILE="+filepath.Join(dir, "token"), "CURL_CA_BUNDLE="+ca, "KUBE_API="+srv.URL, "KUBE_ACCOUNT_DIR="+dir, "CALL_ATTEMPTS=1",
		"FAKE_NOW="+strconv.FormatInt(leaseNow.Unix(), 10))
	out, err := testutil.RunBash(t, string(script), append(env, extraEnv...), verb)
	return scriptRun{out: out, err: err, tools: tools, dir: dir}
}

// recorded is a fake that runs the system's own command, so its call is logged with its arguments.
func recorded(t *testing.T, command string) string {
	t.Helper()
	path, err := exec.LookPath(command)
	require.NoError(t, err)
	return "exec " + path + ` "$@"`
}

func createdSecrets(t *testing.T, run scriptRun) []string {
	t.Helper()
	var created []string
	for _, call := range run.tools.Calls(t) {
		if strings.HasPrefix(call, "kubectl create secret") {
			created = append(created, strings.Fields(call)[4]+" in "+strings.Fields(call)[6])
		}
	}
	return created
}

// secretKeys lists each key the run's Secrets took from a file or a literal, as "<name> in <namespace>: <key>=<value>".
func secretKeys(t *testing.T, run scriptRun) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(run.tools.Dir, "secrets"))
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

func TestClusterTokens_EnrolSpendsTheEnrolmentTokenAndWritesEachSecret(t *testing.T) {
	srv, seen := platform(t, http.StatusOK)

	run := runClusterTokens(t, srv, "enrol", "enrolment-token")

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []string{"POST /v1/cluster-enrolments Bearer enrolment-token"}, platformCalls(*seen))
	assert.Equal(t, []string{"mitstack-report-token in mitstack-node", "cluster-repository in argocd", "argocd-notifications-secret in argocd"},
		createdSecrets(t, run))
}

// platformCalls keeps the calls a run made to the platform, leaving out those to the Kubernetes API.
func platformCalls(seen []string) []string {
	var calls []string
	for _, call := range seen {
		if strings.HasPrefix(strings.Fields(call)[1], "/v1/") {
			calls = append(calls, call)
		}
	}
	return calls
}

// enrolmentWrites names each Secret an enrolment writes, as "<namespace>/<name>", for each repository credential.
var enrolmentWrites = map[string][]string{
	"platform-token": {"mitstack-node/mitstack-report-token", "argocd/cluster-repository", "argocd/argocd-notifications-secret"},
	"deploy-key":     {"mitstack-node/mitstack-report-token", "argocd/argocd-notifications-secret"},
}

// accessReviews answers the job's access reviews, refusing the one asked as "<verb> <namespace>/<name>" in refused, and
// records each as that string.
func accessReviews(t *testing.T, refused string) (map[string]http.HandlerFunc, *[]string) {
	t.Helper()
	var asked []string
	return map[string]http.HandlerFunc{
		"POST " + accessReviewPath: func(w http.ResponseWriter, r *http.Request) {
			var review map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&review))
			attributes, _ := testutil.Field(t, review, "spec", "resourceAttributes").(map[string]any)
			ask := fmt.Sprintf("%v %v/%v", attributes["verb"], attributes["namespace"], attributes["name"])
			if attributes["group"] != "" || attributes["resource"] != "secrets" {
				ask = fmt.Sprintf("%s of %v.%v", ask, attributes["resource"], attributes["group"])
			}
			asked = append(asked, ask)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": ask != refused}})
		},
	}, &asked
}

func TestClusterTokens_EnrolAsksWhetherItMayCreateAndPatchEachSecretBeforeItSpendsTheToken(t *testing.T) {
	for credential, writes := range enrolmentWrites {
		t.Run(credential, func(t *testing.T) {
			routes, asked := accessReviews(t, "")
			srv, seen := platformServing(t, http.StatusOK, enrolmentAnswer, routes)

			run := runClusterTokens(t, srv, "enrol", "enrolment-token", "REPOSITORY_CREDENTIAL="+credential)

			require.NoError(t, run.err, run.out)
			var want []string
			for _, write := range writes {
				want = append(want, "create "+write, "patch "+write)
			}
			assert.ElementsMatch(t, want, *asked, "a server-side apply that makes a Secret needs create, and one that changes it needs patch")
			enrolment := slices.Index(*seen, "POST /v1/cluster-enrolments Bearer enrolment-token")
			require.GreaterOrEqual(t, enrolment, 0, "the enrolment was asked: %v", *seen)
			assert.Equal(t, len(want), callsOf((*seen)[:enrolment], "POST "+accessReviewPath), "the access reviews asked before the token was spent")
		})
	}
}

func TestClusterTokens_EnrolLeavesTheTokenUnspentWhileTheJobMayNotWriteASecret(t *testing.T) {
	for _, write := range enrolmentWrites["platform-token"] {
		for _, verb := range []string{"create", "patch"} {
			refused := verb + " " + write
			t.Run(refused, func(t *testing.T) {
				routes, _ := accessReviews(t, refused)
				srv, seen := platformServing(t, http.StatusOK, enrolmentAnswer, routes)

				run := runClusterTokens(t, srv, "enrol", "enrolment-token")

				require.Error(t, run.err, "an enrolment that may not %s passed: %s", refused, run.out)
				assert.Zero(t, callsOf(*seen, "POST /v1/cluster-enrolments"), "the token was spent while the job may not %s", refused)
				_, name, _ := strings.Cut(write, "/")
				assert.Contains(t, run.out, name, "the failure names the Secret the job may not write")
				assert.Empty(t, createdSecrets(t, run))
			})
		}
	}
}

func TestClusterTokens_EnrolWritesEachSecretAgainUntilItLandsOrItsRetryWindowEnds(t *testing.T) {
	const notifications = "PATCH /api/v1/namespaces/argocd/secrets/argocd-notifications-secret"
	for _, tc := range []struct {
		name     string
		failures int
		lands    bool
		calls    int
		answerAt string
	}{
		{"an API server that fails the write once", 1, true, 2, "0"},
		{"an API server that fails every write in the window", 100, false, 2, "0"},
		{"a write failed once after the platform answered six seconds into the run, since the window counts from the answer", 1, true, 2, "6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			failures := tc.failures
			var contentTypes, managers []string
			srv, seen := platformServing(t, http.StatusOK, enrolmentAnswer, map[string]http.HandlerFunc{
				notifications: func(w http.ResponseWriter, r *http.Request) {
					contentTypes = append(contentTypes, r.Header.Get("Content-Type"))
					managers = append(managers, r.URL.Query().Get("fieldManager")+" force="+r.URL.Query().Get("force"))
					if failures > 0 {
						failures--
						w.WriteHeader(http.StatusInternalServerError)
						_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Status", "message": "failed calling webhook"})
						return
					}
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Secret"})
				},
			})

			// Bash starts its SECONDS clock at the value the environment gives, which stands in for a slow answer.
			run := runClusterTokens(t, srv, "enrol", "enrolment-token", "LEASE_RETRY_SECONDS=20", "SECONDS="+tc.answerAt)

			assert.Equal(t, tc.calls, callsOf(*seen, notifications),
				"the writes a window of 20 seconds holds: the first, one more a pause of 15 later, and no third 30 seconds in")
			assert.Equal(t, 1, callsOf(*seen, "POST /v1/cluster-enrolments"), "the token is spent once")
			for i := range contentTypes {
				assert.Equal(t, "application/apply-patch+yaml", contentTypes[i], "each write is a server-side apply, so a second attempt writes the same Secret")
				assert.Equal(t, "mitstack-cluster-tokens force=true", managers[i], "the field manager each write applies as")
			}
			assert.NotContains(t, commandsRun(t, run), "sleep", "the run waits between attempts inside curl")
			if tc.lands {
				require.NoError(t, run.err, run.out)
				assert.Contains(t, run.out, "enrolled subscription")
				return
			}
			require.Error(t, run.err, "an enrolment whose Secret never landed passed: %s", run.out)
			assert.Contains(t, run.out, "argocd-notifications-secret", "the failure names the Secret that never landed")
			assert.Contains(t, run.out, "HTTP 500", "the failure names what the last attempt met")
		})
	}
}

func TestClusterTokens_EnrolStoresTheRepositoryTokenForTheAddressItIsGiven(t *testing.T) {
	srv, _ := platform(t, http.StatusOK)

	run := runClusterTokens(t, srv, "enrol", "enrolment-token")

	require.NoError(t, run.err, run.out)
	keys := secretKeys(t, run)
	assert.Contains(t, keys, "cluster-repository in argocd: url="+testRepoURL, "the address Argo CD opens the cluster repository at with the token")
	assert.Contains(t, keys, "cluster-repository in argocd: password=repository-token", "the token the platform issued for the repository")
}

func TestClusterTokens_EnrolGivesArgoCDsWebhookThePlatformAndTheNotificationToken(t *testing.T) {
	for _, credential := range []string{"platform-token", "deploy-key"} {
		t.Run(credential, func(t *testing.T) {
			srv, _ := platform(t, http.StatusOK)

			run := runClusterTokens(t, srv, "enrol", "enrolment-token", "REPOSITORY_CREDENTIAL="+credential)

			require.NoError(t, run.err, run.out)
			keys := secretKeys(t, run)
			assert.Contains(t, keys, "argocd-notifications-secret in argocd: platform-url="+srv.URL, "the $platform-url Argo CD's webhook posts to")
			assert.Contains(t, keys, "argocd-notifications-secret in argocd: platform-token=notification-token", "the $platform-token Argo CD's webhook sends")
		})
	}
}

func TestClusterTokens_EnrolRefusesAnAnswerMissingATokenBeforeWritingAnySecret(t *testing.T) {
	for _, missing := range []string{"reportToken", "repositoryToken", "notificationToken"} {
		t.Run(missing, func(t *testing.T) {
			answer := maps.Clone(enrolmentAnswer)
			delete(answer, missing)
			srv, _ := platformAnswering(t, http.StatusOK, answer)

			run := runClusterTokens(t, srv, "enrol", "enrolment-token")

			require.Error(t, run.err, "an answer without %s enrolled the cluster: %s", missing, run.out)
			assert.Contains(t, run.out, missing, "the failure names the missing token")
			assert.Empty(t, createdSecrets(t, run), "Secrets written from an answer without %s", missing)
		})
	}
}

func TestClusterTokens_EnrolAsksAgainWhenThePlatformClosesTheConnectionUnanswered(t *testing.T) {
	srv, seen := platformServing(t, http.StatusOK, enrolmentAnswer, map[string]http.HandlerFunc{
		"POST /v1/cluster-enrolments": func(w http.ResponseWriter, _ *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if assert.NoError(t, err) {
				_ = conn.Close()
			}
		},
	})

	run := runClusterTokens(t, srv, "enrol", "enrolment-token", "CALL_ATTEMPTS=3")

	require.Error(t, run.err, "an enrolment the platform never answered passed: %s", run.out)
	assert.Contains(t, run.out, "the platform answered 000 to the enrolment")
	assert.Equal(t, 3, callsOf(*seen, "POST /v1/cluster-enrolments"), "an unanswered enrolment is asked CALL_ATTEMPTS times")
	assert.Contains(t, commandsRun(t, run), "sleep", "the run waits before it asks again")
	assert.Empty(t, createdSecrets(t, run))
}

func TestClusterTokens_EnrolTreatsASpentTokenAsEnrolledOnlyWhenItsSecretsExist(t *testing.T) {
	srv, _ := platform(t, http.StatusConflict)

	present := runClusterTokens(t, srv, "enrol", "enrolment-token", "SECRETS_PRESENT=yes")
	missing := runClusterTokens(t, srv, "enrol", "enrolment-token", "SECRETS_PRESENT=no")

	require.NoError(t, present.err, present.out)
	assert.Contains(t, present.out, "enrolled already")
	require.Error(t, missing.err, "a spent token with no Secrets must fail the Job")
	assert.Contains(t, missing.out, "mitstack-report-token")
}

func TestClusterTokens_EnrolFailsASpentTokenWhoseNotificationsSecretIsMissing(t *testing.T) {
	for _, tc := range []struct{ credential, present string }{
		{"platform-token", "mitstack-report-token cluster-repository"},
		{"deploy-key", "mitstack-report-token"},
	} {
		t.Run(tc.credential, func(t *testing.T) {
			srv, _ := platform(t, http.StatusConflict)

			run := runClusterTokens(t, srv, "enrol", "enrolment-token", "REPOSITORY_CREDENTIAL="+tc.credential, "SECRETS_PRESENT="+tc.present)

			require.Error(t, run.err, "a spent token with no notifications Secret passed: %s", run.out)
			assert.Contains(t, run.out, "argocd-notifications-secret")
		})
	}
}

func TestClusterTokens_RenewPatchesEachAppSlicesRepositorySecret(t *testing.T) {
	srv, seen := platform(t, http.StatusOK)

	run := runClusterTokens(t, srv, "renew", "report-token")

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []string{
		"POST /v1/cluster-repository-tokens Bearer report-token",
		"PATCH /api/v1/namespaces/argocd/secrets/cluster-repository Bearer report-token",
		"PATCH /api/v1/namespaces/argocd/secrets/app-repository-orbit Bearer report-token",
	}, *seen)
}

func TestClusterTokens_EnrolOnAClusterThatReadsItsRepositoryWithADeployKeyWritesNoRepositoryCredential(t *testing.T) {
	srv, seen := platform(t, http.StatusOK)

	run := runClusterTokens(t, srv, "enrol", "enrolment-token", "REPOSITORY_CREDENTIAL=deploy-key")
	spent := runClusterTokens(t, srv, "enrol", "enrolment-token", "REPOSITORY_CREDENTIAL=deploy-key", "SECRETS_PRESENT=yes")
	renew := runClusterTokens(t, srv, "renew", "report-token", "REPOSITORY_CREDENTIAL=deploy-key")

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []string{"mitstack-report-token in mitstack-node", "argocd-notifications-secret in argocd"}, createdSecrets(t, run))
	require.NoError(t, spent.err, spent.out)
	require.Error(t, renew.err, "a deploy-key cluster renewed a repository token")
	assert.NotContains(t, *seen, "POST /v1/cluster-repository-tokens Bearer report-token", "the renewal asked the platform")
}

var leaseNow = time.Date(2026, 11, 14, 15, 0, 0, 0, time.UTC)

const (
	pushTokenSecretPath   = "/api/v1/namespaces/kube-system/secrets/mitstack-telemetry-token"
	copiedTokenSecretPath = "/api/v1/namespaces/mitstack-telemetry/secrets/mitstack-telemetry-token"
	nodeJobsPath          = "/apis/batch/v1/namespaces/mitstack-node/jobs"
	accessReviewPath      = "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews"
	accessReviewCall      = "POST " + accessReviewPath + " Bearer " + accountBearer
	reportBearer          = "report-token-5e2b9c"
	accountBearer         = "account-token-81d4f7"
)

// leasedCalls are the calls of a run that leases a token, up to the one that lists its finished Jobs.
var leasedCalls = []string{
	"GET " + pushTokenSecretPath + " Bearer " + accountBearer,
	"POST /v1/cluster-leases Bearer " + reportBearer,
	"PATCH " + pushTokenSecretPath + " Bearer " + accountBearer,
	"PATCH " + copiedTokenSecretPath + " Bearer " + accountBearer,
	accessReviewCall, accessReviewCall,
}

// leaseStandIn is the platform's lease route and the Kubernetes API's push token Secret, recording each ask and patch.
type leaseStandIn struct {
	srv     *httptest.Server
	seen    *[]string
	asks    []map[string]any
	patches []map[string]any
	// copies are the patches of the token Secret the Collector's cluster copy mounts.
	copies []map[string]any
	// refused is the one route, by method and path, the stand-in answers 403.
	refused string
	// unanswered is how many calls of each route, by method and path, the stand-in closes before it answers one.
	unanswered map[string]int
	routes     map[string]http.HandlerFunc
	// jobs is the Job list of mitstack-node, answered under jobsStatus, each Job taking a merge patch under jobPatchStatus.
	jobs           []map[string]any
	jobsStatus     int
	jobPatches     []string
	jobPatchStatus int
	// reviews are the access reviews the job's account posts, answered under reviewStatus and allowed unless denied
	// names the verb.
	reviews      []map[string]any
	reviewStatus int
	denied       map[string]bool
}

// leasePlatform answers a lease with answer under status and holds secret, or no Secret when it is nil.
func leasePlatform(t *testing.T, status int, answer, secret map[string]any) *leaseStandIn {
	t.Helper()
	s := &leaseStandIn{unanswered: map[string]int{}, jobs: []map[string]any{}, jobsStatus: http.StatusOK,
		jobPatchStatus: http.StatusOK, reviewStatus: http.StatusCreated, denied: map[string]bool{}}
	decode := func(r *http.Request) map[string]any {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		return body
	}
	patched := func(patches *[]map[string]any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "application/merge-patch+json", r.Header.Get("Content-Type"))
			patch := decode(r)
			*patches = append(*patches, patch)
			written, _ := patch["stringData"].(map[string]any)
			token, _ := written["token"].(string)
			_ = json.NewEncoder(w).Encode(pushTokenSecret(token, ""))
		}
	}
	s.routes = map[string]http.HandlerFunc{
		"POST " + accessReviewPath: func(w http.ResponseWriter, r *http.Request) {
			review := decode(r)
			s.reviews = append(s.reviews, review)
			verb, _ := testutil.Field(t, review, "spec", "resourceAttributes", "verb").(string)
			w.WriteHeader(s.reviewStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": !s.denied[verb]}})
		},
		"GET " + nodeJobsPath: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(s.jobsStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "JobList", "items": s.jobs})
		},
		"POST /v1/cluster-leases": func(w http.ResponseWriter, r *http.Request) {
			s.asks = append(s.asks, decode(r))
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(answer)
		},
		"GET " + pushTokenSecretPath: func(w http.ResponseWriter, _ *http.Request) {
			if secret == nil {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Status", "reason": "NotFound"})
				return
			}
			_ = json.NewEncoder(w).Encode(secret)
		},
		"PATCH " + pushTokenSecretPath:   patched(&s.patches),
		"PATCH " + copiedTokenSecretPath: patched(&s.copies),
	}
	for route, answers := range s.routes {
		s.routes[route] = func(w http.ResponseWriter, r *http.Request) {
			switch {
			case route == s.refused:
				w.WriteHeader(http.StatusForbidden)
			case s.unanswered[route] > 0:
				s.unanswered[route]--
				conn, _, err := w.(http.Hijacker).Hijack()
				if assert.NoError(t, err) {
					_ = conn.Close()
				}
			default:
				answers(w, r)
			}
		}
	}
	s.srv, s.seen = platformServing(t, http.StatusOK, enrolmentAnswer, s.routes)
	return s
}

// holdJobs adds a Job of the CronJob owner to mitstack-node's Job list for each name, with conditions, a JSON array,
// and spec, each recording a patch of its own path as "<name> <Content-Type> <body>".
func (s *leaseStandIn) holdJobs(t *testing.T, owner, conditions string, spec map[string]any, names ...string) {
	t.Helper()
	var finished []any
	require.NoError(t, json.Unmarshal([]byte(conditions), &finished))
	for _, name := range names {
		s.jobs = append(s.jobs, map[string]any{"apiVersion": "batch/v1", "kind": "Job",
			"metadata": map[string]any{"name": name, "namespace": "mitstack-node",
				"ownerReferences": []any{map[string]any{"apiVersion": "batch/v1", "kind": "CronJob", "name": owner, "controller": true}}},
			"spec": spec, "status": map[string]any{"conditions": finished}})
		s.routes["PATCH "+nodeJobsPath+"/"+name] = func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			s.jobPatches = append(s.jobPatches, name+" "+r.Header.Get("Content-Type")+" "+string(body))
			w.WriteHeader(s.jobPatchStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Job"})
		}
	}
}

// pushTokenSecret is the Collector's token Secret as the Kubernetes API answers it, leaving out each empty value.
func pushTokenSecret(token, expiresAt string) map[string]any {
	metadata := map[string]any{"name": "mitstack-telemetry-token", "namespace": "kube-system"}
	secret := map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": metadata}
	if expiresAt != "" {
		metadata["annotations"] = map[string]any{"mitstack.dev/lease-expires-at": expiresAt}
	}
	if token != "" {
		secret["data"] = map[string]any{"token": base64.StdEncoding.EncodeToString([]byte(token))}
	}
	return secret
}

// leaseAnswer is the platform's answer to a Cockpit lease, in the shape the Cockpit block's lease gives it.
func leaseAnswer(token, expiresAt string) map[string]any {
	export := testutil.TelemetryExport()
	return map[string]any{
		"credential": map[string]any{"otlpTokenHeader": export.TokenHeader, "otlpMetricsEndpoint": export.MetricsEndpoint,
			"otlpLogsEndpoint": export.LogsEndpoint, "token": token, "tokenId": "8d3c1f0e-5a7b-4c2d-9e6f-0a1b2c3d4e5f"},
		"expiresAt": expiresAt,
	}
}

func leaseClock(ahead time.Duration) string {
	return leaseNow.Add(ahead).Format(time.RFC3339)
}

// runLease runs the lease as its job does, with the platform and the resource set, every enrolment setting blank and env
// added.
func runLease(t *testing.T, s *leaseStandIn, env ...string) scriptRun {
	t.Helper()
	account := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(account, "token"), []byte(accountBearer), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(account, "ca.crt"), certPEM(s.srv), 0o644))
	return runClusterTokens(t, s.srv, "lease", reportBearer, append([]string{"LEASE_RESOURCE=" + testutil.TelemetryExport().Resource,
		"KUBE_ACCOUNT_DIR=" + account, "SUBSCRIPTION_ID=", "REPO_URL=", "REPOSITORY_CREDENTIAL=", "CALL_ATTEMPTS="}, env...)...)
}

func commandsRun(t *testing.T, run scriptRun) []string {
	t.Helper()
	var commands []string
	for _, call := range run.tools.Calls(t) {
		commands = append(commands, strings.Fields(call)[0])
	}
	return commands
}

func TestClusterTokens_LeaseWritesThePushTokenAndItsExpiryIntoTheCollectorsSecret(t *testing.T) {
	s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))

	run := runLease(t, s)

	require.NoError(t, run.err, run.out)
	assert.Equal(t, append(slices.Clone(leasedCalls), "GET "+nodeJobsPath+" Bearer "+accountBearer), *s.seen,
		"the report token goes to the platform alone and the job's own account to the Kubernetes API")
	assert.Equal(t, []map[string]any{{"resource": "scaleway.cockpit", "want": map[string]any{"signals": "metrics,logs"}}}, s.asks)
	assert.Equal(t, []map[string]any{{
		"metadata": map[string]any{"annotations": map[string]any{"mitstack.dev/lease-expires-at": leaseClock(23 * time.Hour),
			"mitstack.dev/lease-signals": "metrics,logs"}},
		"stringData": map[string]any{"token": "push-token"},
	}}, s.patches, "one merge patch carrying the token, its expiry and the signals it may write")
	assert.Equal(t, []map[string]any{{"data": pushTokenSecret("push-token", "")["data"]}}, s.copies, "the cluster copy's Secret takes the token this run leased, and no second lease")
}

func TestClusterTokens_LeaseAsksForTracesWhenItsJobNamesThemAndForNothingButTheSignals(t *testing.T) {
	s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))

	run := runLease(t, s, "LEASE_SIGNALS=metrics,logs,traces")

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []map[string]any{{"resource": "scaleway.cockpit", "want": map[string]any{"signals": "metrics,logs,traces"}}}, s.asks,
		"the want names the signals alone, so the Cockpit mints a push token that may only write them")
	require.Len(t, s.patches, 1, "the patches written")
	assert.Equal(t, "metrics,logs,traces", testutil.Field(t, s.patches[0], "metadata", "annotations", "mitstack.dev/lease-signals"))
}

func TestClusterTokens_LeaseRenewsATokenLeasedForOtherSignalsHoweverLongItHasLeft(t *testing.T) {
	for _, tc := range []struct{ name, held, env, signals string }{
		{"a token leased before signals were recorded, now that the Collector exports traces", "", "LEASE_SIGNALS=metrics,logs,traces", "metrics,logs,traces"},
		{"a token for traces, now that the Collector exports none", "metrics,logs,traces", "LEASE_SIGNALS=metrics,logs", "metrics,logs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			secret := pushTokenSecret("push-token", leaseClock(20*time.Hour))
			if tc.held != "" {
				testutil.Field(t, secret, "metadata", "annotations").(map[string]any)["mitstack.dev/lease-signals"] = tc.held
			}
			s := leasePlatform(t, http.StatusOK, leaseAnswer("fresh-push-token", leaseClock(23*time.Hour)), secret)

			run := runLease(t, s, tc.env)

			require.NoError(t, run.err, run.out)
			assert.Equal(t, []map[string]any{{"resource": "scaleway.cockpit", "want": map[string]any{"signals": tc.signals}}}, s.asks,
				"a token that may write other signals than the Collector sends is leased again")
			require.Len(t, s.patches, 1, "the patches written")
			assert.Equal(t, tc.signals, testutil.Field(t, s.patches[0], "metadata", "annotations", "mitstack.dev/lease-signals"))
		})
	}
}

func TestClusterTokens_LeaseRefusesSignalsOutsideTheTwoSetsItKnowsAndAsksForNoLease(t *testing.T) {
	for _, signals := range []string{"traces", "metrics,logs,read", "metrics,logs,traces,profiles", "metrics,logs;id", "metrics,logs,traces\n"} {
		t.Run(strconv.Quote(signals), func(t *testing.T) {
			s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))

			run := runLease(t, s, "LEASE_SIGNALS="+signals)

			require.Error(t, run.err, "LEASE_SIGNALS=%q passed: %s", signals, run.out)
			assert.Contains(t, run.out, "LEASE_SIGNALS", "the failure names the setting")
			assert.Empty(t, s.asks, "a lease asked for signals the job does not know")
			assert.Empty(t, s.patches)
		})
	}
}

func TestClusterTokens_LeaseKeepsATokenWithMoreThanElevenHoursLeftAndGivesItToTheClusterCopy(t *testing.T) {
	s := leasePlatform(t, http.StatusOK, leaseAnswer("fresh-push-token", leaseClock(23*time.Hour)),
		pushTokenSecret("push-token", leaseClock(11*time.Hour+time.Minute)))

	run := runLease(t, s)

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []string{"GET " + pushTokenSecretPath + " Bearer " + accountBearer, "PATCH " + copiedTokenSecretPath + " Bearer " + accountBearer,
		accessReviewCall, accessReviewCall, "GET " + nodeJobsPath + " Bearer " + accountBearer}, *s.seen,
		"a run whose token lasts asks for no lease and, with no finished Job of its own lacking a TTL, writes the cluster copy's Secret alone")
	assert.Equal(t, []map[string]any{{"data": pushTokenSecret("push-token", "")["data"]}}, s.copies, "a cluster copy new to the cluster gets the token its Secret lacks without waiting for a new lease")
}

func TestClusterTokens_LeaseRenewsATokenWithFewerThanElevenHoursLeft(t *testing.T) {
	for _, tc := range []struct{ name, token, expiresAt string }{
		{"eleven hours less a minute left", "push-token", leaseClock(11*time.Hour - time.Minute)},
		{"expired", "push-token", leaseClock(-time.Hour)},
		{"an expiry and no token", "", leaseClock(20 * time.Hour)},
		{"a token and no expiry", "push-token", ""},
		{"an expiry that is no time", "push-token", "tomorrow"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := leasePlatform(t, http.StatusOK, leaseAnswer("fresh-push-token", leaseClock(23*time.Hour)), pushTokenSecret(tc.token, tc.expiresAt))

			run := runLease(t, s)

			require.NoError(t, run.err, run.out)
			assert.Len(t, s.asks, 1, "the leases asked")
			require.Len(t, s.patches, 1, "the patches written")
			assert.Equal(t, map[string]any{"token": "fresh-push-token"}, s.patches[0]["stringData"])
		})
	}
}

func TestClusterTokens_LeaseFailsNamingTheStatusAndWritesNothingWhenThePlatformRefuses(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusNotFound, http.StatusConflict} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			refusal := "the platform's fixed message for " + strconv.Itoa(status)
			s := leasePlatform(t, status, map[string]any{"error": refusal}, pushTokenSecret("", ""))

			run := runLease(t, s)

			require.Error(t, run.err, "a refused lease passed: %s", run.out)
			assert.Contains(t, run.out, strconv.Itoa(status))
			assert.Contains(t, run.out, refusal)
			assert.Len(t, s.asks, 1, "a refused lease is asked once, and the next run is the retry")
			assert.NotContains(t, commandsRun(t, run), "sleep", "the run waited")
			assert.Empty(t, s.patches)
		})
	}
}

// callsOf counts the calls of route, by method and path, among the calls a stand-in saw.
func callsOf(seen []string, route string) int {
	n := 0
	for _, call := range seen {
		if strings.HasPrefix(call, route+" ") {
			n++
		}
	}
	return n
}

func TestClusterTokens_LeaseAsksEachCallAgainThatMetNoAnswerAndWritesThePushToken(t *testing.T) {
	for _, route := range []string{"GET " + pushTokenSecretPath, "POST /v1/cluster-leases", "PATCH " + pushTokenSecretPath, "PATCH " + copiedTokenSecretPath} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))
			s.unanswered[route] = 1

			run := runLease(t, s)

			require.NoError(t, run.err, "a lease whose %s met no answer once: %s", route, run.out)
			assert.Equal(t, 2, callsOf(*s.seen, route), "the calls of %s, the first closed unanswered", route)
			require.Len(t, s.patches, 1, "the patches written")
			assert.Equal(t, map[string]any{"token": "push-token"}, s.patches[0]["stringData"])
			assert.NotContains(t, commandsRun(t, run), "sleep", "the run waits between attempts inside curl, and runs no sleep of its own")
		})
	}
}

func TestClusterTokens_LeaseStopsAskingOnceItsRetryWindowEndsAndFailsNamingWhatTheLastAttemptMet(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		closes bool
		want   string
	}{
		{"a platform that closes every connection unanswered", http.StatusOK, true, "000"},
		{"a platform that answers 502 Bad Gateway", http.StatusBadGateway, false, "502"},
		{"a platform that answers 503 Service Unavailable", http.StatusServiceUnavailable, false, "503"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := leasePlatform(t, tc.status, map[string]any{"error": "the platform's fixed message"}, pushTokenSecret("", ""))
			if tc.closes {
				s.unanswered["POST /v1/cluster-leases"] = 100
			}

			run := runLease(t, s, "LEASE_RETRY_SECONDS=20")

			require.Error(t, run.err, "a lease the platform never granted passed: %s", run.out)
			assert.Contains(t, run.out, "the platform answered "+tc.want+" to the lease")
			assert.Equal(t, 2, callsOf(*s.seen, "POST /v1/cluster-leases"),
				"the asks a window of 20 seconds holds: the first, one more a pause of 15 later, and no third 30 seconds in")
			assert.Empty(t, s.patches)
		})
	}
}

func TestClusterTokens_LeaseRefusesAnAnswerWithoutATokenOrWithAnExpiryPastADayBeforeWritingTheSecret(t *testing.T) {
	noToken := leaseAnswer("", leaseClock(23*time.Hour))
	delete(noToken["credential"].(map[string]any), "token")
	noExpiry := leaseAnswer("push-token", "")
	delete(noExpiry, "expiresAt")
	for _, tc := range []struct {
		name   string
		answer map[string]any
		named  string
	}{
		{"no token", noToken, "token"},
		{"an empty token", leaseAnswer("", leaseClock(23*time.Hour)), "token"},
		{"an expiry a day ahead", leaseAnswer("push-token", leaseClock(24*time.Hour)), "expiresAt"},
		{"an expiry 25 hours ahead", leaseAnswer("push-token", leaseClock(25*time.Hour)), "expiresAt"},
		{"an expiry already past", leaseAnswer("push-token", leaseClock(-time.Minute)), "expiresAt"},
		{"an expiry that is no time", leaseAnswer("push-token", "tomorrow"), "expiresAt"},
		{"no expiry", noExpiry, "expiresAt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := leasePlatform(t, http.StatusOK, tc.answer, pushTokenSecret("", ""))

			run := runLease(t, s)

			require.Error(t, run.err, "an answer with %s was written: %s", tc.name, run.out)
			assert.Contains(t, run.out, tc.named, "the failure names what the answer lacks")
			assert.Empty(t, s.patches, "the Secret was written from an answer with %s", tc.name)
		})
	}
}

func TestClusterTokens_LeaseNeverPrintsThePushTokenOrPutsItOnACommandLine(t *testing.T) {
	const pushToken = "scw-push-7f3a9c2e5b1d4086"
	for _, tc := range []struct {
		name      string
		expiresAt string
	}{
		{"a lease written", leaseClock(23 * time.Hour)},
		{"a lease refused for its expiry", leaseClock(25 * time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := leasePlatform(t, http.StatusOK, leaseAnswer(pushToken, tc.expiresAt), pushTokenSecret("", ""))

			run := runLease(t, s)

			for _, secret := range []string{pushToken, reportBearer, accountBearer} {
				assert.NotContains(t, run.out, secret, "the run printed a token")
				for _, call := range run.tools.Calls(t) {
					assert.NotContains(t, call, secret, "a token on the command line of %s", strings.Fields(call)[0])
				}
			}
		})
	}
}

func TestClusterTokens_LeaseFailsNamingTheSecretItCannotReadAndAsksForNoLease(t *testing.T) {
	s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), nil)

	run := runLease(t, s)

	require.Error(t, run.err, "a lease with no Secret to hold it passed: %s", run.out)
	assert.Contains(t, run.out, "mitstack-telemetry-token")
	assert.Contains(t, run.out, "404")
	assert.Empty(t, s.asks, "a lease asked for a token nothing can hold")
}

func TestClusterTokens_LeaseFailsNamingTheSecretItsNamespaceAndTheStatusWhenEitherSecretRefusesThePatch(t *testing.T) {
	for namespace, path := range map[string]string{"kube-system": pushTokenSecretPath, "mitstack-telemetry": copiedTokenSecretPath} {
		s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))
		s.refused = "PATCH " + path

		run := runLease(t, s)

		require.Error(t, run.err, "a lease whose patch in %s was refused passed: %s", namespace, run.out)
		assert.Contains(t, run.out, "mitstack-telemetry-token in "+namespace+": HTTP 403")
	}
}

const (
	failedRun   = `[{"type": "FailureTarget", "status": "True"}, {"type": "Failed", "status": "True"}]`
	completeRun = `[{"type": "SuccessCriteriaMet", "status": "True"}, {"type": "Complete", "status": "True"}]`
	dayLongTTL  = `{"spec":{"ttlSecondsAfterFinished":86400}}`
)

func TestClusterTokens_LeaseSetsTheDayLongTTLOnItsOwnCronJobsFinishedJobsThatLackOneOnceItsTokenIsWritten(t *testing.T) {
	s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))
	noTTL := map[string]any{"backoffLimit": 0}
	s.holdJobs(t, "mitstack-telemetry-lease", failedRun, noTTL, "mitstack-telemetry-lease-old-failed")
	s.holdJobs(t, "mitstack-telemetry-lease", completeRun, noTTL, "mitstack-telemetry-lease-old-complete")
	s.holdJobs(t, "mitstack-telemetry-lease", `[]`, noTTL, "mitstack-telemetry-lease-running")
	s.holdJobs(t, "mitstack-telemetry-lease", `[{"type": "Failed", "status": "False"}]`, noTTL, "mitstack-telemetry-lease-not-failed")
	s.holdJobs(t, "mitstack-telemetry-lease", failedRun, map[string]any{"ttlSecondsAfterFinished": 86400}, "mitstack-telemetry-lease-with-ttl")
	s.holdJobs(t, "mitstack-repository-token", failedRun, noTTL, "mitstack-repository-token-old")

	run := runLease(t, s)

	require.NoError(t, run.err, run.out)
	assert.Equal(t, append(slices.Clone(leasedCalls), "GET "+nodeJobsPath+" Bearer "+accountBearer,
		"PATCH "+nodeJobsPath+"/mitstack-telemetry-lease-old-failed Bearer "+accountBearer,
		"PATCH "+nodeJobsPath+"/mitstack-telemetry-lease-old-complete Bearer "+accountBearer,
	), *s.seen, "the lease's own work first, then a TTL on its own finished Jobs that lack one, under its own account")
	var asked []any
	for _, review := range s.reviews {
		assert.Equal(t, "SelfSubjectAccessReview", review["kind"])
		attributes := testutil.Field(t, review, "spec", "resourceAttributes").(map[string]any)
		asked = append(asked, attributes["verb"])
		delete(attributes, "verb")
		assert.Equal(t, map[string]any{"group": "batch", "resource": "jobs", "namespace": "mitstack-node"}, attributes)
	}
	assert.Equal(t, []any{"list", "patch"}, asked, "the job asks whether it may make each call its TTL step makes, before the first")
	assert.Equal(t, []string{
		"mitstack-telemetry-lease-old-failed application/merge-patch+json " + dayLongTTL,
		"mitstack-telemetry-lease-old-complete application/merge-patch+json " + dayLongTTL,
	}, s.jobPatches, "each patch sets the one-day TTL and nothing else")
}

func TestClusterTokens_LeaseWritesItsTokenThenEndsNonZeroNamingTheJobsStepThatWasRefused(t *testing.T) {
	for _, tc := range []struct {
		name, want     string
		refuse         func(*leaseStandIn)
		patchesWritten int
	}{
		{"the Job list", "cluster-tokens: could not list the Jobs in mitstack-node, so none gained the one-day TTL: HTTP 403",
			func(s *leaseStandIn) { s.jobsStatus = http.StatusForbidden }, 0},
		{"the TTL patch", "cluster-tokens: could not set the one-day TTL on mitstack-telemetry-lease-old-failed in mitstack-node: HTTP 403",
			func(s *leaseStandIn) { s.jobPatchStatus = http.StatusForbidden }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))
			s.holdJobs(t, "mitstack-telemetry-lease", failedRun, map[string]any{}, "mitstack-telemetry-lease-old-failed")
			tc.refuse(s)

			run := runLease(t, s)

			require.Error(t, run.err, "a lease whose %s was refused passed: %s", tc.name, run.out)
			assert.Len(t, s.patches, 1, "the push token, written before the TTL step")
			assert.Len(t, s.reviews, 2, "the API server answered yes to both questions before refusing %s", tc.name)
			assert.Len(t, s.jobPatches, tc.patchesWritten)
			assert.Contains(t, run.out, tc.want)
		})
	}
}

func TestClusterTokens_LeaseWritesItsTokenAndLeavesItsFinishedJobsToALaterRunWhileItMayNotYetListOrPatchThem(t *testing.T) {
	for _, denied := range [][]string{{"list"}, {"patch"}, {"list", "patch"}} {
		t.Run(strings.Join(denied, " and "), func(t *testing.T) {
			s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))
			s.holdJobs(t, "mitstack-telemetry-lease", failedRun, map[string]any{}, "mitstack-telemetry-lease-old-failed")
			for _, verb := range denied {
				s.denied[verb] = true
			}

			run := runLease(t, s)

			require.NoError(t, run.err, "a run whose right has not arrived ends as its own work ended: %s", run.out)
			assert.Equal(t, leasedCalls, *s.seen, "the run asks both questions, then neither lists nor patches a Job")
			assert.Len(t, s.patches, 1, "the push token, written before the TTL step")
			assert.Contains(t, run.out, "cluster-tokens: this job may not yet list and patch the Jobs in mitstack-node, "+
				"so its finished Jobs gain the one-day TTL on a later run\n")
		})
	}
}

func TestClusterTokens_LeaseWritesItsTokenThenEndsNonZeroWhenItCannotAskWhetherItMayListAndPatchItsJobs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		closes bool
		want   string
	}{
		{"an API server that closes every connection unanswered", http.StatusCreated, true, "000"},
		{"an API server that answers 401 Unauthorized", http.StatusUnauthorized, false, "401"},
		{"an API server that answers 500 Internal Server Error", http.StatusInternalServerError, false, "500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := leasePlatform(t, http.StatusOK, leaseAnswer("push-token", leaseClock(23*time.Hour)), pushTokenSecret("", ""))
			s.holdJobs(t, "mitstack-telemetry-lease", failedRun, map[string]any{}, "mitstack-telemetry-lease-old-failed")
			s.reviewStatus = tc.status
			if tc.closes {
				s.unanswered["POST "+accessReviewPath] = 100
			}

			run := runLease(t, s, "LEASE_RETRY_SECONDS=20")

			require.Error(t, run.err, "a lease that could not ask about its right passed: %s", run.out)
			assert.Len(t, s.patches, 1, "the push token, written before the TTL step")
			assert.Zero(t, callsOf(*s.seen, "GET "+nodeJobsPath), "the Job list, made only once both questions were answered")
			assert.Empty(t, s.jobPatches)
			assert.Contains(t, run.out, "cluster-tokens: could not ask whether this job may list and patch the Jobs in mitstack-node, "+
				"so none gained the one-day TTL: HTTP "+tc.want+"\n")
		})
	}
}

const (
	bucketLeaseResource = "scaleway.backup-bucket"
	leasedAccessKey     = "SCWLEASEDACCESS01"
	leasedSecretKey     = "leased-secret-value"
)

// bucketLeaseAnswer is the platform's answer to a backup bucket's lease, in the shape the storage block's lease gives it.
func bucketLeaseAnswer(accessKey, secretKey, expiresAt string) map[string]any {
	return map[string]any{"credential": map[string]any{"accessKey": accessKey, "secretKey": secretKey, "bucket": "mitstack-backups"},
		"expiresAt": expiresAt}
}

// runBucketLease runs a snapshot Job's lease as its init container does, and gives the key directory it writes to.
func runBucketLease(t *testing.T, s *leaseStandIn, env ...string) (scriptRun, string) {
	t.Helper()
	keys := t.TempDir()
	return runClusterTokens(t, s.srv, "bucket-lease", reportBearer, append([]string{"LEASE_RESOURCE=" + bucketLeaseResource, "LEASE_HOURS=1",
		"LEASE_KEY_DIR=" + keys, "SUBSCRIPTION_ID=", "REPO_URL=", "REPOSITORY_CREDENTIAL=", "CALL_ATTEMPTS="}, env...)...), keys
}

// keyFiles holds each file in dir by name, with its content and permissions.
func keyFiles(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	files := map[string]string{}
	for _, entry := range entries {
		content, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		require.NoError(t, err)
		info, err := entry.Info()
		require.NoError(t, err)
		files[entry.Name()] = info.Mode().Perm().String() + " " + string(content)
	}
	return files
}

func TestClusterTokens_BucketLeaseAsksForTheHoursItIsGivenAndWritesTheKeyForTheSnapshotAlone(t *testing.T) {
	s := leasePlatform(t, http.StatusOK, bucketLeaseAnswer(leasedAccessKey, leasedSecretKey, leaseClock(time.Hour)), nil)

	run, keys := runBucketLease(t, s)

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []string{"POST /v1/cluster-leases Bearer " + reportBearer}, *s.seen, "the one call, to the platform, and none to Kubernetes")
	assert.Equal(t, []map[string]any{{"resource": bucketLeaseResource, "want": map[string]any{"hours": float64(1)}}}, s.asks)
	assert.Equal(t, map[string]string{"accessKey": "-rw------- " + leasedAccessKey, "secretKey": "-rw------- " + leasedSecretKey,
		"expiresAt": "-rw------- " + leaseClock(time.Hour)}, keyFiles(t, keys), "the key's two halves and its expiry, readable by the pod's user alone")
	for _, call := range run.tools.Calls(t) {
		assert.NotContains(t, call, leasedSecretKey, "the key on the command line of %s", strings.Fields(call)[0])
	}
	assert.NotContains(t, run.out, leasedSecretKey, "the run printed the key")
}

func TestClusterTokens_BucketLeaseFailsNamingTheRefusedLeaseAndWritesNoKey(t *testing.T) {
	noSecretKey := bucketLeaseAnswer(leasedAccessKey, leasedSecretKey, leaseClock(time.Hour))
	delete(noSecretKey["credential"].(map[string]any), "secretKey")
	for _, tc := range []struct {
		name   string
		status int
		answer map[string]any
		hours  string
		named  string
		asks   int
	}{
		{"a refusal by the platform", http.StatusConflict, map[string]any{"error": "the resource has no lease operation"}, "1", "409", 1},
		{"a provider that refuses the lease past the retry window", http.StatusBadGateway, map[string]any{"error": "lease not minted"}, "1", "502", 2},
		{"an answer without a secret key", http.StatusOK, noSecretKey, "1", "secretKey", 1},
		{"an empty access key", http.StatusOK, bucketLeaseAnswer("", leasedSecretKey, leaseClock(time.Hour)), "1", "accessKey", 1},
		{"a key living past the hours asked", http.StatusOK, bucketLeaseAnswer(leasedAccessKey, leasedSecretKey, leaseClock(2*time.Hour)), "1", "expiresAt", 1},
		{"a key already expired", http.StatusOK, bucketLeaseAnswer(leasedAccessKey, leasedSecretKey, leaseClock(-time.Minute)), "1", "expiresAt", 1},
		{"hours that are no whole number", http.StatusOK, bucketLeaseAnswer(leasedAccessKey, leasedSecretKey, leaseClock(time.Hour)), "1.5", "LEASE_HOURS", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := leasePlatform(t, tc.status, tc.answer, nil)

			run, keys := runBucketLease(t, s, "LEASE_HOURS="+tc.hours, "LEASE_RETRY_SECONDS=20")

			require.Error(t, run.err, "a refused lease passed: %s", run.out)
			assert.Contains(t, run.out, tc.named, "the failure names what was refused")
			assert.Contains(t, run.out, bucketLeaseResource, "the failure names the lease")
			assert.Len(t, s.asks, tc.asks)
			assert.Empty(t, keyFiles(t, keys), "a refused lease writes no key")
			assert.NotContains(t, run.out, leasedSecretKey, "the run printed the key")
		})
	}
}

// A lease naming the Secret its key goes to asks for a key only once that Secret's key has the hours it must keep or
// fewer left, and refuses hours to keep that are not fewer than the hours it leases for.
func TestClusterTokens_BucketLeaseAsksNothingWhileTheKeysSecretHoldsAKeyWithMoreThanTheHoursToKeepLeft(t *testing.T) {
	for _, tc := range []struct {
		name, keep, key, expiresAt string
		status, asks               int
		refused                    bool
	}{
		{"a minute more than the hours to keep left", "8", "key", leaseClock(8*time.Hour + time.Minute), http.StatusOK, 0, false},
		{"exactly the hours to keep left", "8", "key", leaseClock(8 * time.Hour), http.StatusOK, 1, false},
		{"a minute less than the hours to keep left", "8", "key", leaseClock(8*time.Hour - time.Minute), http.StatusOK, 1, false},
		{"an expiry and no key", "8", "", leaseClock(12 * time.Hour), http.StatusOK, 1, false},
		{"a key and no expiry", "8", "key", "", http.StatusOK, 1, false},
		{"a Secret it may not read", "8", "key", leaseClock(12 * time.Hour), http.StatusForbidden, 0, true},
		{"no hours to keep", "", "key", leaseClock(12 * time.Hour), http.StatusOK, 0, true},
		{"hours to keep as many as the lease's", "12", "key", leaseClock(12 * time.Hour), http.StatusOK, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := leasePlatform(t, http.StatusOK, bucketLeaseAnswer(leasedAccessKey, leasedSecretKey, leaseClock(12*time.Hour)), nil)
			s.routes["GET /api/v1/namespaces/example/secrets/lease-key"] = func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(pushTokenSecret(tc.key, tc.expiresAt))
			}

			run, keys := runBucketLease(t, s, "LEASE_HOURS=12", "LEASE_KEY_SECRET=example/lease-key", "LEASE_KEY_KEEP_HOURS="+tc.keep)

			assert.Equal(t, tc.refused, run.err != nil, run.out)
			assert.Len(t, s.asks, tc.asks)
			assert.Len(t, keyFiles(t, keys), 3*tc.asks, "the files of the key, written only when one was leased")
		})
	}
}

const (
	runnerTokenSecretPath = "/api/v1/namespaces/mitstack-runners/secrets/mitstack-runner-token"
	runnerPodsPath        = "/api/v1/namespaces/mitstack-runners/pods"
	sweepTokenSecretPath  = "/api/v1/namespaces/mitstack-node/secrets/mitstack-runner-sweep-token"
	listenerSelector      = "app.kubernetes.io/component=runner-scale-set-listener"
	runnerLeaseResource   = "github-runner-token"
)

// runnerLeaseStandIn is the platform's lease route and the Kubernetes API's runner token Secret and pods, recording each ask, patch and deletion.
type runnerLeaseStandIn struct {
	srv         *httptest.Server
	seen        *[]string
	asks        []map[string]any
	patches     []map[string]any
	patchTypes  []string
	deletions   []string
	patchStatus int
	sweepStatus int
	sweeps      []map[string]any
}

func runnerLeasePlatform(t *testing.T, status int, answer map[string]any) *runnerLeaseStandIn {
	t.Helper()
	s := &runnerLeaseStandIn{patchStatus: http.StatusOK, sweepStatus: http.StatusOK}
	decode := func(r *http.Request) map[string]any {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		return body
	}
	s.srv, s.seen = platformServing(t, http.StatusOK, enrolmentAnswer, map[string]http.HandlerFunc{
		"POST /v1/cluster-leases": func(w http.ResponseWriter, r *http.Request) {
			s.asks = append(s.asks, decode(r))
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(answer)
		},
		"PATCH " + runnerTokenSecretPath: func(w http.ResponseWriter, r *http.Request) {
			s.patchTypes = append(s.patchTypes, r.Header.Get("Content-Type"))
			s.patches = append(s.patches, decode(r))
			w.WriteHeader(s.patchStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Secret"})
		},
		"DELETE " + runnerPodsPath: func(w http.ResponseWriter, r *http.Request) {
			s.deletions = append(s.deletions, r.URL.Query().Get("labelSelector"))
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "PodList"})
		},
		"PATCH " + sweepTokenSecretPath: func(w http.ResponseWriter, r *http.Request) {
			s.sweeps = append(s.sweeps, decode(r))
			w.WriteHeader(s.sweepStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Secret"})
		},
	})
	return s
}

func runRunnerLease(t *testing.T, s *runnerLeaseStandIn, env ...string) scriptRun {
	t.Helper()
	account := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(account, "token"), []byte(accountBearer), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(account, "ca.crt"), certPEM(s.srv), 0o644))
	return runClusterTokens(t, s.srv, "runner-lease", reportBearer, append([]string{"LEASE_RESOURCE=" + runnerLeaseResource,
		"KUBE_ACCOUNT_DIR=" + account, "SUBSCRIPTION_ID=", "REPO_URL=", "REPOSITORY_CREDENTIAL=", "CALL_ATTEMPTS="}, env...)...)
}

func TestClusterTokens_RunnerLeaseWritesTheTokenAndItsExpiryIntoTheRunnerSecretDeletesTheListenerPodsAndThenWritesTheSweepsSecret(t *testing.T) {
	s := runnerLeasePlatform(t, http.StatusOK, leaseAnswer("runner-token-value", leaseClock(time.Hour)))

	run := runRunnerLease(t, s)

	require.NoError(t, run.err, run.out)
	assert.Equal(t, []string{
		"POST /v1/cluster-leases Bearer " + reportBearer,
		"PATCH " + runnerTokenSecretPath + " Bearer " + accountBearer,
		"DELETE " + runnerPodsPath + " Bearer " + accountBearer,
		"PATCH " + sweepTokenSecretPath + " Bearer " + accountBearer,
	}, *s.seen, "the report token goes to the platform alone, and the job's own account patches the Secret, deletes the listener pods, then patches the sweep's Secret")
	assert.Equal(t, s.patches, s.sweeps, "the sweep's Secret holds the same token and expiry under the same key")
	assert.Equal(t, []map[string]any{{"resource": runnerLeaseResource, "want": map[string]any{}}}, s.asks, "the one lease asked, whatever the Secret holds")
	assert.Equal(t, []map[string]any{{
		"metadata":   map[string]any{"annotations": map[string]any{"mitstack.dev/lease-expires-at": leaseClock(time.Hour)}},
		"stringData": map[string]any{"github_token": "runner-token-value"},
	}}, s.patches, "one merge patch carrying the token under the key ARC reads, and its expiry")
	assert.Equal(t, []string{"application/merge-patch+json"}, s.patchTypes)
	assert.Equal(t, []string{listenerSelector}, s.deletions, "the listener pods go, so ARC's controller rebuilds the listener with the new token")
}

func TestClusterTokens_RunnerLeaseFailsNamingTheStatusAndTheLeaseAndWritesNothingWhenThePlatformRefuses(t *testing.T) {
	for _, tc := range []struct {
		status int
		asks   int
		why    string
	}{
		{http.StatusUnauthorized, 1, "a lasting refusal is asked once, and the next run is the retry"},
		{http.StatusNotFound, 1, "a lasting refusal is asked once, and the next run is the retry"},
		{http.StatusConflict, 1, "a lasting refusal is asked once, and the next run is the retry"},
		{http.StatusBadGateway, 2, "a passing refusal is asked again 15 seconds on, and not past a window of 20"},
		{http.StatusServiceUnavailable, 2, "a passing refusal is asked again 15 seconds on, and not past a window of 20"},
	} {
		status := tc.status
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			t.Parallel()
			refusal := "the platform's fixed message for " + strconv.Itoa(status)
			s := runnerLeasePlatform(t, status, map[string]any{"error": refusal})

			run := runRunnerLease(t, s, "LEASE_RETRY_SECONDS=20")

			require.Error(t, run.err, "a refused lease passed: %s", run.out)
			assert.Contains(t, run.out, strconv.Itoa(status))
			assert.Contains(t, run.out, runnerLeaseResource, "the lease the failure names")
			assert.Len(t, s.asks, tc.asks, tc.why)
			assert.Empty(t, s.patches, "a refusal leaves the Secret as it was")
			assert.Empty(t, s.sweeps, "a refusal leaves the sweep's Secret as it was")
			assert.Empty(t, s.deletions, "a refusal leaves the listener running")
		})
	}
}

func TestClusterTokens_RunnerLeaseFailsNamingTheSweepsSecretWhenItRefusesThePatchOnceTheListenerHasTheNewToken(t *testing.T) {
	s := runnerLeasePlatform(t, http.StatusOK, leaseAnswer("runner-token-value", leaseClock(time.Hour)))
	s.sweepStatus = http.StatusForbidden

	run := runRunnerLease(t, s)

	require.Error(t, run.err, "a lease whose sweep patch was refused passed: %s", run.out)
	assert.Contains(t, run.out, "mitstack-runner-sweep-token")
	assert.Contains(t, run.out, "403")
	assert.Len(t, s.patches, 1, "the runners' Secret holds the new token")
	assert.Equal(t, []string{listenerSelector}, s.deletions, "the listener restarted with it before the sweep's patch")
}

func TestClusterTokens_RunnerLeaseRefusesAnAnswerWithoutATokenOrWithAnExpiryNotWithinSixtyFiveMinutesBeforeWriting(t *testing.T) {
	noToken := leaseAnswer("", leaseClock(time.Hour))
	delete(noToken["credential"].(map[string]any), "token")
	noExpiry := leaseAnswer("runner-token-value", "")
	delete(noExpiry, "expiresAt")
	for _, tc := range []struct {
		name   string
		answer map[string]any
		named  string
	}{
		{"no token", noToken, "token"},
		{"an empty token", leaseAnswer("", leaseClock(time.Hour)), "token"},
		{"an expiry 66 minutes ahead", leaseAnswer("runner-token-value", leaseClock(66*time.Minute)), "expiresAt"},
		{"an expiry a day ahead", leaseAnswer("runner-token-value", leaseClock(24*time.Hour)), "expiresAt"},
		{"an expiry exactly now", leaseAnswer("runner-token-value", leaseClock(0)), "expiresAt"},
		{"an expiry already past", leaseAnswer("runner-token-value", leaseClock(-time.Minute)), "expiresAt"},
		{"an expiry that is no time", leaseAnswer("runner-token-value", "tomorrow"), "expiresAt"},
		{"no expiry", noExpiry, "expiresAt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := runnerLeasePlatform(t, http.StatusOK, tc.answer)

			run := runRunnerLease(t, s)

			require.Error(t, run.err, "an answer with %s was written: %s", tc.name, run.out)
			assert.Contains(t, run.out, tc.named, "the failure names what the answer lacks")
			assert.Empty(t, s.patches, "the Secret was written from an answer with %s", tc.name)
			assert.Empty(t, s.deletions, "the listener was deleted on an answer with %s", tc.name)
			assert.Empty(t, s.sweeps, "the sweep's Secret was written from an answer with %s", tc.name)
		})
	}
}

func TestClusterTokens_RunnerLeaseFailsNamingTheStatusAndKeepsTheListenerWhenTheSecretRefusesThePatch(t *testing.T) {
	s := runnerLeasePlatform(t, http.StatusOK, leaseAnswer("runner-token-value", leaseClock(time.Hour)))
	s.patchStatus = http.StatusForbidden

	run := runRunnerLease(t, s)

	require.Error(t, run.err, "a lease whose patch was refused passed: %s", run.out)
	assert.Contains(t, run.out, "mitstack-runner-token")
	assert.Contains(t, run.out, "403")
	assert.Empty(t, s.deletions, "the listener restarts only once the new token is in the Secret")
}

func TestClusterTokens_RunnerLeaseNeverPrintsTheTokenOrPutsItOnACommandLine(t *testing.T) {
	const runnerToken = "ghs-runner-5d1e8a3c7b9f2046"
	for _, tc := range []struct {
		name      string
		expiresAt string
		written   bool
	}{
		{"a lease written", leaseClock(time.Hour), true},
		{"a lease refused for its expiry", leaseClock(2 * time.Hour), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := runnerLeasePlatform(t, http.StatusOK, leaseAnswer(runnerToken, tc.expiresAt))

			run := runRunnerLease(t, s)

			if tc.written {
				require.NoError(t, run.err, run.out)
				require.Len(t, s.patches, 1, "the token reached the Secret, so the run had it to print")
			}
			for _, secret := range []string{runnerToken, reportBearer, accountBearer} {
				assert.NotContains(t, run.out, secret, "the run printed a token")
				for _, call := range run.tools.Calls(t) {
					assert.NotContains(t, call, secret, "a token on the command line of %s", strings.Fields(call)[0])
				}
			}
		})
	}
}

func certPEM(srv *httptest.Server) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
}
