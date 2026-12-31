// The tools image builds its Go programs with the Go release the module's toolchain line names.
package talosclusterkit

import (
	"go/build"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// The CI template builds and tests on the toolchain line's release, so the shipped programs match what CI proved.
func TestToolsDockerfile_BuildsEachGoStageWithTheToolchainTheModuleNamesPinnedByDigest(t *testing.T) {
	mod, err := os.ReadFile("go.mod")
	require.NoError(t, err)
	dockerfile, err := os.ReadFile("tools/Dockerfile")
	require.NoError(t, err)
	toolchain := regexp.MustCompile(`(?m)^toolchain go(\S+)$`).FindSubmatch(mod)
	require.NotNil(t, toolchain, "go.mod names the Go release it builds with on its toolchain line")

	builders := regexp.MustCompile(`(?m)^FROM docker\.io/library/golang:(.*)$`).FindAllSubmatch(dockerfile, -1)
	require.NotEmpty(t, builders, "tools/Dockerfile builds the kit's programs in a golang stage")
	for _, builder := range builders {
		assert.Regexp(t, `^`+regexp.QuoteMeta(string(toolchain[1]))+`-alpine@sha256:[0-9a-f]{64} AS \S+$`, string(builder[1]),
			"each golang stage is pinned by its digest and runs the Go release go.mod's toolchain line names")
	}
	goDirective := regexp.MustCompile(`(?m)^go (\S+)$`).FindSubmatch(mod)
	require.NotNil(t, goDirective, "go.mod names the oldest Go a block importing the kit may build with")
	for _, command := range []string{"egress-report", "run-with-lease", "state-watcher"} {
		program, err := os.ReadFile("cmd/" + command + "/go.mod")
		require.NoError(t, err)
		assert.Equal(t, string(goDirective[1]), string(regexp.MustCompile(`(?m)^go (\S+)$`).FindSubmatch(program)[1]),
			"%s's module asks for the root's Go, so the stage builds it with no toolchain download", command)
	}
}

// The settings scan refuses an image that runs as root unless its Dockerfile names the user, even when its base names one.
func TestDockerfiles_EachImageTheKitBuildsNamesANonRootUserInItsLastStage(t *testing.T) {
	for _, file := range []string{"tools/Dockerfile", "runner/Dockerfile", "kyverno-background-controller/Dockerfile", "cluster-autoscaler/Dockerfile"} {
		dockerfile, err := os.ReadFile(file)
		require.NoError(t, err)
		stages := regexp.MustCompile(`(?m)^FROM `).Split(string(dockerfile), -1)
		users := regexp.MustCompile(`(?m)^USER (\S+)$`).FindAllStringSubmatch(stages[len(stages)-1], -1)

		require.NotEmpty(t, users, "%s names the user its last stage runs as", file)
		user := strings.Split(users[len(users)-1][1], ":")[0]
		assert.NotContains(t, []string{"0", "root"}, user, "%s runs as a user other than root", file)
	}
}

// Each cache's pod runs package-cache, the worker image Job worker-image, the route keeper route-keeper, the push
// listener push-listener, and the node report and the egress guard's policy writer egress-report, by its name.
func TestToolsDockerfile_BuildsPackageCacheWorkerImageRouteKeeperPushListenerAndEgressReportInTheGoStageAndInstallsThemOnThePath(t *testing.T) {
	dockerfile, err := os.ReadFile("tools/Dockerfile")
	require.NoError(t, err)

	for _, binary := range []string{"package-cache", "worker-image", "route-keeper", "push-listener"} {
		assert.Regexp(t, `(?m)^RUN .*go build .*-o /`+binary+` \./cmd/`+binary+`$`, string(dockerfile), "the golang stage builds %s from the kit's source", binary)
	}
	assert.Regexp(t, `(?m)^RUN .*go build -C cmd/egress-report .*-o /egress-report \.$`, string(dockerfile), "the golang stage builds egress-report in its own module")
	for _, binary := range []string{"package-cache", "worker-image", "route-keeper", "push-listener", "egress-report"} {
		assert.Regexp(t, `(?m)^COPY --from=machine-config /`+binary+` /usr/local/bin/`+binary+`$`, string(dockerfile), "the image runs %s by its name", binary)
	}
}

// egress-report is a module of its own, since it takes block-kit's names and rules and the kit's root module takes none,
// so the stage fetches that module's requirements and builds it against the kit's source beside it.
func TestToolsDockerfile_BuildsEgressReportFromItsOwnModuleAgainstTheKitsSourceBesideIt(t *testing.T) {
	dockerfile, err := os.ReadFile("tools/Dockerfile")
	require.NoError(t, err)
	program, err := os.ReadFile("cmd/egress-report/go.mod")
	require.NoError(t, err)
	root, err := os.ReadFile("go.mod")
	require.NoError(t, err)
	module := string(regexp.MustCompile(`(?m)^module (\S+)$`).FindSubmatch(root)[1])

	assert.Regexp(t, `(?m)^replace `+regexp.QuoteMeta(module)+` => \.\./\.\.$`, string(program), "egress-report builds against the kit's source, never a released kit")
	assert.Regexp(t, `(?m)^COPY cmd/egress-report/go\.mod cmd/egress-report/go\.sum cmd/egress-report/$`, string(dockerfile))
	assert.Regexp(t, `(?m)^RUN .*go mod download -C cmd/egress-report`, string(dockerfile), "the stage fetches egress-report's requirements before its source changes")
	assert.NotContains(t, string(root), "github.com/mitstack-eu/block-kit", "the kit's root module takes nothing of block-kit")
}

// Other images run run-with-lease and OpenBao's Harbor engine too, so neither may need a library of the image it was
// built in.
func TestToolsDockerfile_BuildsEachProgramWithRequirementsOfItsOwnStaticallyFromItsOwnModule(t *testing.T) {
	dockerfile, err := os.ReadFile("tools/Dockerfile")
	require.NoError(t, err)
	root, err := os.ReadFile("go.mod")
	require.NoError(t, err)

	for _, program := range []struct{ module, binary, installed, takes string }{
		{"run-with-lease", "run-with-lease", "/usr/local/bin/run-with-lease", "k8s.io/client-go"},
		{"harbor-engine", components.HarborEngine, tools.ScriptDir + "/" + components.HarborEngine, "github.com/openbao/openbao"},
		{"state-watcher", "state-watcher", "/usr/local/bin/state-watcher", "github.com/mitstack-eu/block-kit"},
	} {
		for _, line := range []string{
			`COPY cmd/` + program.module + `/go\.mod cmd/` + program.module + `/go\.sum cmd/` + program.module + `/`,
			`RUN .*go mod download -C cmd/` + program.module + `\b.*`,
			`RUN CGO_ENABLED=0 .*go build -C cmd/` + program.module + ` .*-o /` + program.binary + ` \.`,
			`COPY --from=machine-config /` + program.binary + ` ` + program.installed,
		} {
			assert.Regexp(t, `(?m)^`+line+`$`, string(dockerfile))
		}
		assert.NotContains(t, string(root), program.takes, "the kit's root module takes nothing %s alone needs", program.module)
	}
}

func TestToolsDockerfile_LetsInAndCopiesEverySourceAndEmbeddedFileOfTheKitsPackagesEachBinaryOfTheGoStageImports(t *testing.T) {
	dockerfile, err := os.ReadFile("tools/Dockerfile")
	require.NoError(t, err)
	ignore, err := os.ReadFile("tools/Dockerfile.dockerignore")
	require.NoError(t, err)
	stage := regexp.MustCompile(`(?ms)^FROM \S+ AS machine-config$(.*?)^FROM `).FindSubmatch(dockerfile)
	require.NotNil(t, stage, "tools/Dockerfile has a machine-config stage")
	var admitted []string
	for _, line := range strings.Split(string(ignore), "\n") {
		if pattern, ok := strings.CutPrefix(strings.TrimSpace(line), "!"); ok {
			admitted = append(admitted, pattern)
		}
	}

	var copied []string
	builds := 0
	for _, line := range strings.Split(string(stage[1]), "\n") {
		if fields := strings.Fields(line); len(fields) > 2 && fields[0] == "COPY" && !strings.HasPrefix(fields[1], "--") {
			copied = append(copied, fields[1:len(fields)-1]...)
		}
		build := regexp.MustCompile(`^RUN .*go build (?:-C (cmd/\S+) .* \.|.* \./(cmd/\S+))$`).FindStringSubmatch(line)
		if build == nil {
			continue
		}
		builds++
		dir := build[1] + build[2]
		for _, file := range kitFiles(t, dir) {
			assert.True(t, covered(admitted, file), "tools/Dockerfile.dockerignore lets in %s, which %s builds from", file, dir)
			assert.True(t, covered(copied, file), "the machine-config stage copies %s before it builds %s", file, dir)
		}
	}
	assert.Equal(t, 10, builds, "the stage builds machine-config, package-cache, process-list, worker-image, route-keeper, push-listener, egress-report, run-with-lease, harbor-engine and state-watcher")
}

// kitFiles lists each Go source and embedded file of the kit's own packages that the package in dir imports, itself
// included, as the stage's linux build without cgo selects them.
func kitFiles(t *testing.T, dir string) []string {
	t.Helper()
	mod, err := os.ReadFile("go.mod")
	require.NoError(t, err)
	module := string(regexp.MustCompile(`(?m)^module (\S+)$`).FindSubmatch(mod)[1])
	ctx := build.Default
	ctx.GOOS, ctx.GOARCH, ctx.CgoEnabled = "linux", "amd64", false
	var files []string
	seen := map[string]bool{}
	queue := []string{dir}
	for len(queue) > 0 {
		next := queue[0]
		queue = queue[1:]
		if seen[next] {
			continue
		}
		seen[next] = true
		pkg, err := ctx.ImportDir(next, 0)
		require.NoError(t, err, "reading the package in %s", next)
		for _, name := range append(pkg.GoFiles, pkg.EmbedPatterns...) {
			files = append(files, path.Join(next, name))
		}
		for _, imported := range pkg.Imports {
			if rel, ok := strings.CutPrefix(imported, module+"/"); ok {
				queue = append(queue, rel)
			}
		}
	}
	return files
}

// covered reports whether a path or a directory ending in a slash among sources names file.
func covered(sources []string, file string) bool {
	return slices.ContainsFunc(sources, func(source string) bool {
		return source == file || strings.HasSuffix(source, "/") && strings.HasPrefix(file, source)
	})
}
