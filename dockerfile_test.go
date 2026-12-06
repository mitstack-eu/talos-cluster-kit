// The tools image builds machine-config with the Go release the module's go.mod names.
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
)

func TestToolsDockerfile_BuildsMachineConfigWithTheGoReleaseTheModuleNamesPinnedByDigest(t *testing.T) {
	mod, err := os.ReadFile("go.mod")
	require.NoError(t, err)
	dockerfile, err := os.ReadFile("tools/Dockerfile")
	require.NoError(t, err)
	goDirective := regexp.MustCompile(`(?m)^go (\S+)$`).FindSubmatch(mod)
	require.NotNil(t, goDirective, "go.mod names its Go release")

	builder := regexp.MustCompile(`(?m)^FROM docker\.io/library/golang:(\S+)-alpine@sha256:[0-9a-f]{64} AS machine-config$`).FindSubmatch(dockerfile)

	require.NotNil(t, builder, "tools/Dockerfile builds machine-config in a golang stage pinned by its digest")
	assert.Equal(t, string(goDirective[1]), string(builder[1]), "the golang stage runs the Go release go.mod names")
}

func TestToolsDockerfile_BuildsPackageCacheInTheGoStageAndInstallsItOnThePath(t *testing.T) {
	dockerfile, err := os.ReadFile("tools/Dockerfile")
	require.NoError(t, err)

	assert.Regexp(t, `(?m)^RUN .*go build .*-o /package-cache \./cmd/package-cache$`, string(dockerfile), "the golang stage builds package-cache from the kit's source")
	assert.Regexp(t, `(?m)^COPY --from=machine-config /package-cache /usr/local/bin/package-cache$`, string(dockerfile), "the image runs package-cache by its name, as each cache's pod does")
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
		build := regexp.MustCompile(`^RUN .*go build .* \./(cmd/\S+)$`).FindStringSubmatch(line)
		if build == nil {
			continue
		}
		builds++
		for _, file := range kitFiles(t, build[1]) {
			assert.True(t, covered(admitted, file), "tools/Dockerfile.dockerignore lets in %s, which %s builds from", file, build[1])
			assert.True(t, covered(copied, file), "the machine-config stage copies %s before it builds %s", file, build[1])
		}
	}
	assert.Equal(t, 4, builds, "the stage builds machine-config, package-cache, process-list and worker-image")
}

func TestToolsDockerfile_BuildsWorkerImageInTheGoStageAndInstallsItOnThePath(t *testing.T) {
	dockerfile, err := os.ReadFile("tools/Dockerfile")
	require.NoError(t, err)

	assert.Regexp(t, `(?m)^RUN .*go build .*-o /worker-image \./cmd/worker-image$`, string(dockerfile), "the golang stage builds worker-image from the kit's source")
	assert.Regexp(t, `(?m)^COPY --from=machine-config /worker-image /usr/local/bin/worker-image$`, string(dockerfile), "the worker image Job runs worker-image by its name")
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
