package testutil

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/serve"
)

// FailingSleep stands in for sleep in a fake command set, since each wait a script makes proceeds on a signal or on
// curl's own retries and none runs a timer of its own.
const FailingSleep = `echo "a script ran sleep $*" >&2; exit 1`

// UserDataFiles is the content of each file a cloud-config user data writes, its encoding undone.
func UserDataFiles(t *testing.T, userData string) map[string]string {
	t.Helper()
	files := map[string]string{}
	for _, f := range cloudConfig(t, userData).WriteFiles {
		files[f.Path] = FileContent(t, f)
	}
	return files
}

// UserDataCommand is each argument of the one command a cloud-config user data runs.
func UserDataCommand(t *testing.T, userData string) []string {
	t.Helper()
	config := cloudConfig(t, userData)
	require.Len(t, config.RunCmd, 1, "the user data runs one command")
	return config.RunCmd[0]
}

func cloudConfig(t *testing.T, userData string) (config struct {
	WriteFiles []serve.File `yaml:"write_files"`
	RunCmd     [][]string   `yaml:"runcmd"`
}) {
	t.Helper()
	body, ok := strings.CutPrefix(userData, "#cloud-config\n")
	require.True(t, ok, "the user data is no cloud-config")
	require.NoError(t, yaml.Unmarshal([]byte(body), &config))
	return config
}

// FileContent is what a cloud-config file holds once its encoding is undone.
func FileContent(t *testing.T, f serve.File) string {
	t.Helper()
	switch f.Encoding {
	case "":
		return f.Content
	case serve.GzipBase64:
		zipped, err := base64.StdEncoding.DecodeString(f.Content)
		require.NoError(t, err, "the base64 of %s", f.Path)
		r, err := gzip.NewReader(bytes.NewReader(zipped))
		require.NoError(t, err, "the gzip of %s", f.Path)
		plain, err := io.ReadAll(r)
		require.NoError(t, err, "the gzip of %s", f.Path)
		return string(plain)
	}
	require.Failf(t, "unknown encoding", "%s is in the encoding %q, which no test decodes", f.Path, f.Encoding)
	return ""
}

// WriteFile writes content at path, making the directories above it.
func WriteFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}
