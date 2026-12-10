// The run learns how the stand-in's start went: it serves, or the error says what ssh and the stand-in's log showed.
package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSSH puts an ssh on PATH that prints the follow's lines, stderr and exit when its command follows the journal,
// and the once-read's lines otherwise.
func fakeSSH(t *testing.T, follow, followErr, followExit, once string) {
	t.Helper()
	dir := t.TempDir()
	script := `#!/bin/sh
for last; do :; done
case "$last" in
*" -f") printf '%b' "$FAKE_FOLLOW"; printf '%b' "$FAKE_FOLLOW_ERR" >&2; exit "${FAKE_FOLLOW_EXIT:-0}" ;;
*) printf '%b' "$FAKE_ONCE" ;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ssh"), []byte(script), 0o755))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FAKE_FOLLOW", follow)
	t.Setenv("FAKE_FOLLOW_ERR", followErr)
	t.Setenv("FAKE_FOLLOW_EXIT", followExit)
	t.Setenv("FAKE_ONCE", once)
}

func TestAwaitStandIn_ReturnsOnceTheStandInSaysItServes(t *testing.T) {
	fakeSSH(t, "the stand-in for sub_mit7387-worker started on 203.0.113.7\\n"+standInServing+" for sub_mit7387-worker\\n", "", "0", "")

	assert.NoError(t, awaitStandIn(context.Background(), nil, "root@203.0.113.7", journalCursor))
}

func TestAwaitStandIn_AFollowThatEndsNamesSSHsExitAndQuotesTheLogReadOnce(t *testing.T) {
	fakeSSH(t, "", "Failed to seek to cursor: Invalid argument\\n", "1",
		"the stand-in for sub_mit7387-worker started on 203.0.113.7\\nLet's Encrypt: registering the ACME account\\n")

	err := awaitStandIn(context.Background(), nil, "root@203.0.113.7", journalCursor)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "exit status 1", "how the follow ended")
	assert.Contains(t, err.Error(), "Failed to seek to cursor: Invalid argument", "what ssh or journalctl said")
	assert.Contains(t, err.Error(), "Let's Encrypt: registering the ACME account", "the lines the follow never delivered")
}

func TestAwaitStandIn_ALogThatHoldsNoLineReadOnceSaysTheStandInLoggedNothing(t *testing.T) {
	fakeSSH(t, "", "", "0", "")

	err := awaitStandIn(context.Background(), nil, "root@203.0.113.7", journalCursor)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "the stand-in's log, read once after the wait, holds no line")
}

func TestServeStandIn_LogsThatItStartedBeforeItOrdersItsCertificate(t *testing.T) {
	state := filepath.Join(t.TempDir(), "a file, not a directory")
	require.NoError(t, os.WriteFile(state, nil, 0o600))
	var out lockedBuffer

	code := serveStandIn(context.Background(), []string{"-label", "mit7387-worker", "-run", runAddress.String(),
		"-address", "203.0.113.7", "-state", state}, &out)

	assert.Equal(t, exitFailed, code, "a state directory it cannot make ends the stand-in")
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	assert.Equal(t, "the stand-in for sub_mit7387-worker started on 203.0.113.7", lines[0], "the first line, before any call to Let's Encrypt")
	assert.NotContains(t, lines[0], "certificate:", "the run reads a line holding it as the stand-in's failure")
	assert.NotContains(t, lines[0], "stopped:", "the run reads a line holding it as the stand-in's failure")
	for _, line := range lines {
		assert.NotContains(t, line, "Let's Encrypt:", "no step taken once the state directory failed")
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
