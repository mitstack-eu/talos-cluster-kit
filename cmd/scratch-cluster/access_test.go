// A component with no check of its own passes only when Argo CD reads at least one Application, every one Synced and Healthy, and the run says so.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubSSH puts an ssh on the path that runs script.
func stubSSH(t *testing.T, script string) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ssh"), []byte("#!/bin/bash\n"+script+"\n"), 0o700))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

func TestOpenTunnel_StandsThroughAnInterruptUntilItIsClosedSoTheRunCanStillCleanUp(t *testing.T) {
	asked, answered := filepath.Join(t.TempDir(), "asked"), filepath.Join(t.TempDir(), "answered")
	pipes := map[string]*os.File{}
	for _, name := range []string{asked, answered} {
		require.NoError(t, syscall.Mkfifo(name, 0o600))
		pipe, err := os.OpenFile(name, os.O_RDWR, 0)
		require.NoError(t, err)
		defer pipe.Close()
		pipes[name] = pipe
	}
	stubSSH(t, "echo "+tunnelReady+"\nwhile read -r line; do echo \"$line\"; done <"+asked+" >"+answered)
	ctx, interrupt := context.WithCancel(context.Background())
	defer interrupt()
	a := &access{}
	require.NoError(t, a.openTunnel(ctx, "key", "hosts", "203.0.113.9", "127.0.0.1:1", "10.0.0.2"))
	group, err := syscall.Getpgid(a.tunnel.Process.Pid)
	require.NoError(t, err)

	interrupt()

	assert.Equal(t, a.tunnel.Process.Pid, group, "a Ctrl-C reaches the terminal's process group, and the tunnel is in its own")
	require.NoError(t, pipes[answered].SetReadDeadline(time.Now().Add(10*time.Second)))
	answers := bufio.NewReader(pipes[answered])
	for i := range 100 {
		_, err := fmt.Fprintln(pipes[asked], i)
		require.NoError(t, err)
		line, err := answers.ReadString('\n')
		require.NoError(t, err, "the tunnel ended with the interrupt")
		require.Equal(t, fmt.Sprintln(i), line)
	}
	a.close()
	assert.NotNil(t, a.tunnel.ProcessState, "closing the access ends the tunnel")
}

func TestOpenTunnel_StopsWaitingForItsForwardWhenTheRunIsInterrupted(t *testing.T) {
	stubSSH(t, "exec sleep 60")
	ctx, interrupt := context.WithCancel(context.Background())
	interrupt()
	asked := time.Now()

	err := (&access{}).openTunnel(ctx, "key", "hosts", "203.0.113.9", "127.0.0.1:1", "10.0.0.2")

	assert.ErrorContains(t, err, "ended before its forward stood")
	assert.Less(t, time.Since(asked), 30*time.Second, "the interrupt ends the wait, not ssh's own end")
}

func applicationsFrom(t *testing.T, raw string) applicationList {
	t.Helper()
	var list applicationList
	require.NoError(t, json.Unmarshal([]byte(raw), &list), "decoding an Application list")
	return list
}

func TestJudgeApplications_RefusesAnEmptyList(t *testing.T) {
	_, err := judgeApplications(applicationsFrom(t, `{"items":[]}`))

	require.Error(t, err, "no Application to judge")
	assert.Contains(t, err.Error(), "no Application", "the refusal says why")
}

func TestJudgeApplications_SaysTheComponentsShipNoCheckThenReadsEachApplication(t *testing.T) {
	lines, err := judgeApplications(applicationsFrom(t, `{"items":[
		{"metadata":{"name":"cert-manager"},"status":{"sync":{"status":"Synced"},"health":{"status":"Healthy"}}},
		{"metadata":{"name":"kyverno"},"status":{"sync":{"status":"OutOfSync"},"health":{"status":"Degraded"}}}]}`))

	require.Error(t, err, "one Application off")
	require.Len(t, lines, 3, "the note, then one line per Application")
	assert.Contains(t, lines[0], "ship no check of their own", "the run says why Argo CD judges the components")
	assert.Contains(t, lines[1], "cert-manager Synced and Healthy", "the first Application's reading")
	assert.Contains(t, lines[2], "kyverno OutOfSync and Degraded", "the second Application's reading")
}

func TestJudgeApplications_NamesEachApplicationThatIsNotSyncedAndHealthy(t *testing.T) {
	_, err := judgeApplications(applicationsFrom(t, `{"items":[
		{"metadata":{"name":"harbor"},"status":{"sync":{"status":"Synced"},"health":{"status":"Healthy"}}},
		{"metadata":{"name":"cert-manager"},"status":{"sync":{"status":"OutOfSync"},"health":{"status":"Healthy"}}},
		{"metadata":{"name":"kyverno"},"status":{"sync":{"status":"Synced"},"health":{"status":"Degraded"}}}]}`))

	require.Error(t, err, "two Applications off")
	assert.Contains(t, err.Error(), "cert-manager, kyverno", "the Applications that are off")
	assert.NotContains(t, err.Error(), "harbor", "an Application that is Synced and Healthy")
}

func TestJudgeApplications_PassesWhenEveryApplicationIsSyncedAndHealthy(t *testing.T) {
	_, err := judgeApplications(applicationsFrom(t, `{"items":[
		{"metadata":{"name":"harbor"},"status":{"sync":{"status":"Synced"},"health":{"status":"Healthy"}}}]}`))

	assert.NoError(t, err, "every Application Synced and Healthy")
}
