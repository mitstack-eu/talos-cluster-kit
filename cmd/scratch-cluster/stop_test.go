// A signal that stops the command lets it end by itself, so it can switch on again what it switched off.
package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mainArgs holds, in a process a test starts, the arguments it runs the command itself with.
const mainArgs = "SCRATCH_CLUSTER_TEST_ARGS"

func TestMain(m *testing.M) {
	if args := os.Getenv(mainArgs); args != "" {
		os.Args = append(os.Args[:1], strings.Split(args, "\n")...)
		main()
	}
	os.Exit(m.Run())
}

func TestMain_EndsByItselfOnEachWayARunIsStopped(t *testing.T) {
	for name, stopped := range map[string]syscall.Signal{
		"a Ctrl-C":                     syscall.SIGINT,
		"a kill":                       syscall.SIGTERM,
		"a closed terminal":            syscall.SIGHUP,
		"nobody reads its output more": 0,
	} {
		t.Run(name, func(t *testing.T) {
			// The command waits in the read of this file, so the signal finds it running.
			hosts := filepath.Join(t.TempDir(), "hosts")
			require.NoError(t, syscall.Mkfifo(hosts, 0o600))
			said, output, err := os.Pipe()
			require.NoError(t, err)
			cmd := exec.Command(os.Args[0])
			cmd.Env, cmd.Stdout, cmd.Stderr = []string{mainArgs + "=-reach-hosts\n" + hosts}, output, output
			require.NoError(t, cmd.Start())
			ended, opened := make(chan struct{}), make(chan *os.File, 1)
			go func() {
				_ = cmd.Wait()
				close(ended)
			}()
			go func() {
				file, _ := os.OpenFile(hosts, os.O_WRONLY, 0)
				opened <- file
			}()
			var lines *os.File
			select {
			case lines = <-opened:
			case <-ended:
				t.Fatalf("the command ended before it read its hosts: %v", cmd.ProcessState)
			}
			require.NoError(t, output.Close())
			require.NoError(t, said.Close())

			if stopped != 0 {
				require.NoError(t, cmd.Process.Signal(stopped))
			}
			_, _ = lines.WriteString("no host\n")
			_ = lines.Close()
			<-ended

			assert.Equal(t, exitRefused, cmd.ProcessState.ExitCode(), "the command's own exit code, not a signal's; it ended with %v", cmd.ProcessState)
		})
	}
}
