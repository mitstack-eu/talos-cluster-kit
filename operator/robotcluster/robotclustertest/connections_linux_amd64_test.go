package robotclustertest_test

// An install of a dedicated server opens no connection from the operator to a server.

import (
	"encoding/binary"
	"errors"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const watchedInstall = "WATCHED_INSTALL"

func TestSubscribe_TheOperatorConnectsToNoDedicatedServerWhileItIsReadAndWritten(t *testing.T) {
	if os.Getenv(watchedInstall) != "" {
		installDedicatedServer(t)
		return
	}
	install := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
	install.Env = append(os.Environ(), watchedInstall+"=1")

	connected := connections(t, install)

	assert.NotEmpty(t, connected, "the connections to the fakes, which show that the watch sees any")
	for _, to := range connected {
		assert.True(t, to.IsLoopback(), "the install connected to %s, and every fake it may call is on this machine", to)
	}
}

// connections runs cmd to its success and returns each address that it or a process it started connected to.
func connections(t *testing.T, cmd *exec.Cmd) []netip.Addr {
	t.Helper()
	// Linux takes a tracer's calls only from the thread that started the traced process, so this one is never handed back.
	runtime.LockOSThread()
	path := filepath.Join(t.TempDir(), "output")
	output, err := os.Create(path)
	require.NoError(t, err)
	defer output.Close()
	cmd.Stdout, cmd.Stderr = output, output
	cmd.SysProcAttr = &syscall.SysProcAttr{Ptrace: true}
	err = cmd.Start()
	// The kit's CI runs on GitHub's own machines, which allow tracing, so there a refusal fails the test.
	if errors.Is(err, syscall.EPERM) && os.Getenv("RUNNER_ENVIRONMENT") != "github-hosted" {
		t.Skip("this machine lets no process trace the one it starts, so no connection was watched")
	}
	require.NoError(t, err)
	leader := cmd.Process.Pid
	var status syscall.WaitStatus
	_, err = syscall.Wait4(leader, &status, 0, nil)
	require.NoError(t, err, "waiting for the traced process to start")
	const killWithTracer = 0x100000
	require.NoError(t, syscall.PtraceSetOptions(leader, killWithTracer|syscall.PTRACE_O_TRACESYSGOOD|
		syscall.PTRACE_O_TRACECLONE|syscall.PTRACE_O_TRACEFORK|syscall.PTRACE_O_TRACEVFORK))

	var connected []netip.Addr
	for thread := leader; ; {
		signal := 0
		if status.Stopped() {
			switch stop := status.StopSignal(); stop {
			case syscall.SIGTRAP | 0x80:
				if to, ok := connecting(t, thread); ok {
					connected = append(connected, to)
				}
			case syscall.SIGTRAP, syscall.SIGSTOP:
			default:
				signal = int(stop)
			}
			if err := syscall.PtraceSyscall(thread, signal); err != syscall.ESRCH {
				require.NoError(t, err, "resuming a traced thread")
			}
		}
		thread, err = syscall.Wait4(-1, &status, syscall.WALL|syscall.WNOTHREAD, nil)
		require.NoError(t, err, "waiting for a traced thread")
		if thread == leader && !status.Stopped() {
			said, err := os.ReadFile(path)
			require.NoError(t, err)
			require.True(t, status.Exited() && status.ExitStatus() == 0, "the watched run: %s", said)
			return connected
		}
	}
}

// connecting is the address of the connect call the stopped thread is in, if it is in one to an IP address.
func connecting(t *testing.T, thread int) (netip.Addr, bool) {
	t.Helper()
	var regs syscall.PtraceRegs
	err := syscall.PtraceGetRegs(thread, &regs)
	if err == syscall.ESRCH {
		return netip.Addr{}, false
	}
	require.NoError(t, err, "reading a traced thread's registers")
	if regs.Orig_rax != syscall.SYS_CONNECT {
		return netip.Addr{}, false
	}
	target := make([]byte, min(regs.Rdx, syscall.SizeofSockaddrInet6))
	_, err = syscall.PtracePeekData(thread, uintptr(regs.Rsi), target)
	if err == syscall.ESRCH {
		return netip.Addr{}, false
	}
	require.NoError(t, err, "reading the address of a connect call")
	switch binary.NativeEndian.Uint16(target) {
	case syscall.AF_INET:
		return netip.AddrFrom4([4]byte(target[4:8])), true
	case syscall.AF_INET6:
		return netip.AddrFrom16([16]byte(target[8:24])).Unmap(), true
	}
	return netip.Addr{}, false
}
