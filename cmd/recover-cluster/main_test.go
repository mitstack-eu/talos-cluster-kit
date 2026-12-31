// recover-cluster hands the recovery exactly what its flags name, and refuses a command line it cannot read before it starts one.
package main

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/recovery"
)

var wholeCommand = []string{"-helper", "203.0.113.9", "-ssh-key", "id", "-known-hosts", "hosts", "-secrets", "secrets.yaml",
	"-control", "cp-1=10.0.0.97", "-control", "cp-2=10.0.0.98", "-control", "cp-3=10.0.0.99", "-keep", "wk-1", "-keep", "wk-2",
	"-api", "10.0.0.3:6443", "-etcd-snapshot", "etcd.snapshot", "-openbao-snapshot", "openbao.snapshot"}

func TestRun_HandsTheRecoveryWhatTheFlagsNameAndReportsHowItEnded(t *testing.T) {
	want := recovery.Recovery{
		Helper: recovery.Helper{Address: "203.0.113.9", KeyFile: "id", KnownHostsFile: "hosts"},
		Controls: []recovery.Control{{Name: "cp-1", Address: netip.MustParseAddr("10.0.0.97")},
			{Name: "cp-2", Address: netip.MustParseAddr("10.0.0.98")}, {Name: "cp-3", Address: netip.MustParseAddr("10.0.0.99")}},
		Workers: []string{"wk-1", "wk-2"}, API: netip.MustParseAddrPort("10.0.0.3:6443"),
		SecretsFile: "secrets.yaml", EtcdSnapshot: "etcd.snapshot", OpenBaoSnapshot: "openbao.snapshot",
	}
	for name, tc := range map[string]struct {
		ended error
		code  int
	}{
		"both stores are back":         {nil, exitRecovered},
		"the recovery stopped at etcd": {errors.New("stopped at etcd"), exitFailed},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var got recovery.Recovery

			code := run(wholeCommand, &stderr, func(r recovery.Recovery) error {
				got = r
				return tc.ended
			})

			assert.Equal(t, tc.code, code, "the exit code; stderr: %s", stderr.String())
			assert.Equal(t, want, got, "the recovery it started")
			if tc.ended != nil {
				assert.Contains(t, stderr.String(), tc.ended.Error())
			}
		})
	}
}

func TestRun_RefusesACommandLineItCannotReadBeforeItStartsARecovery(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no flag at all":                     {nil, "-helper"},
		"a control server without its name":  {append(wholeCommand[:8:8], "-control", "10.0.0.97"), "-control"},
		"a control server without its IP":    {append(wholeCommand[:8:8], "-control", "cp-1=here"), "-control"},
		"an API without its port":            {append(wholeCommand[:8:8], "-api", "10.0.0.3"), "-api"},
		"a flag that skips the server check": {append(wholeCommand[:len(wholeCommand):len(wholeCommand)], "-force"), "-force"},
		"an argument beside the flags":       {append(wholeCommand[:len(wholeCommand):len(wholeCommand)], "now"), "now"},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			started := false

			code := run(tc.args, &stderr, func(recovery.Recovery) error {
				started = true
				return nil
			})

			assert.Equal(t, exitUsage, code, "the exit code for %v", tc.args)
			assert.False(t, started, "a recovery started from %v", tc.args)
			assert.Contains(t, stderr.String(), tc.want)
		})
	}
}

func TestUntilStopped_EndsTheRecoveryAtASignalSoThatItCleansUp(t *testing.T) {
	for _, signal := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(signal.String(), func(t *testing.T) {
			cleaned := false

			err := untilStopped(func(ctx context.Context) error {
				require.NoError(t, syscall.Kill(os.Getpid(), signal))
				<-ctx.Done()
				cleaned = true
				return ctx.Err()
			})

			require.ErrorIs(t, err, context.Canceled)
			assert.True(t, cleaned)
		})
	}
}
