// Command recover-cluster brings etcd and OpenBao back on three new control servers from one snapshot of each.
//
// Usage: recover-cluster -helper 203.0.113.9 -ssh-key id_ed25519 -known-hosts known_hosts -secrets talos-secrets.yaml
// -control cp-1=10.0.0.11 -control cp-2=10.0.0.12 -control cp-3=10.0.0.13 -keep worker-1 -keep worker-2
// -api 10.0.0.2:6443 -etcd-snapshot etcd.snapshot -openbao-snapshot openbao.snapshot
//
// It runs on a workstation and logs in to the helper server itself, so nobody opens a login of their own or types a
// command there. It refuses while an old control server may be alive, prints each step's time and stops at the first
// step that fails. It exits 0 once both stores are back and nothing of it is left on the helper server, 2 on a command
// line it cannot read, and else 1 with the reason. It exists so a cluster that lost all its control servers comes back by
// one reviewed command, as the kit's README sets out.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mitstack-eu/talos-cluster-kit/recovery"
)

const (
	exitRecovered = 0
	exitFailed    = 1
	exitUsage     = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr, func(r recovery.Recovery) error {
		return untilStopped(func(ctx context.Context) error { return r.Run(ctx, os.Stdout) })
	}))
}

// untilStopped also takes SIGPIPE, which would else end this program without its clean-up when its reader goes.
func untilStopped(run func(context.Context) error) error {
	signal.Ignore(syscall.SIGPIPE)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	return run(ctx)
}

func run(args []string, stderr io.Writer, recover func(recovery.Recovery) error) int {
	r, err := parse(args, stderr)
	if err != nil {
		fmt.Fprintf(stderr, "recover-cluster: %v\n", err)
		return exitUsage
	}
	if err := recover(r); err != nil {
		fmt.Fprintf(stderr, "recover-cluster: %v\n", err)
		return exitFailed
	}
	return exitRecovered
}

func parse(args []string, stderr io.Writer) (recovery.Recovery, error) {
	var r recovery.Recovery
	flags := flag.NewFlagSet("recover-cluster", flag.ContinueOnError)
	flags.SetOutput(stderr)
	for _, path := range []struct {
		to          *string
		name, usage string
	}{
		{&r.Helper.Address, "helper", "the helper server's address"},
		{&r.Helper.KeyFile, "ssh-key", "the file of the SSH key that logs in to the helper server as root"},
		{&r.Helper.KnownHostsFile, "known-hosts", "the file that holds the helper server's host key"},
		{&r.SecretsFile, "secrets", "the file of the cluster's Talos secrets"},
		{&r.EtcdSnapshot, "etcd-snapshot", "the opened copy of etcd"},
		{&r.OpenBaoSnapshot, "openbao-snapshot", "the opened copy of OpenBao"},
	} {
		flags.StringVar(path.to, path.name, "", path.usage)
	}
	flags.Func("control", "a new control server as name=address, given three times, the first restoring etcd", func(value string) error {
		name, address, _ := strings.Cut(value, "=")
		parsed, err := netip.ParseAddr(address)
		r.Controls = append(r.Controls, recovery.Control{Name: name, Address: parsed})
		return err
	})
	flags.Func("keep", "a worker that is still there, given once for each, since any other loses its Node object", func(value string) error {
		r.Workers = append(r.Workers, value)
		return nil
	})
	flags.Func("api", "the private address and port of the cluster's API", func(value string) (err error) {
		r.API, err = netip.ParseAddrPort(value)
		return err
	})
	if err := flags.Parse(args); err != nil {
		return r, err
	}
	if flags.NArg() > 0 {
		return r, fmt.Errorf("takes no argument beside its flags, got %q", flags.Args())
	}
	given := map[string]bool{}
	flags.Visit(func(f *flag.Flag) { given[f.Name] = true })
	var missing []string
	for _, name := range []string{"helper", "ssh-key", "known-hosts", "secrets", "control", "api", "etcd-snapshot", "openbao-snapshot"} {
		if !given[name] {
			missing = append(missing, "-"+name)
		}
	}
	if len(missing) > 0 {
		return r, fmt.Errorf("needs %s", strings.Join(missing, ", "))
	}
	return r, nil
}
