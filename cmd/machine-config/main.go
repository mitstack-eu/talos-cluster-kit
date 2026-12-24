// Command machine-config prints the configuration a release of this kit gives a running node.
//
// Usage: machine-config --release <tools image digest> [--forward-logs] [--verify-kubelets]
// [--api-nodes <address>,...] < running.yaml > next.yaml
//
// It reads the node's current machine configuration on stdin and writes the configuration the release renders for
// that node on stdout, through nodeconfig.Rerender, which --forward-logs has send the node's Talos service and kernel
// lines to the telemetry Collector, --verify-kubelets has a control-plane node's API server verify each kubelet's
// serving certificate against the cluster's authority, and --api-nodes names the control-plane nodes, at which a worker
// reaches the API beside the load balancer and which each one's certificate names. It exits 3, printing nothing, when
// the release changes a setting the node takes only at reboot or the node's kubelet runs another Kubernetes minor
// release than the kit pins, so the caller leaves that node as it runs; 2 on a wrong argument; 1 on any other failure.
// It exists because the cluster's keys live only on its nodes, so the rendering runs inside the cluster.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
)

const (
	exitFailed  = 1
	exitUsage   = 2
	exitRefused = 3
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("machine-config", flag.ContinueOnError)
	flags.SetOutput(stderr)
	release := flags.String("release", "", "the digest of the tools image whose release renders the configuration")
	forwardLogs := flags.Bool("forward-logs", false, "send the node's Talos service and kernel lines to the telemetry Collector")
	verifyKubelets := flags.Bool("verify-kubelets", false, "have a control-plane node's API server verify each kubelet's serving certificate")
	var apiNodes []netip.Addr
	flags.Func("api-nodes", "the addresses of the control-plane nodes, comma-separated, which a worker reaches the API at beside the load balancer", func(list string) error {
		var err error
		apiNodes, err = addresses(list)
		return err
	})
	if err := flags.Parse(args); err != nil {
		return exitUsage
	}
	switch {
	case *release == "":
		fmt.Fprintln(stderr, "machine-config: --release names no release")
		return exitUsage
	case flags.NArg() > 0:
		fmt.Fprintf(stderr, "machine-config: takes no argument beside its flags, got %q\n", flags.Args())
		return exitUsage
	}
	running, err := io.ReadAll(stdin)
	if err != nil {
		fmt.Fprintf(stderr, "machine-config: read the running configuration: %v\n", err)
		return exitFailed
	}
	var opts []nodeconfig.RerenderOption
	if *forwardLogs {
		opts = append(opts, nodeconfig.ForwardingLogs())
	}
	if *verifyKubelets {
		opts = append(opts, nodeconfig.VerifyingKubelets())
	}
	if len(apiNodes) > 0 {
		opts = append(opts, nodeconfig.ReachingAPIAt(apiNodes))
	}
	next, err := nodeconfig.Rerender(running, *release, opts...)
	switch {
	case errors.Is(err, nodeconfig.ErrRebootOnly), errors.Is(err, nodeconfig.ErrKubernetesMinorJump):
		fmt.Fprintf(stderr, "machine-config: %v\n", err)
		return exitRefused
	case err != nil:
		fmt.Fprintf(stderr, "machine-config: render the running configuration: %v\n", err)
		return exitFailed
	}
	if _, err := stdout.Write(next); err != nil {
		fmt.Fprintf(stderr, "machine-config: write the configuration: %v\n", err)
		return exitFailed
	}
	return 0
}

func addresses(list string) ([]netip.Addr, error) {
	var addrs []netip.Addr
	for part := range strings.SplitSeq(list, ",") {
		addr, err := netip.ParseAddr(part)
		if err != nil {
			return nil, err
		}
		addrs = append(addrs, addr)
	}
	return addrs, nil
}
