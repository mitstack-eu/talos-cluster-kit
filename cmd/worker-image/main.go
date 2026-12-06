// Command worker-image builds a Cloud pool's worker image from inside the cluster, in the two steps its Job runs apart.
//
// Usage:
//
//	worker-image render --release <release> --profile <profile JSON> <control-plane configuration >user-data
//	worker-image create --order <order JSON> --user-data <file>
//
// render prints the worker builder's user data, read from the configuration a control-plane node runs, and exits 3,
// printing nothing on stdout, when that configuration lacks a key or an identity field. create orders the builder with
// the token HCLOUD_TOKEN holds unless one stands, on the first of the order's types Hetzner sells now in one of its
// locations, and exits 3 when Hetzner refuses the order with a 4xx other than 429 and 1 on a failure a retry may clear.
// Either exits 2 on a wrong call. It exists because the keys a worker joins with stand only on the control-plane nodes
// once the install's builder is gone.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const (
	exitFailed  = 1
	exitUsage   = 2
	exitRefused = workerimage.ExitRefused
)

// callTimeout bounds one call to Hetzner, and orderTimeout the listing, the create and the wait on its actions.
const (
	callTimeout  = 30 * time.Second
	orderTimeout = 10 * time.Minute
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, hetzner))
}

// hetzner is the Cloud API of the token HCLOUD_TOKEN holds.
func hetzner() (controlplane.API, error) {
	token := os.Getenv("HCLOUD_TOKEN")
	if token == "" {
		return nil, errors.New("HCLOUD_TOKEN holds no token")
	}
	calls := controlplane.Calls{
		HTTP:        &http.Client{Timeout: callTimeout},
		PollBackoff: func(retries int) time.Duration { return min(time.Duration(retries+1)*time.Second, 10*time.Second) },
	}
	return controlplane.NewAPI(token, "worker-image", calls), nil
}

// failed prints err, and exits refused when a retry meets it again, so the Job fails at once, and failed otherwise.
func failed(stderr io.Writer, err error) int {
	fmt.Fprintf(stderr, "worker-image: %v\n", err)
	if nodeconfig.RefusesWorker(err) || controlplane.RefusedByHetzner(err) {
		return exitRefused
	}
	return exitFailed
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer, cloud func() (controlplane.API, error)) int {
	usage := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "worker-image: "+format+"\n", a...)
		return exitUsage
	}
	if len(args) == 0 {
		return usage("takes render or create")
	}
	flags := flag.NewFlagSet("worker-image "+args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	switch args[0] {
	case "render":
		release := flags.String("release", "", "the release the configuration is annotated with")
		profile := flags.String("profile", "", "the worker profile as JSON")
		if err := flags.Parse(args[1:]); err != nil || *release == "" || *profile == "" {
			return usage("render takes --release and --profile")
		}
		controlPlane, err := io.ReadAll(stdin)
		if err != nil {
			fmt.Fprintf(stderr, "worker-image: reading the control plane's configuration: %v\n", err)
			return exitFailed
		}
		userData, err := workerimage.Render(controlPlane, *release, *profile)
		if err != nil {
			return failed(stderr, err)
		}
		if _, err := io.WriteString(stdout, userData); err != nil {
			fmt.Fprintf(stderr, "worker-image: writing the user data: %v\n", err)
			return exitFailed
		}
		return 0
	case "create":
		order := flags.String("order", "", "the worker builder's order as JSON")
		userDataFile := flags.String("user-data", "", "the file holding the worker builder's user data")
		if err := flags.Parse(args[1:]); err != nil || *order == "" || *userDataFile == "" {
			return usage("create takes --order and --user-data")
		}
		userData, err := os.ReadFile(*userDataFile)
		if err != nil {
			fmt.Fprintf(stderr, "worker-image: reading the user data: %v\n", err)
			return exitFailed
		}
		api, err := cloud()
		if err != nil {
			fmt.Fprintf(stderr, "worker-image: %v\n", err)
			return exitFailed
		}
		ctx, cancel := context.WithTimeout(context.Background(), orderTimeout)
		defer cancel()
		created, err := workerimage.Create(ctx, api, *order, string(userData))
		if err != nil {
			return failed(stderr, err)
		}
		if !created {
			fmt.Fprintln(stderr, "worker-image: the worker builder stands already, so none is ordered")
		}
		return 0
	default:
		return usage("takes render or create, not %q", args[0])
	}
}
