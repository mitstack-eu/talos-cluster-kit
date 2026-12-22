// Command worker-image builds a Cloud pool's worker image, or makes a dedicated server's image server, from inside the
// cluster, in the two steps its Job runs apart.
//
// Usage:
//
//	worker-image render --config-name <name> --profile <profile JSON> <control-plane configuration >user-data
//	worker-image render-dedicated --release <release> --profile <profile JSON> --box <box JSON> [--extensions <images>] --pin-file <file> <control-plane configuration >user-data
//	worker-image create --order <order JSON> --user-data <file> [--pin-file <file>]
//
// render prints the worker builder's user data, read from the configuration a control-plane node runs and annotated with
// the name given, and exits 3, printing nothing on stdout, when that configuration lacks a key or an identity field.
// render-dedicated prints the image server's user data alike, building the image with each space-separated system
// extension --extensions names, writes the pin of its TLS key to the pin file, and exits 3 when the profile needs an
// extension it lacks. create orders the server with the token HCLOUD_TOKEN holds unless one stands, labelled with the
// pin the pin file holds, on the smallest-disk type of the order's that Hetzner sells now in one of its locations, and
// exits 3 when Hetzner refuses the order with a 4xx other than 429 and 1 on a failure a retry may clear. Each exits 2 on
// a wrong call. It exists because the image is rendered from the keys a control-plane node runs with, since the
// install's copy of them is gone with its builder.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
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
	if controlplane.RefusesWorkerBuild(err) {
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
		name := flags.String("config-name", "", "the name the worker's configuration is annotated with")
		profile := flags.String("profile", "", "the worker profile as JSON")
		if err := flags.Parse(args[1:]); err != nil || *name == "" || *profile == "" {
			return usage("render takes --config-name and --profile")
		}
		controlPlane, err := io.ReadAll(stdin)
		if err != nil {
			fmt.Fprintf(stderr, "worker-image: reading the control plane's configuration: %v\n", err)
			return exitFailed
		}
		userData, err := workerimage.Render(controlPlane, *name, *profile)
		if err != nil {
			return failed(stderr, err)
		}
		if _, err := io.WriteString(stdout, userData); err != nil {
			fmt.Fprintf(stderr, "worker-image: writing the user data: %v\n", err)
			return exitFailed
		}
		return 0
	case "render-dedicated":
		release := flags.String("release", "", "the release the configuration is annotated with")
		profile := flags.String("profile", "", "the worker profile as JSON")
		box := flags.String("box", "", "the dedicated server as JSON")
		extensions := flags.String("extensions", "", "the system extensions the worker's image carries, space-separated")
		pinFile := flags.String("pin-file", "", "the file the image server's pin is written to")
		if err := flags.Parse(args[1:]); err != nil || *release == "" || *profile == "" || *box == "" || *pinFile == "" {
			return usage("render-dedicated takes --release, --profile, --box and --pin-file")
		}
		controlPlane, err := io.ReadAll(stdin)
		if err != nil {
			fmt.Fprintf(stderr, "worker-image: reading the control plane's configuration: %v\n", err)
			return exitFailed
		}
		userData, pin, err := workerimage.RenderDedicated(controlPlane, workerimage.DedicatedImage{
			Release: *release, Profile: *profile, Box: *box, Extensions: strings.Fields(*extensions),
		}, time.Now())
		if err != nil {
			return failed(stderr, err)
		}
		if err := os.WriteFile(*pinFile, []byte(pin), 0o600); err != nil {
			fmt.Fprintf(stderr, "worker-image: writing the pin: %v\n", err)
			return exitFailed
		}
		if _, err := io.WriteString(stdout, userData); err != nil {
			fmt.Fprintf(stderr, "worker-image: writing the user data: %v\n", err)
			return exitFailed
		}
		return 0
	case "create":
		order := flags.String("order", "", "the server's order as JSON")
		userDataFile := flags.String("user-data", "", "the file holding the server's user data")
		pinFile := flags.String("pin-file", "", "the file holding the image server's pin, for a dedicated server's image server")
		if err := flags.Parse(args[1:]); err != nil || *order == "" || *userDataFile == "" {
			return usage("create takes --order and --user-data")
		}
		userData, err := os.ReadFile(*userDataFile)
		if err != nil {
			fmt.Fprintf(stderr, "worker-image: reading the user data: %v\n", err)
			return exitFailed
		}
		var pin []byte
		if *pinFile != "" {
			if pin, err = os.ReadFile(*pinFile); err != nil {
				fmt.Fprintf(stderr, "worker-image: reading the pin: %v\n", err)
				return exitFailed
			}
		}
		api, err := cloud()
		if err != nil {
			fmt.Fprintf(stderr, "worker-image: %v\n", err)
			return exitFailed
		}
		ctx, cancel := context.WithTimeout(context.Background(), orderTimeout)
		defer cancel()
		var created bool
		if pin == nil {
			created, err = workerimage.Create(ctx, api, *order, string(userData))
		} else {
			created, err = workerimage.CreateImageServer(ctx, api, *order, string(userData), string(pin))
		}
		if err != nil {
			return failed(stderr, err)
		}
		if !created {
			fmt.Fprintln(stderr, "worker-image: the server stands already, so none is ordered")
		}
		return 0
	default:
		return usage("takes render, render-dedicated or create, not %q", args[0])
	}
}
