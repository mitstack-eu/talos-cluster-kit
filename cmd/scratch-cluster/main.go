// Command scratch-cluster builds a small kit cluster on the Hetzner scratch account from a named kit commit, with its
// repository in a test GitHub organisation, runs a component's own checks, and tears down what carries its label.
//
// Usage: go run ./cmd/scratch-cluster -label <run> [-commit <sha>] [-harbor] [-teardown]
//
// It exists so a change to a component is proven on a real cluster before a release carries it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"strings"
)

const (
	keyHetznerToken   = "HCLOUD_SCRATCH_TOKEN"
	keyGitHubOwner    = "GITHUB_SCRATCH_OWNER"
	keyGitHubToken    = "GITHUB_SCRATCH_TOKEN"
	keyScalewayAccess = "SCW_SCRATCH_ACCESS_KEY"
	keyScalewaySecret = "SCW_SCRATCH_SECRET_KEY"
	keyScalewayOrg    = "SCW_SCRATCH_ORGANIZATION_ID"
)

const (
	exitOK      = 0
	exitFailed  = 1
	exitRefused = 2
)

var commitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

type scalewayKeys struct {
	access, secret, organization string
}

// inputs is everything one run reads before it makes anything.
type inputs struct {
	label    runLabel
	commit   string
	harbor   bool
	teardown bool
	// toolsImage is set when the run already stands in the named commit's tree with its tools image pinned.
	toolsImage   string
	hetznerToken string
	githubOwner  string
	githubToken  string
	scaleway     scalewayKeys
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := cli(os.Args[1:], os.Getenv, os.Stderr, func(_ context.Context, in inputs) error { return run(ctx, in) })
	stop()
	os.Exit(code)
}

// cli reads the flags and the six scratch keys, refusing before start while any is missing or malformed; a refusal
// names each key and never its value.
func cli(args []string, getenv func(string) string, stderr io.Writer, start func(context.Context, inputs) error) int {
	flags := flag.NewFlagSet("scratch-cluster", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var label string
	var in inputs
	flags.StringVar(&label, "label", "", "the run's label, which every resource it makes carries")
	flags.StringVar(&in.commit, "commit", "", "the full sha of the kit commit to build; empty builds the checkout's HEAD")
	flags.BoolVar(&in.harbor, "harbor", false, "switch Harbor on and run its checks")
	flags.BoolVar(&in.teardown, "teardown", false, "delete everything carrying the label instead of building")
	flags.StringVar(&in.toolsImage, "tools-image", "", "set by the run itself when it builds inside the named commit")
	if err := flags.Parse(args); err != nil {
		return exitRefused
	}
	in.label = runLabel(label)

	var refusals []string
	if !in.label.valid() {
		refusals = append(refusals, fmt.Sprintf("-label %q is no run name: it takes %s", label, labelPattern))
	}
	if in.commit != "" && !commitPattern.MatchString(in.commit) {
		refusals = append(refusals, "-commit takes a commit's full 40-character lowercase sha")
	}
	keys := map[string]*string{
		keyHetznerToken: &in.hetznerToken, keyGitHubOwner: &in.githubOwner, keyGitHubToken: &in.githubToken,
		keyScalewayAccess: &in.scaleway.access, keyScalewaySecret: &in.scaleway.secret, keyScalewayOrg: &in.scaleway.organization,
	}
	var unset []string
	for _, key := range []string{keyHetznerToken, keyGitHubOwner, keyGitHubToken, keyScalewayAccess, keyScalewaySecret, keyScalewayOrg} {
		if *keys[key] = getenv(key); *keys[key] == "" {
			unset = append(unset, key)
		}
	}
	if len(unset) > 0 {
		refusals = append(refusals, "unset: "+strings.Join(unset, ", ")+
			"; the run reads each from the environment, so load the workspace .env with dotenv_load first")
	}
	if len(refusals) > 0 {
		fmt.Fprintln(stderr, "scratch-cluster refused before making anything:")
		for _, r := range refusals {
			fmt.Fprintln(stderr, "  "+r)
		}
		return exitRefused
	}

	if err := start(context.Background(), in); err != nil {
		var refused *refusal
		fmt.Fprintln(stderr, "scratch-cluster:", err)
		if errors.As(err, &refused) {
			return exitRefused
		}
		return exitFailed
	}
	return exitOK
}

// refusal is a stop before the run makes anything, as against a failure part way.
type refusal struct{ reason string }

func (r *refusal) Error() string { return r.reason }

func refuse(format string, args ...any) error { return &refusal{fmt.Sprintf(format, args...)} }

// run builds or tears down, whichever the inputs ask.
func run(ctx context.Context, in inputs) error {
	if in.teardown {
		return teardown(ctx, in)
	}
	if in.toolsImage == "" {
		return buildInCommit(ctx, in)
	}
	return buildCluster(ctx, in)
}
