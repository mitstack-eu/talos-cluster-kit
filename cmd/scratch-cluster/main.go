// Command scratch-cluster builds a small kit cluster on the Hetzner scratch account from a named kit commit, with its
// repository in a GitHub organisation and its own stand-in for the platform, runs a component's own checks, and tears
// down what carries its label.
//
// Usage, from cmd/scratch-cluster, its own module: go run . -label <run> -tools-image <ref> [-commit <sha>] [(-harbor | -harbor-on-disk) [-harbor-slow-push <duration>]] [-autoscaler] [-route-keeper] [-every-location [-update-readings [-replace cloud-worker/<key>] |-zone-outage-check | -way-back-check]] [-telemetry] [-pod-security-rules] [-gateway-egress-ports <ports>] [-reach-hosts <file> [-reach-hosts-next <file>] [-attack]] [-calls-through-cluster]
// or go run . -label <run> -recovery-practice prepare|judge
// or go run . -label <run> -teardown [-keep-github]
//
// It exists so a change to a component is proven on a real cluster before a release carries it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"
)

const (
	keyHetznerToken   = "HCLOUD_SCRATCH_TOKEN"
	keyGitHubOwner    = "GITHUB_SCRATCH_OWNER"
	keyGitHubToken    = "GITHUB_SCRATCH_TOKEN"
	keyScalewayAccess = "SCW_SCRATCH_ACCESS_KEY"
	keyScalewaySecret = "SCW_SCRATCH_SECRET_KEY"
	keyEgress         = "MITSTACK_EGRESS_IPV4"
)

const (
	exitOK      = 0
	exitFailed  = 1
	exitRefused = 2
)

var commitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

type scalewayKeys struct {
	access, secret string
}

type inputs struct {
	label  runLabel
	commit string
	harbor bool
	// harborOnDisk binds no bucket, so Harbor keeps its layers on the cluster's disks.
	harborOnDisk bool
	// harborSlowPush is the least time the run's push of one layer to Harbor lasts; zero sends none.
	harborSlowPush time.Duration
	autoscaler     bool
	// routeKeeper has the cluster hold the token of its whole Hetzner project, so it moves its own default route.
	routeKeeper bool
	// everyLocation keeps one worker in each location, so the cluster spreads its controllers as a large one does.
	everyLocation bool
	// updateReadings reads the page, the API and the pods' outgoing calls through an Update, and switches nothing off.
	updateReadings bool
	// replace is the one Cloud worker the update replaces, by the name an upgrade knows it by.
	replace string
	// zoneOutage takes the same readings through an Update, and then with each location switched off in turn.
	zoneOutage bool
	// wayBack deletes the web entrances an older commit never made, and reads what that commit then does.
	wayBack bool
	// telemetry ships the cluster's telemetry to the run's stand-in.
	telemetry bool
	// podSecurityRules checks the pod-security rules on the cluster, or readies it for the update that brings them.
	podSecurityRules bool
	// started is when the run started, since which each node's kubelet metrics and the cluster copy's records must have arrived.
	started time.Time
	// gatewayEgressPorts are the TCP ports the gateways forward beside 443; nil leaves 443 alone.
	gatewayEgressPorts []int
	teardown           bool
	// keepGitHub has a teardown send GitHub no delete and name what a person has to delete there.
	keepGitHub bool
	// toolsImage is the image the kit's CI pushed for the commit under the run's label, named by its digest.
	toolsImage string
	// inCommitTree is set when the run already stands in the named commit's tree with its tools image pinned.
	inCommitTree bool
	hetznerToken string
	githubOwner  string
	githubToken  string
	scaleway     scalewayKeys
	// egress is the operator's public address, the only one the jump host admits SSH from.
	egress netip.Addr
	// platform is the https origin of the run's stand-in, which the cluster's nodes call in place of the platform.
	platform string
	// platformToken is the token the stand-in keeps, which the kit opens the helpers' mailboxes under.
	platformToken string
	// reachHosts is the absolute path of the file of hosts the stand-in's reach route serves; empty serves none.
	reachHosts     string
	reachHostsNext string
	// attack needs reachHosts beside it, since the attack's hosts join the set the run serves.
	attack bool
	// recoveryPractice is the stage of the recovery practice to run on a cluster that stands, or empty for none.
	recoveryPractice string
	// callsThroughCluster sends the kit's own calls to Hetzner out through the cluster it updates, as a pod's leave.
	callsThroughCluster bool
}

// untilStopped ends the context on each signal that stops a run, so the run puts back what it switched off and then ends
// by itself.
func untilStopped() (context.Context, context.CancelFunc) {
	signals := []os.Signal{os.Interrupt, syscall.SIGTERM}
	// A run started to outlive its terminal has this signal ignored.
	if !signal.Ignored(syscall.SIGHUP) {
		signals = append(signals, syscall.SIGHUP)
	}
	// Go ends a process whose output nobody reads any more, unless something takes this signal. Ignoring it instead would
	// pass that on to every program the run starts.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
	return signal.NotifyContext(context.Background(), signals...)
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == standInCommand {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		code := serveStandIn(ctx, os.Args[2:], os.Stderr)
		stop()
		os.Exit(code)
	}
	ctx, stop := untilStopped()
	code := cli(os.Args[1:], os.Getenv, os.Stderr, func(_ context.Context, in inputs) error { return run(ctx, in) })
	stop()
	os.Exit(code)
}

// cli reads the flags, the five scratch keys and the egress address, refusing before start while any is missing or
// malformed; a refusal names each key and never its value.
func cli(args []string, getenv func(string) string, stderr io.Writer, start func(context.Context, inputs) error) int {
	flags := flag.NewFlagSet("scratch-cluster", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var label string
	var in inputs
	flags.StringVar(&label, "label", "", "the run's label, which every resource it makes carries")
	flags.StringVar(&in.commit, "commit", "", "the full sha of the kit commit to build; empty builds the checkout's HEAD")
	flags.BoolVar(&in.harbor, "harbor", false, "switch Harbor on and run its checks")
	flags.BoolVar(&in.harborOnDisk, "harbor-on-disk", false, "switch Harbor on with no bucket, so it keeps its layers on the cluster's disks, and run its checks")
	flags.Func("harbor-slow-push", "send Harbor one layer over its public name, slowly enough that the upload lasts at least this time, such as 90s",
		func(value string) (err error) {
			in.harborSlowPush, err = parseSlowPush(value)
			return err
		})
	flags.BoolVar(&in.autoscaler, "autoscaler", false, "switch the cluster autoscaler on, on a pool that may grow by one worker")
	flags.BoolVar(&in.routeKeeper, "route-keeper", false, "switch the route keeper on, which moves outgoing traffic off a lost gateway from inside the cluster "+
		"and holds the scratch project's Hetzner token there")
	flags.BoolVar(&in.everyLocation, "every-location", false, "keep one worker in each location instead of one worker in all")
	flags.BoolVar(&in.updateReadings, "update-readings", false, "read the page, the API and the pods' calls to the outside during the Update to -commit, "+
		"or while the run's settings change a cluster that stands at it, and switch nothing off")
	flags.StringVar(&in.replace, "replace", "", "with -update-readings, replace this one Cloud worker of a cluster that stands at -commit, such as cloud-worker/nbg1-1; "+
		"the same command carries on a replacement that a stopped run began")
	flags.BoolVar(&in.zoneOutage, "zone-outage-check", false, "read the page, the API and the pods' calls to the outside during the Update to -commit, then the page and the API with each location switched off in turn")
	flags.BoolVar(&in.wayBack, "way-back-check", false, "delete the web entrances outside the first location, then report what the older -commit does with the cluster")
	flags.BoolVar(&in.telemetry, "telemetry", false, "ship the cluster's telemetry to the stand-in and check what arrives from each node")
	flags.BoolVar(&in.podSecurityRules, "pod-security-rules", false, "check that the cluster refuses an app's account a change of its "+
		"namespace's Pod Security level and a privileged pod, or, on a commit without those rules, leave an app running for the update that brings them")
	flags.Func("gateway-egress-ports", "TCP ports the gateways forward beside 443, with commas between them, each checked by fetching a page from outside",
		func(list string) (err error) {
			in.gatewayEgressPorts, err = parsePorts(list)
			return err
		})
	flags.BoolVar(&in.teardown, "teardown", false, "delete everything carrying the label instead of building")
	flags.BoolVar(&in.keepGitHub, "keep-github", false, "with -teardown, delete nothing at GitHub and name the repository and the image versions a person has to delete")
	flags.StringVar(&in.recoveryPractice, "recovery-practice", "", "with a cluster that stands, prepare marks and copies both stores before the control "+
		"servers are deleted, and judge reads the marks once recover-cluster has brought the stores back; neither makes or deletes a server")
	flags.StringVar(&in.toolsImage, "tools-image", "", "the tools image the kit's CI pushed for the commit under the run's label")
	flags.BoolVar(&in.inCommitTree, "in-commit-tree", false, "set by the run itself when it builds inside the named commit")
	flags.StringVar(&in.reachHosts, "reach-hosts", "", `a file of the hosts the stand-in's reach route serves, one "<block> <host> <port>" a line`)
	flags.StringVar(&in.reachHostsNext, "reach-hosts-next", "", "a second hosts file the stand-in serves once the guard holds the first, "+
		"which the run reads the guard taking")
	flags.BoolVar(&in.attack, "attack", false, "try from a pod each refusal of the egress guard, its deny list and its image's signature")
	flags.BoolVar(&in.callsThroughCluster, "calls-through-cluster", false, "with a cluster that stands, send the kit's own calls to Hetzner out through "+
		"that cluster's network and gateways during the Update, as the calls of an operator inside the cluster leave")
	if err := flags.Parse(args); err != nil {
		return exitRefused
	}
	in.label = runLabel(label)
	refusals := checkReachHostsFlag("-reach-hosts", &in.reachHosts)
	if in.harbor && in.harborOnDisk {
		refusals = append(refusals, "-harbor runs Harbor on a bucket and -harbor-on-disk on the cluster's disks, so a run takes one of them")
	}
	in.harbor = in.harbor || in.harborOnDisk
	if in.harborSlowPush > 0 && !in.harbor {
		refusals = append(refusals, "-harbor-slow-push pushes to the run's Harbor, so it takes -harbor or -harbor-on-disk beside it")
	}
	refusals = append(refusals, checkReachHostsFlag("-reach-hosts-next", &in.reachHostsNext)...)
	if in.reachHostsNext != "" && in.reachHosts == "" {
		refusals = append(refusals, "-reach-hosts-next grows the set -reach-hosts names, so it takes -reach-hosts beside it")
	}
	if in.attack && in.reachHosts == "" {
		refusals = append(refusals, "-attack runs against the hosts -reach-hosts names, so it takes -reach-hosts beside it")
	}
	refusals = append(refusals, checkOutageFlags(in)...)
	refusals = append(refusals, checkCallsThroughClusterFlag(in)...)
	if in.keepGitHub && !in.teardown {
		refusals = append(refusals, "-keep-github changes what -teardown deletes, so it takes -teardown beside it")
	}
	if !in.label.valid() {
		refusals = append(refusals, fmt.Sprintf("-label %q is no run name: it takes %s", label, labelPattern))
	}
	if in.commit != "" && !commitPattern.MatchString(in.commit) {
		refusals = append(refusals, "-commit takes a commit's full 40-character lowercase sha")
	}
	refusals = append(refusals, checkRecoveryPracticeFlag(in)...)
	if !in.teardown && in.recoveryPractice == "" && in.toolsImage == "" {
		refusals = append(refusals, "-tools-image is unset: dispatch the kit's CI on the commit with the input scratch_label "+
			"set to the run's label, and pass the image its scratch tools image job prints")
	}
	keys := map[string]*string{
		keyHetznerToken: &in.hetznerToken, keyGitHubOwner: &in.githubOwner, keyGitHubToken: &in.githubToken,
		keyScalewayAccess: &in.scaleway.access, keyScalewaySecret: &in.scaleway.secret,
	}
	var unset []string
	for _, key := range []string{keyHetznerToken, keyGitHubOwner, keyGitHubToken, keyScalewayAccess, keyScalewaySecret} {
		if *keys[key] = getenv(key); *keys[key] == "" {
			unset = append(unset, key)
		}
	}
	if egress := getenv(keyEgress); egress == "" {
		unset = append(unset, keyEgress)
	} else if addr, err := netip.ParseAddr(egress); err != nil || !addr.Is4() {
		refusals = append(refusals, keyEgress+" takes your workstation's public IPv4 address, which the jump host alone admits SSH from")
	} else {
		in.egress = addr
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

	in.started = time.Now()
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

func run(ctx context.Context, in inputs) error {
	if in.teardown {
		return teardown(ctx, in)
	}
	if in.recoveryPractice != "" {
		return practiseRecovery(ctx, hetzner(in), in)
	}
	if err := refuseCallsThroughNoCluster(in); err != nil {
		return err
	}
	if !in.inCommitTree {
		return buildInCommit(ctx, in)
	}
	return buildCluster(ctx, in)
}
