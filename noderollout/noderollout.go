// Package noderollout renders the Job that gives each running node of one zone the machine configuration a kit release
// renders for it, without a reboot, and the Talos release the kit pins, whose upgrade reboots each node in turn, from
// inside the cluster, so no configuration and no key leaves it.
package noderollout

import (
	_ "embed"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/internal/check"
	"github.com/mitstack-eu/talos-cluster-kit/internal/tmpl"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/redundant"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

var (
	//go:embed job.yaml
	jobTemplate string
	//go:embed scripts/apply-machine-config.sh
	script string
)

var job = tmpl.Must("the machine configuration rollout Job", jobTemplate)

// rolloutNameRe and IsPath depend on this prefix and the shortDigestLen hex digits that follow it.
const (
	jobNamePrefix  = "mitstack-machine-config-"
	shortDigestLen = 12
	digestPrefix   = "sha256:"
)

// The waits of the Job's script and its retries, from which the Job's deadline is reckoned.
const (
	backoffLimit       = 3
	nodeWaitSeconds    = 300
	upgradeWaitSeconds = 900
	// drainWaitSeconds outlasts a pod that asks for a long time to stop, since a drain that runs out frees the node and
	// starts anew.
	drainWaitSeconds = 600
	// attemptStartSeconds covers a pod's scheduling and image pull and the delay before a retry, which Kubernetes
	// counts against the deadline too.
	attemptStartSeconds = 600
)

// maxNameLength is the longest name Kubernetes takes as a label value, which the Job's job-name label is.
const maxNameLength = 63

// nodeCalls, drainCalls and upgradeCalls are how many of the script's calls each wait bounds, read from the script itself
// so a call it gains raises the deadline.
var nodeCalls, drainCalls, upgradeCalls = boundedCalls("node_wait"), boundedCalls("drain_wait"), boundedCalls("upgrade_wait")

// boundedCalls counts the script's calls wait bounds: each timeout, kubectl wait and the etcd watch's own deadline.
func boundedCalls(wait string) int {
	n := len(regexp.MustCompile(`timeout "\$`+wait+`"|--timeout="\$\{`+wait+`\}s"|SECONDS \+ `+wait).FindAllString(script, -1))
	if n == 0 {
		panic("the machine configuration rollout script bounds no call by " + wait)
	}
	return n
}

// deadline is the seconds past which Kubernetes fails a Job changing nodes nodes, longer than every attempt making each
// of the script's bounded calls at each node.
func deadline(nodes int) int {
	return (backoffLimit + 1) * (attemptStartSeconds + nodes*(nodeCalls*nodeWaitSeconds+drainCalls*drainWaitSeconds+upgradeCalls*upgradeWaitSeconds))
}

// The annotations on a rollout's Job that name, comma-separated, what read serving as its zone started.
const (
	HealthyAnnotation  = "mitstack.dev/healthy-applications"
	UnsealedAnnotation = "mitstack.dev/unsealed-openbao-members"
	EtcdAnnotation     = "mitstack.dev/serving-etcd-members"
)

// rolloutNameRe matches what a rollout Job's name holds past its prefix: the short digest, then the zone, which a
// rollout an earlier release committed for every zone at once leaves out.
var rolloutNameRe = regexp.MustCompile(`^[0-9a-f]{12}(-[a-z0-9]([-a-z0-9]*[a-z0-9])?)?$`)

// ErrGateCannotPass refuses a zone whose gate fails on the node report it starts from, since the zone's nodes would
// change and the next zone wait on a gate nothing the rollout does makes pass.
var ErrGateCannotPass = errors.New("the gate after the zone cannot pass")

// Release is what a node's nodeconfig.MachineConfigAnnotation names once it runs the configuration of the kit release
// whose tools image is toolsImage: that image's digest, since the image carries the machine-config that renders it.
func Release(toolsImage string) (string, error) {
	if err := check.DigestRef(toolsImage); err != nil {
		return "", fmt.Errorf("tools image: %w", err)
	}
	_, digest, _ := strings.Cut(toolsImage, "@")
	return digest, nil
}

// JobName is the name of the Job that gives zone's nodes release, by which Argo CD lists it.
func JobName(release, zone string) string {
	hex := strings.TrimPrefix(release, digestPrefix)
	return jobNamePrefix + hex[:min(shortDigestLen, len(hex))] + "-" + zone
}

// Path is where the cluster repository holds release's rollout of zone, so the cluster's own Application applies it
// while main holds the file and prunes its Job once main does not.
func Path(release, zone string) string { return etcd.RemovalDir + JobName(release, zone) + ".yaml" }

// IsPath reports whether path is one Path gives, or one an earlier release gave a rollout of every zone at once, by
// which a block lists the rollouts main holds.
func IsPath(path string) bool {
	name, inDir := strings.CutPrefix(path, etcd.RemovalDir+jobNamePrefix)
	short, isYAML := strings.CutSuffix(name, ".yaml")
	return inDir && isYAML && rolloutNameRe.MatchString(short)
}

// Rollout names the release and the zone whose nodes take it, and the node report that must show etcd able to lose
// any one member.
type Rollout struct {
	// ToolsImage is the image built from tools/Dockerfile, by digest, which carries talosctl, kubectl, jq and the
	// machine-config of the release it names.
	ToolsImage string
	// Zone is the zone whose nodes the Job changes, by their topology.kubernetes.io/zone label.
	Zone string
	// Nodes is how many of the zone's nodes are behind, by which the Job's deadline is reckoned.
	Nodes int
	// Report is the newest node report, whose etcd members must each read serving, whose serving members and Healthy
	// Applications the Job records for the gate after its zone, and whose kubelets, each read verified, let each
	// control-plane node's API server verify kubelets.
	Report report.Read
	// StepStart is when the Update began, so a report read before then proves nothing.
	StepStart time.Time
	// Guard is block-kit's redundancy guard, which the block passes.
	Guard redundant.Guard
	// WithoutOpenBao is whether the cluster runs no OpenBao, so the Job records no OpenBao member and its gate judges
	// none; the zero value judges OpenBao.
	WithoutOpenBao bool
	// Components is the release the cluster runs, by which the gate judges a component one of whose instances waits.
	Components []components.Manifest
	// IsolatesJobs is whether the cluster's runners isolate each CI job, so every worker upgrades through its platform's
	// crun installer, the one that keeps the runtime its job pods name.
	IsolatesJobs bool
	// WorkerConfig is what a worker booted from the release's worker image names its configuration by, which the Job
	// reads as the release's since the release renders the same one; empty has it read only the release's own name so.
	WorkerConfig string
	// APINodes are the addresses the plane builds its control-plane nodes at, which each worker reaches the API at beside
	// those running now, so it still finds a node replaced after the rollout.
	APINodes []netip.Addr
}

// Job renders the objects that give each node of r.Zone r's release and the kit's Talos release, in the namespace the
// node report creates, once r.Guard finds that etcd keeps every member but any one serving, since the Job changes a
// control-plane node at a time, and on a plane of one member once that member reads serving since r.StepStart. It
// refuses with ErrGateCannotPass a report the gate after the zone would already fail on.
func Job(r Rollout) ([]byte, error) {
	release, err := Release(r.ToolsImage)
	if err != nil {
		return nil, err
	}
	if err := check.DNS1123Label(r.Zone); err != nil {
		return nil, fmt.Errorf("the rollout's zone %q: %w", r.Zone, err)
	}
	if name := JobName(release, r.Zone); len(name) > maxNameLength {
		return nil, fmt.Errorf("the rollout's zone %q names its Job %s, longer than the %d characters Kubernetes takes", r.Zone, name, maxNameLength)
	}
	installers, err := installerTable()
	if err != nil {
		return nil, err
	}
	talos, kubernetes := tools.Pin("TALOS_VERSION"), tools.Pin("KUBERNETES_VERSION")
	if talos == "" || kubernetes == "" {
		return nil, errors.New("tools.env pins no TALOS_VERSION or KUBERNETES_VERSION, so no node's release can change")
	}
	members, err := r.Report.EtcdMembers()
	if err != nil {
		return nil, err
	}
	if len(members) == 0 {
		return nil, errors.New("the node report lists no etcd member, so no node's configuration changes")
	}
	if err := allowChanges(r, members); err != nil {
		return nil, err
	}
	verifyKubelets, err := r.Report.EveryKubeletVerified()
	if err != nil {
		return nil, err
	}
	start, err := ReadBaseline(r.Report)
	if err != nil {
		return nil, err
	}
	start.Components = r.Components
	if r.WithoutOpenBao {
		start.Unsealed, start.WithoutOpenBao = []string{}, true
	}
	if unread := start.unread(); unread != "" {
		return nil, fmt.Errorf("%w: the node report reads no %s, so it would judge zone %s by none, and no node changes", ErrGateCannotPass, unread, r.Zone)
	}
	failed, err := start.Gate(r.Report)
	if err != nil {
		return nil, err
	}
	if failed != "" {
		return nil, fmt.Errorf("%w: %s before any node of zone %s changes, so no node changes", ErrGateCannotPass, failed, r.Zone)
	}
	if r.Nodes < 1 {
		return nil, fmt.Errorf("the rollout of zone %s names no node behind, so no deadline bounds its Job", r.Zone)
	}
	if len(r.APINodes) == 0 {
		return nil, fmt.Errorf("the rollout of zone %s names no control-plane node's address, so its workers would reach the API through the load balancer alone", r.Zone)
	}
	apiNodes := make([]string, len(r.APINodes))
	for i, addr := range r.APINodes {
		apiNodes[i] = addr.String()
	}
	return tmpl.Execute(job, map[string]string{
		"Name":           JobName(release, r.Zone),
		"Namespace":      nodeconfig.TalosAPINamespace,
		"Release":        release,
		"Zone":           r.Zone,
		"Healthy":        strings.Join(start.Healthy, ","),
		"Unsealed":       strings.Join(start.Unsealed, ","),
		"Etcd":           strings.Join(start.Etcd, ","),
		"Talos":          talos,
		"Kubernetes":     kubernetes,
		"Installers":     installers,
		"Image":          r.ToolsImage,
		"Script":         script,
		"BackoffLimit":   strconv.Itoa(backoffLimit),
		"Deadline":       strconv.Itoa(deadline(r.Nodes)),
		"NodeWait":       strconv.Itoa(nodeWaitSeconds),
		"DrainWait":      strconv.Itoa(drainWaitSeconds),
		"UpgradeWait":    strconv.Itoa(upgradeWaitSeconds),
		"VerifyKubelets": strconv.FormatBool(verifyKubelets),
		"IsolateJobs":    strconv.FormatBool(r.IsolatesJobs),
		"HoldTaint":      nodeconfig.JobIsolationHold,
		"WorkerConfig":   r.WorkerConfig,
		"APINodes":       strings.Join(apiNodes, ","),
	})
}

// installerTable is each platform's installer as the Job's script reads them, "<platform>=<image>" apart by spaces,
// with the installer of a node carrying the crun extension under "<platform>+crun".
func installerTable() (string, error) {
	installers, err := tools.Installers()
	if err != nil {
		return "", err
	}
	crun, err := tools.CrunInstallers()
	if err != nil {
		return "", err
	}
	for platform, ref := range crun {
		installers[platform+"+crun"] = ref
	}
	pairs := make([]string, 0, len(installers))
	for _, platform := range slices.Sorted(maps.Keys(installers)) {
		pairs = append(pairs, platform+"="+installers[platform])
	}
	return strings.Join(pairs, " "), nil
}

const etcdMembers = "etcd members"

// allowChanges asks r.Guard to allow changing each etcd member in turn, and judges the only member of a plane of one by
// its own reading, since the guard counts only the members a change leaves and a set of one leaves none.
func allowChanges(r Rollout, members []report.Member) error {
	if len(members) == 1 {
		only := redundant.Set{Name: etcdMembers, Members: members, Minimum: redundant.NoRedundancy}
		if err := r.Guard.Allow(only, members[0].Name, r.StepStart); err != nil {
			return err
		}
		return onlyMemberServing(members[0], r.StepStart)
	}
	set := redundant.Set{Name: etcdMembers, Members: members, Minimum: redundant.AllButOne}
	for _, m := range members {
		if err := r.Guard.Allow(set, m.Name, r.StepStart); err != nil {
			return err
		}
	}
	return nil
}

// onlyMemberServing refuses, in the guard's held form, a change to m unless m reads serving since stepStart.
func onlyMemberServing(m report.Member, stepStart time.Time) error {
	at := func(t time.Time) string { return t.UTC().Format(time.RFC3339) }
	var reading string
	switch {
	case m.Reading == nil:
		reading = fmt.Sprintf("%q has no reading", m.Name)
	case m.Reading.At.Before(stepStart):
		reading = fmt.Sprintf("%q read at %s, before the step began", m.Name, at(m.Reading.At))
	case !m.Reading.Serving:
		reading = fmt.Sprintf("%q read not serving at %s", m.Name, at(m.Reading.At))
	default:
		return nil
	}
	return fmt.Errorf("refused:%s: changing %q, the only one of the %s, needs it serving, judged by readings since %s: %s",
		redundant.ClassBelowMinimum, m.Name, etcdMembers, at(stepStart), reading)
}
