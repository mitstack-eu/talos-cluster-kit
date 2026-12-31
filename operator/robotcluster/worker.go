package robotcluster

// A Robot worker's install outlasts a verb, so its hardware read and its write run in this process's background, each
// started by a subscribe, and keep their progress in the Cloud network's labels for every later call. Between them, a
// Job on a control-plane node orders the image server, since only those nodes hold the keys the worker joins with.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/reqcache"
	"github.com/mitstack-eu/block-kit/helpers/safe"
	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotworker"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
	"github.com/mitstack-eu/talos-cluster-kit/workerimage"
)

const (
	KeyWorkerInstall   = "mitstack.dev/worker-install"
	KeyWorkerInstallAt = "mitstack.dev/worker-install-at"
	// KeyWorkerMAC, KeyWorkerVLAN and KeyWorkerLocation hold the hardware read, the card in hex without colons, since a
	// label value holds none.
	KeyWorkerMAC      = "mitstack.dev/worker-mac"
	KeyWorkerVLAN     = "mitstack.dev/worker-vlan"
	KeyWorkerLocation = "mitstack.dev/worker-location"
	KeyWorkerServer   = "mitstack.dev/worker-server"
	// KeyWorkerJob holds the job of the Update that asked for the install, so only another Update starts it over.
	KeyWorkerJob     = "mitstack.dev/worker-job"
	KeyWorkerRelease = "mitstack.dev/worker-release"
	WorkerReading    = "reading"
	WorkerRead       = "read"
	WorkerRunning    = "running"
	// WorkerLost marks a write no running process holds, until a node report received since tells whether it landed.
	WorkerLost    = "lost"
	WorkerWritten = "written"
	WorkerFailed  = "failed"
	// KeyWorkerFailure names why a failed install failed when its refusal has a class of its own.
	KeyWorkerFailure   = "mitstack.dev/worker-failure"
	failureCardChanged = "card-changed"
	failureTakenBack   = "server-taken-back"
)

const (
	// RoleImageServer labels the short-lived server that builds and serves the worker's image, so Plane.Delete finds it.
	RoleImageServer controlplane.Role = "robot-image-server"
	// ImageServerImage is the Cloud image the image server boots, which runs the build in Docker.
	ImageServerImage = "docker-ce"
	// workerSubnet is the network's subnet on the vSwitch, whose first address is Hetzner's vSwitch gateway.
	workerSubnet = "10.0.1.0/24"
	// workerJoinWindow is how long a written worker may take to boot and join, since a dedicated server's firmware and
	// Talos boot run for minutes after the write, so a report before then that leaves it out proves no lost write.
	workerJoinWindow  = 15 * time.Minute
	imageServerFailed = "worker-image-server-failed"
	// helperReadTakes and helperWriteTakes are how long a helper's read and write take, from the helper's boot through
	// the server's rescue boot to the deposit, so a call looks for the answer only once that has passed.
	helperReadTakes  = 4 * time.Minute
	helperWriteTakes = 10 * time.Minute
	// imageServerPatience is how long a write is begun again while the image server it streams from gives no answer.
	imageServerPatience = time.Hour
)

var workerAddress = netip.MustParsePrefix("10.0.1.2/24")

// Worker is the Robot server the install writes, the names it and its vSwitch carry, and the firewall rules it adds.
type Worker struct {
	Server   int64
	Name     string
	VSwitch  string
	Hostname string
	// Address lies on the vSwitch subnet, whose first address is Hetzner's vSwitch gateway.
	Address netip.Prefix
	Rules   []robot.Rule
}

// WorkerFirewall is the worker's Robot firewall: replies, ping from the cluster's network, and the worker's own rules.
func WorkerFirewall(network netip.Prefix, w Worker) robot.Firewall {
	rules := append(robot.ReplyRules(), robot.Rule{Name: "icmp from network", IPVersion: "ipv4", SrcIP: network.String(), Protocol: "icmp", Action: "accept"})
	return robot.Firewall{Status: "active", FilterIPv6: true, WhitelistHOS: true, Input: append(rules, w.Rules...)}
}

func workerFor(p controlplane.Plane, server int64) Worker {
	name := RobotName(p.Subscription)
	return Worker{
		Server: server, Name: name, VSwitch: name, Hostname: p.Name("worker"), Address: workerAddress,
		Rules: []robot.Rule{{Name: "cluster network", IPVersion: "ipv4", SrcIP: controlplane.NetworkIPRange, Action: "accept"}},
	}
}

// awaitingWorker is p told whether st's network awaits the install of the dedicated server p places a worker on, and the
// location that worker runs in once it is written, since a worker not yet written has no node to take a pod.
func awaitingWorker(p controlplane.Plane, st controlplane.State) controlplane.Plane {
	network, _ := st.Network()
	p.AwaitsWorker = len(p.WorkerAddresses) > 0 && workerProgress(network) != WorkerWritten
	p.WorkerLocations = nil
	if location := network.Labels[KeyWorkerLocation]; !p.AwaitsWorker && slices.Contains(robot.Locations, location) {
		p.WorkerLocations = map[string]string{}
		for _, address := range p.WorkerAddresses {
			p.WorkerLocations[address] = location
		}
	}
	return p
}

// beginStep records the helper that a cut-off call left running this step, deletes any other a lost step left, or else
// begins a read or a write on a helper and records it under status, or records a helper whose clean-up failed for the
// next call to delete.
func (c convergence) beginStep(network controlplane.Network, what, status string, args []string) controlplane.Step {
	server := c.req.params.robotServer
	return c.claimed(network, controlplane.Step{What: fmt.Sprintf("%s dedicated server %d from a helper in its rescue system", what, server), Run: func(ctx context.Context) error {
		h, err := c.req.k.helperFor(ctx, c.plane, c.req.robot, status)
		if err != nil {
			return err
		}
		cloud := c.req.k.helperCloud(c.plane)
		unrecorded, err := cloud.unrecordedStep(ctx, status)
		if err != nil {
			return err
		}
		if unrecorded != nil {
			// Taking the step's answer writes the server's firewall, which another subscription may have named since.
			if err := c.robotTarget().admits(ctx); err != nil {
				if errors.As(err, new(*handler.Refused)) {
					_, swept := cloud.sweep(ctx)
					err = errors.Join(err, swept)
				}
				return err
			}
			unrecorded[KeyWorkerServer] = strconv.FormatInt(server, 10)
			return setWorkerProgress(ctx, c.plane, network.ID, status, unrecorded)
		}
		// A helper deleted here is this call's one wait on Hetzner, so the step begins in the next call.
		if swept, err := cloud.sweep(ctx); err != nil || swept > 0 {
			return err
		}
		if adopted(network.Labels) {
			if takenBack, err := c.robotTarget().takenBack(ctx); takenBack || err != nil {
				return c.leaveAlone(ctx, h, network, c.robotTarget(), robot.Pending{}, err)
			}
		}
		if status == WorkerReading && (network.Labels[KeyWorkerServer] == "" || workerProgress(network) == "") {
			// Begin's first call already changes the server in Robot, so a release must find it recorded.
			if err := setWorkerProgress(ctx, c.plane, network.ID, status, map[string]string{KeyWorkerServer: strconv.FormatInt(server, 10)}); err != nil {
				return err
			}
		}
		if !adopted(network.Labels) {
			if err := c.adopt(ctx, network.ID); err != nil {
				return err
			}
		}
		p, err := h.Begin(ctx, c.robotTarget().target(), args...)
		if err != nil && !cleanUpFailed(err) {
			return settlingWait(err, true)
		}
		labels, labelErr := pendingLabels(p)
		if labelErr != nil {
			return errors.Join(err, labelErr, h.Abandon(ctx, c.robotTarget().target(), p))
		}
		if err != nil {
			return errors.Join(err, recordLeftBegun(ctx, c.plane, network.ID, labels, err))
		}
		labels[KeyWorkerServer] = strconv.FormatInt(server, 10)
		if err := setWorkerProgress(ctx, c.plane, network.ID, status, labels); err != nil {
			// An unrecorded step is one no later call can take or clear, so it is cleared now.
			abandoned := h.Abandon(ctx, c.robotTarget().target(), p)
			left, labelErr := leftLabels(abandoned)
			if labelErr != nil || left == nil {
				return errors.Join(err, abandoned, labelErr)
			}
			return errors.Join(err, abandoned, recordLeftBegun(ctx, c.plane, network.ID, left, abandoned))
		}
		return nil
	}})
}

// recordLeftBegun records the step labels name, whose clean-up in left failed, with no read status beside it, so the
// next call abandons its helper rather than waiting on it.
func recordLeftBegun(ctx context.Context, p controlplane.Plane, networkID int64, labels map[string]string, left error) error {
	return recordStep(ctx, p, networkID, func(l map[string]string) {
		if l[KeyWorkerInstall] == WorkerReading {
			delete(l, KeyWorkerInstall)
		}
		maps.Copy(l, labels)
	}, left)
}

// adopted is whether a step since the last Update to name the server gave it the cluster's name.
func adopted(labels map[string]string) bool {
	return labels[KeyWorkerMAC] != "" || labels[KeyWorkerEmpty] != ""
}

func markAdopted(labels map[string]string) {
	if !adopted(labels) {
		labels[KeyWorkerEmpty] = "0"
	}
}

// adopt names the server the cluster's and records that before any further Robot call, whose failure would hide it.
func (c convergence) adopt(ctx context.Context, networkID int64) error {
	t := c.robotTarget()
	server, err := t.robot.Adoptable(ctx, t.server, t.name)
	if err != nil {
		return err
	}
	if server.Name != t.name {
		if err := t.robot.SetServerName(ctx, t.server, t.name); err != nil {
			return fmt.Errorf("naming dedicated server %d %s: %w", t.server, t.name, err)
		}
	}
	return setNetworkLabels(ctx, c.plane, networkID, markAdopted)
}

// settlingWait asks the platform to call again while Robot still applies a change, and returns any other error as it is.
func settlingWait(err error, redrive bool) error {
	var settling *robot.Settling
	if !errors.As(err, &settling) {
		return err
	}
	return &handler.Waiting{Detail: err.Error(), Redrive: redrive}
}

// taking is whether the labels record a step a helper runs, whose answer the next call takes.
func taking(labels map[string]string) bool {
	_, pending := pendingStep(labels)
	progress := labels[KeyWorkerInstall]
	return pending && (progress == WorkerReading || progress == WorkerRunning)
}

// takeStep takes the helper's answer, waiting until the time the step takes has passed while the mailbox is empty.
func (c convergence) takeStep(network controlplane.Network, p robot.Pending) controlplane.Step {
	server, progress := c.req.params.robotServer, workerProgress(network)
	what := "hardware read"
	if progress == WorkerRunning {
		what = "write"
	}
	return c.claimed(network, controlplane.Step{What: fmt.Sprintf("take the answer of the helper running dedicated server %d's %s", server, what), Run: func(ctx context.Context) error {
		h, err := c.req.k.Helper(ctx, c.plane, c.req.robot)
		if err != nil {
			return err
		}
		takenBack, unread := c.robotTarget().takenBack(ctx)
		if takenBack || errors.As(unread, new(*handler.Refused)) {
			return c.leaveAlone(ctx, h, network, c.robotTarget(), p, unread)
		}
		if unread != nil && (progress != WorkerRunning || network.Labels[KeyWorkerClosed] != "") {
			// A read's answer needs Robot to be recorded, and no later call could take it again.
			return unread
		}
		// A write's answer is lost once its mailbox expires, so it is taken at once, its reset left to a call that knows the owner.
		p.Taken = unread != nil
		out, done, err := h.Finish(ctx, c.robotTarget().target(), p)
		switch {
		case !done && err != nil:
			return err
		case !done && unread != nil:
			return unread
		case !done:
			return &handler.Waiting{Detail: fmt.Sprintf("the helper running dedicated server %d's %s has not answered since %s", server, what, workerProgressAt(network)),
				Redrive: true, LookAgainAt: c.lookAgainAt(network)}
		case unread != nil:
			err = unjudged(err, unread, p)
		}
		var labels map[string]string
		var status string
		if progress == WorkerReading {
			status, labels, err = c.readTaken(ctx, network, out, err)
		} else {
			status, labels, err = c.writeTaken(network, err)
		}
		if err := c.recordTaken(ctx, network, status, labels, err); err != nil || status != WorkerFailed || c.imageServerStands() {
			return err
		}
		return c.failedRefusal(network, labels[KeyWorkerFailure], c.plane.Now().UTC().Format(time.RFC3339))
	}})
}

// unjudged has p's clean-up, which ran without knowing the server's owner, fail for unread, not for a server taken back.
func unjudged(finished, unread error, p robot.Pending) error {
	var failed *robot.CleanUpFailed
	if !errors.As(finished, &failed) {
		return errors.Join(finished, &robot.CleanUpFailed{
			Err:  unread,
			Left: p,
		})
	}
	if joined, ok := failed.Err.(interface{ Unwrap() []error }); ok {
		failed.Err = errors.Join(append(slices.DeleteFunc(slices.Clone(joined.Unwrap()), onlyTaken), unread)...)
	}
	return finished
}

// lookAgainAt is when the step's helper should have answered, a minute from now once that has passed.
func (c convergence) lookAgainAt(network controlplane.Network) time.Time {
	begun, err := strconv.ParseInt(network.Labels[KeyWorkerInstallAt], 10, 64)
	takes := helperReadTakes
	if workerProgress(network) == WorkerRunning {
		takes = helperWriteTakes
	}
	now := c.plane.Now()
	if at := time.Unix(begun, 0).Add(takes); err == nil && at.After(now) {
		return at
	}
	return now.Add(time.Minute)
}

// readTaken records a read's card, VLAN and location, refuses a server that booted without UEFI, and begins a read
// whose helper never answered again until emptyReadsAllowed reads went unanswered.
func (c convergence) readTaken(ctx context.Context, network controlplane.Network, out string, finished error) (string, map[string]string, error) {
	stepErr, left := splitFinish(finished)
	var failed *robot.StepFailed
	switch {
	case errors.As(stepErr, &failed) && !shutOut(network.Labels, failed):
		return WorkerFailed, nil, c.logFailure("hardware read", stepErr, left)
	case stepErr != nil:
		empty, _ := strconv.Atoi(network.Labels[KeyWorkerEmpty])
		if empty+1 >= emptyReadsAllowed {
			return WorkerFailed, nil, c.logFailure(fmt.Sprintf("hardware read, after %d reads,", empty+1), stepErr, left)
		}
		c.logWarning("hardware read", stepErr)
		return WorkerReading, map[string]string{KeyWorkerEmpty: strconv.Itoa(empty + 1)}, left
	}
	hw, err := robot.ParseHardware(out)
	if err == nil && !hw.EFI {
		err = errors.New("the server booted its rescue system by legacy BIOS, and the worker's image boots by UEFI alone; switch the server to UEFI in its firmware and send an Update that names it")
	}
	if err != nil {
		return WorkerFailed, nil, c.logFailure("hardware read", err, left)
	}
	st, err := c.robotTarget().identify(ctx)
	if err != nil {
		return "", nil, errors.Join(err, left)
	}
	if st.vswitches == 0 {
		return "", nil, errors.Join(fmt.Errorf("no vSwitch is named %s, so the read's VLAN is unknown", RobotName(c.req.subID)), left)
	}
	return WorkerRead, map[string]string{
		KeyWorkerMAC: hex.EncodeToString(hw.MAC), KeyWorkerVLAN: strconv.Itoa(st.vswitch.VLAN), KeyWorkerLocation: st.server.Location(),
	}, left
}

// writeTaken records a write written, lost when its helper never answered or was shut out, read again while the image
// server is young and did not answer, and failed otherwise, leaving a written or failed write's image server to a later
// call since the helper's delete is this call's one wait on Hetzner.
func (c convergence) writeTaken(network controlplane.Network, finished error) (string, map[string]string, error) {
	stepErr, left := splitFinish(finished)
	var failed *robot.StepFailed
	var labels map[string]string
	status := WorkerWritten
	switch {
	case errors.As(stepErr, &failed) && failed.Status == robotworker.StatusImageServerSilent && !c.imageServerOld():
		c.logWarning("write", stepErr)
		return WorkerRead, nil, left
	case errors.As(stepErr, &failed) && failed.Status == robotworker.StatusCardChanged:
		status, left = WorkerFailed, c.logFailure("write", stepErr, left)
		labels = map[string]string{KeyWorkerFailure: failureCardChanged}
	case errors.As(stepErr, &failed) && !shutOut(network.Labels, failed):
		status, left = WorkerFailed, c.logFailure("write", stepErr, left)
	case stepErr != nil:
		c.logWarning("write", stepErr)
		return WorkerLost, nil, left
	}
	return status, labels, left
}

func (c convergence) imageServerStands() bool { return len(c.state.Servers[RoleImageServer]) > 0 }

// imageServerOld is whether the image server stood for imageServerPatience, after which its silence fails the write.
func (c convergence) imageServerOld() bool {
	standing, _, ok := c.imageServer()
	return !ok || !standing.Created.After(c.plane.Now().Add(-imageServerPatience))
}

// recordTaken records the step's outcome, keeping the helper's labels while left holds a clean-up that failed.
func (c convergence) recordTaken(ctx context.Context, network controlplane.Network, status string, labels map[string]string, left error) error {
	if status == "" {
		return errors.Join(left, recordLeft(ctx, c.plane, network.ID, left))
	}
	if labels == nil {
		labels = map[string]string{}
	}
	stepLabels, err := leftLabels(left)
	if err != nil {
		return errors.Join(err, left)
	}
	maps.Copy(labels, stepLabels)
	err = recordStep(ctx, c.plane, network.ID, func(l map[string]string) {
		if stepLabels == nil {
			clearStep(l)
		}
		if status == WorkerRead || status == WorkerWritten {
			delete(l, KeyWorkerEmpty)
		}
		delete(l, KeyWorkerFailure)
		if status == WorkerWritten {
			dropRead(l)
		}
		l[KeyWorkerInstall], l[KeyWorkerInstallAt] = status, strconv.FormatInt(c.plane.Now().Unix(), 10)
		maps.Copy(l, labels)
	}, left)
	if err != nil {
		err = fmt.Errorf("recording the worker install as %s: %w", status, err)
	}
	return errors.Join(err, left)
}

// recordStep writes change, and when that write fails still records what the failed clean-up in left left, since an
// unrecorded clean-up's reset would be made again.
func recordStep(ctx context.Context, p controlplane.Plane, networkID int64, change func(map[string]string), left error) error {
	if err := setNetworkLabels(ctx, p, networkID, change); err != nil {
		return errors.Join(err, recordLeft(ctx, p, networkID, left))
	}
	return nil
}

// shutOut is whether failed is the login of a helper whose call may have ended before it let the helper in.
func shutOut(labels map[string]string, failed *robot.StepFailed) bool {
	return failed.Status == loginFailed && labels[KeyWorkerBooted] == bootUnknown
}

// splitFinish parts what Finish answered into the step's own failure and a clean-up that failed after it.
func splitFinish(err error) (step, left error) {
	var failed *robot.CleanUpFailed
	if !errors.As(err, &failed) {
		return err, nil
	}
	var rest []error
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range joined.Unwrap() {
			if !errors.As(e, new(*robot.CleanUpFailed)) {
				rest = append(rest, e)
			}
		}
	}
	return errors.Join(rest...), failed
}

// logFailure logs why the step failed, since the refusal on later calls points at the operator's log.
func (c convergence) logFailure(what string, err, left error) error {
	log.Print(safe.LogSafe(fmt.Sprintf("%s: subscription %s: the %s of dedicated server %d failed: %v", c.req.k.cfg.Block, c.req.subID, what, c.req.params.robotServer, err), c.req.secrets...))
	return left
}

func (c convergence) logWarning(what string, err error) {
	log.Print(safe.LogSafe(fmt.Sprintf("%s: subscription %s: the %s of dedicated server %d left no answer: %v", c.req.k.cfg.Block, c.req.subID, what, c.req.params.robotServer, err), c.req.secrets...))
}

// leaveAlone ends p with no reset of the server, and fails the install unless unsure says why its owner is unknown.
func (c convergence) leaveAlone(ctx context.Context, h robot.Helper, network controlplane.Network, t robotTarget, p robot.Pending, unsure error) error {
	if err := c.abandonTaken(ctx, h, network, t, p, unsure); err != nil {
		return err
	}
	now := c.plane.Now()
	err := setNetworkLabels(ctx, c.plane, network.ID, func(l map[string]string) {
		clearStep(l)
		l[KeyWorkerInstall], l[KeyWorkerInstallAt] = WorkerFailed, strconv.FormatInt(now.Unix(), 10)
		l[KeyWorkerFailure] = failureTakenBack
		if c.req.job != "" {
			// The platform retries this Update, which must not read as a new one that asks for the install again.
			l[KeyWorkerJob] = c.req.job
		}
	})
	if err != nil || c.req.params.cloudOnly || c.imageServerStands() {
		return err
	}
	return c.failedRefusal(network, failureTakenBack, now.UTC().Format(time.RFC3339))
}

// abandonStep deletes the helper and mailbox the labels name and returns the firewall and boot of a server that is still
// the cluster's, recording an abandoned write lost, since it may have landed.
func (c convergence) abandonStep(network controlplane.Network, t robotTarget) controlplane.Step {
	return c.claimed(network, controlplane.Step{What: fmt.Sprintf("delete the helper of dedicated server %d and return its firewall and boot", t.server), Run: func(ctx context.Context) error {
		h, err := c.req.k.Helper(ctx, c.plane, t.robot)
		if err != nil {
			return err
		}
		p, err := leftPending(network.Labels)
		if err != nil {
			return err
		}
		// A written worker that owes no reset runs in the cluster, which repairs its name and vSwitch, and an Update that
		// starts the install over has the server's owner ask for the reset.
		written := workerProgress(network) == WorkerWritten
		judged := written && p.Booted || !written && (adopted(network.Labels) || c.req.params.cloudOnly)
		if judged {
			if takenBack, err := t.takenBack(ctx); takenBack || err != nil {
				return c.leaveAlone(ctx, h, network, t, p, err)
			}
		}
		if err := h.Abandon(ctx, t.target(), p); err != nil && (judged || !onlyTaken(err)) {
			return errors.Join(err, recordLeft(ctx, c.plane, network.ID, err))
		}
		return setNetworkLabels(ctx, c.plane, network.ID, func(l map[string]string) {
			clearStep(l)
			if l[KeyWorkerInstall] == WorkerRunning {
				l[KeyWorkerInstall], l[KeyWorkerInstallAt] = WorkerLost, strconv.FormatInt(c.plane.Now().Unix(), 10)
			}
		})
	}})
}

// setWorkerProgress records status and when, with labels beside it; a read keeps the labels an earlier one recorded.
func setWorkerProgress(ctx context.Context, p controlplane.Plane, networkID int64, status string, extra map[string]string) error {
	err := setNetworkLabels(ctx, p, networkID, func(labels map[string]string) {
		labels[KeyWorkerInstall], labels[KeyWorkerInstallAt] = status, strconv.FormatInt(p.Now().Unix(), 10)
		maps.Copy(labels, extra)
		if extra[KeyWorkerHelper] != "" {
			markAdopted(labels)
		}
	})
	if err != nil {
		return fmt.Errorf("recording the worker install as %s: %w", status, err)
	}
	return nil
}

var errNetworkGone = errors.New("the cluster network carries this subscription's labels no more")

// setNetworkLabels writes the labels change leaves, starting from those the network holds at the write.
func setNetworkLabels(ctx context.Context, p controlplane.Plane, networkID int64, change func(labels map[string]string)) error {
	networks, err := p.API.ListNetworks(ctx, p.Selector())
	if err != nil {
		return fmt.Errorf("reading the cluster network: %w", err)
	}
	i := slices.IndexFunc(networks, func(n controlplane.Network) bool { return n.ID == networkID })
	if i < 0 {
		return fmt.Errorf("%w: network %d", errNetworkGone, networkID)
	}
	labels := maps.Clone(networks[i].Labels)
	change(labels)
	return p.API.SetNetworkLabels(ctx, networkID, labels)
}

func workerProgress(n controlplane.Network) string { return n.Labels[KeyWorkerInstall] }

// serverDropped names a network that records a dedicated server's install although the request names no server, and
// is empty otherwise.
func serverDropped(n controlplane.Network) string {
	if server := unwrittenServer(n.Labels); server != "" {
		return fmt.Sprintf(`the cluster network records the install of dedicated server %s as %s, but params["robotServerNumber"] is empty; `+
			"an Update that leaves it empty releases the server and its vSwitch, and an Update that names the server installs it again", server, cmpOr(workerProgress(n), "begun"))
	}
	if workerProgress(n) == "" {
		return ""
	}
	return fmt.Sprintf(`the cluster network records the install of a dedicated server as %s, but params["robotServerNumber"] is empty, `+
		"so the server and its vSwitch would be left outside the cluster; name the server again, or unsubscribe with it named to release it",
		workerProgress(n))
}

func (c convergence) workerDone(n controlplane.Network) bool {
	return c.req.params.cloudOnly || workerProgress(n) == WorkerWritten
}

func workerProgressAt(n controlplane.Network) string {
	at, err := strconv.ParseInt(n.Labels[KeyWorkerInstallAt], 10, 64)
	if err != nil {
		return "an unrecorded time"
	}
	return time.Unix(at, 0).UTC().Format(time.RFC3339)
}

// workerRefusal refuses a server the network does not record, a failed install, or a server the worker cannot run on.
func (c convergence) workerRefusal(ctx context.Context) error {
	network, _ := c.state.Network()
	if c.req.params.cloudOnly {
		return c.droppedRefusal(network)
	}
	server, progress := c.req.params.robotServer, workerProgress(network)
	if recorded := network.Labels[KeyWorkerServer]; recorded != "" && recorded != strconv.FormatInt(server, 10) {
		return handler.Refuse("dedicated-server-changed",
			"the request names dedicated server %d, and the cluster network records the install of dedicated server %s as %s, so nothing was changed; name server %s again, %s",
			server, recorded, progress, recorded, c.leaveServer(network))
	}
	if progress == WorkerFailed && !c.startsOver(network.Labels) {
		if c.imageServerStands() {
			// The failed write's image server goes first, whatever Robot now says of the dedicated server.
			return nil
		}
		return c.failedRefusal(network, network.Labels[KeyWorkerFailure], workerProgressAt(network))
	}
	if progress == WorkerFailed || progress == "" {
		return c.robotTarget().admits(ctx)
	}
	return nil
}

func (c convergence) failedRefusal(network controlplane.Network, failure, at string) error {
	switch failure {
	case failureCardChanged:
		return handler.Refuse("worker-card-changed",
			"the network card of dedicated server %d is not the one its hardware read found at %s, so the write stopped before it touched the disk; send an Update that names the server to read and install it again, %s",
			c.req.params.robotServer, at, c.leaveServer(network))
	case failureTakenBack:
		return handler.Refuse("dedicated-server-taken-back",
			"at %s dedicated server %d was no longer this cluster's in Robot, so its install stopped and the server was left as it is, possibly still in its rescue system; "+
				"to keep it for yourself, restart it and set its firewall in Robot; any Update that still names it installs it again and erases its disks, so send one only for that, %s",
			at, c.req.params.robotServer, c.leaveServer(network))
	}
	return handler.Refuse("worker-install-failed",
		"the install of dedicated server %d as the cluster's worker failed at %s, and the operator's log says why; send an Update that names the server to install it again, %s",
		c.req.params.robotServer, at, c.leaveServer(network))
}

// leaveServer tells how a cluster gives up the server its network records.
func (c convergence) leaveServer(network controlplane.Network) string {
	if c.req.k.cfg.DedicatedServerOptional && unwrittenServer(network.Labels) != "" {
		return `or an Update with params["robotServerNumber"] empty to release it; a cluster whose first subscribe never finished takes no Update, so unsubscribe that one`
	}
	return "or unsubscribe to release it"
}

// workerStep is the install's next step once the control plane has none, starting again a read or a write this process
// lost, since each leaves the server booting its disk.
func (c convergence) workerStep(ctx context.Context, network controlplane.Network) (controlplane.Step, bool, error) {
	server := c.req.params.robotServer
	progress := workerProgress(network)
	p, _ := pendingStep(network.Labels)
	helper := slices.ContainsFunc(c.state.WorkerFirewalls, func(fw controlplane.Firewall) bool { return fw.Labels[KeyHelperOf] != "" })
	if helper && taking(network.Labels) {
		// The helper owes the server its boot, whatever the node reports say.
		return c.takeStep(network, p), true, nil
	}
	joined, reported := false, false
	if progress != "" && progress != WorkerFailed {
		var err error
		joined, reported, err = c.workerJoined(ctx, network)
		switch {
		case err != nil:
			return controlplane.Step{}, false, err
		case joined && progress == WorkerLost:
			return c.recordWritten(network), true, nil
		case joined:
			// A request carried out late can put back the labels of an earlier step, which must not begin on a node that runs.
			return c.recordLost(network, strconv.FormatInt(server, 10)), true, nil
		}
	}
	if taking(network.Labels) {
		return c.takeStep(network, p), true, nil
	}
	switch progress {
	case WorkerFailed:
		// A failed install is refused only once its image server is gone, which no step after the refusal would delete.
		step, ok := c.deleteImageServerStep()
		return step, ok, nil
	case "", WorkerReading:
		return c.beginStep(network, "read the hardware of", WorkerReading, robotworker.ReadArgs()), true, nil
	case WorkerRunning:
		return c.recordLost(network, strconv.FormatInt(server, 10)), true, nil
	case WorkerLost:
		if !reported {
			return controlplane.Step{}, false, nil
		}
	}
	box, ok := readBox(network, c.plane)
	if !ok {
		step := c.beginStep(network, "read the hardware of", WorkerReading, robotworker.ReadArgs())
		step.What += ", since the network holds no whole read"
		return step, true, nil
	}
	standing, pin, stands := c.imageServer()
	unpinned := slices.IndexFunc(c.state.Servers[RoleImageServer], func(s controlplane.Server) bool {
		_, pinned := workerimage.PinOf(s.Labels)
		return !pinned
	})
	switch {
	case unpinned >= 0:
		// The Job orders no image server while one of the role stands, and a server without a pin serves no key the
		// write can trust.
		leftover := c.state.Servers[RoleImageServer][unpinned]
		return controlplane.Step{What: fmt.Sprintf("delete image server %d, which carries no pin", leftover.ID), Run: func(ctx context.Context) error {
			return c.plane.API.DeleteServer(ctx, leftover.ID)
		}}, true, nil
	case stands:
		args, err := c.writeArgs(network, standing, box, pin)
		if err != nil {
			return controlplane.Step{}, false, err
		}
		step := c.beginStep(network, "write the worker onto", WorkerRunning, args)
		step.What += fmt.Sprintf(", streaming from image server %d", standing.ID)
		return step, true, nil
	case progress == WorkerLost:
		return c.readAgain(network, "the write this process ran was lost with its image server, and no node report since lists the worker"), true, nil
	case !slices.Contains(slices.Collect(maps.Values(network.VSwitchSubnets)), workerSubnet):
		return c.robotTarget().coupleSubnetStep(network.ID), true, nil
	}
	if gw, ok := c.state.GatewayIn(controlplane.GatewayLocation); !ok || !gw.Holds(network.ID, controlplane.GatewayAddress) {
		// The image server joins the network only once the gateway holds its address, as its own or as the alias a
		// successor takes, since the image server would take it otherwise.
		return controlplane.Step{}, false, nil
	}
	return c.imageServerJobStep(ctx, network, box)
}

// leftHelperStep deletes a helper whose clean-up failed, through the Robot login of the server the network records
// when the request names none.
func (c convergence) leftHelperStep(network controlplane.Network) (controlplane.Step, bool, error) {
	if !c.req.params.cloudOnly {
		return c.abandonStep(network, c.robotTarget()), true, nil
	}
	t, err := c.req.k.recordedTarget(c.req.d, network.Labels[KeyWorkerServer])
	if err != nil {
		return controlplane.Step{}, false, err
	}
	return c.abandonStep(network, t), true, nil
}

// recordLost records lost a write that may have landed, with the labels of a step whose helper is gone.
func (c convergence) recordLost(network controlplane.Network, server string) controlplane.Step {
	return controlplane.Step{What: "record the write of dedicated server " + server + " lost, for the node reports of the next 15 minutes to judge", Run: func(ctx context.Context) error {
		return setNetworkLabels(ctx, c.plane, network.ID, func(l map[string]string) {
			if taking(l) {
				clearStep(l)
			}
			l[KeyWorkerInstall], l[KeyWorkerInstallAt] = WorkerLost, strconv.FormatInt(c.plane.Now().Unix(), 10)
		})
	}}
}

// workerJoined is whether the newest node report received after the step's progress was recorded lists the worker, and
// reported false while no report has come since, or while every report that leaves it out came within workerJoinWindow.
func (c convergence) workerJoined(ctx context.Context, network controlplane.Network) (joined, reported bool, err error) {
	at, err := strconv.ParseInt(network.Labels[KeyWorkerInstallAt], 10, 64)
	if err != nil {
		return false, false, fmt.Errorf("the cluster network records the write's end at %q, which is no time", network.Labels[KeyWorkerInstallAt])
	}
	// The label holds whole seconds, so a report from the second the write was recorded lost may predate the record.
	read, err := c.req.reports.newest(ctx, true, time.Unix(at+1, 0))
	if err != nil || read == nil {
		return false, false, err
	}
	listed, err := read.ListedNodes()
	if err != nil {
		return false, false, err
	}
	name := c.plane.Name("worker")
	if slices.ContainsFunc(listed, func(m report.Member) bool { return m.Name == name }) {
		return true, true, nil
	}
	return false, !read.At.Before(time.Unix(at, 0).Add(workerJoinWindow)), nil
}

// recordWritten records the worker a node report lists as written, deleting any image server its lost write left.
func (c convergence) recordWritten(network controlplane.Network) controlplane.Step {
	return controlplane.Step{What: "record the worker written, since a node report lists it joined", Run: func(ctx context.Context) error {
		for _, s := range c.state.Servers[RoleImageServer] {
			if err := c.plane.API.DeleteServer(ctx, s.ID); err != nil {
				return fmt.Errorf("deleting image server %d: %w", s.ID, err)
			}
		}
		location := network.Labels[KeyWorkerLocation]
		if location == "" && !c.req.params.cloudOnly {
			st, err := c.robotTarget().identify(ctx)
			if err != nil {
				return err
			}
			location = st.server.Location()
		}
		return setNetworkLabels(ctx, c.plane, network.ID, func(l map[string]string) {
			dropRead(l)
			delete(l, KeyWorkerEmpty)
			l[KeyWorkerInstall], l[KeyWorkerInstallAt] = WorkerWritten, strconv.FormatInt(c.plane.Now().Unix(), 10)
			if location != "" {
				l[KeyWorkerLocation] = location
			}
		})
	}}
}

// dropRead deletes what only the write needed of the hardware read, so a record made without that read holds the same.
func dropRead(l map[string]string) {
	delete(l, KeyWorkerMAC)
	delete(l, KeyWorkerVLAN)
}

// readAgain records the read anew, so the next Job under a new key orders the image server again.
func (c convergence) readAgain(network controlplane.Network, why string) controlplane.Step {
	return controlplane.Step{What: "order the worker's image server again, since " + why, Run: func(ctx context.Context) error {
		return setWorkerProgress(ctx, c.plane, network.ID, WorkerRead, nil)
	}}
}

// readBox is the dedicated server the network's labels record a read of, with the worker's name and address.
func readBox(network controlplane.Network, p controlplane.Plane) (workerimage.Box, bool) {
	raw, err := hex.DecodeString(network.Labels[KeyWorkerMAC])
	vlan, vlanErr := strconv.ParseUint(network.Labels[KeyWorkerVLAN], 10, 16)
	location := network.Labels[KeyWorkerLocation]
	if err != nil || len(raw) != 6 || vlanErr != nil || !slices.Contains(robot.Locations, location) {
		return workerimage.Box{}, false
	}
	return workerimage.Box{
		Hostname: p.Name("worker"), MAC: net.HardwareAddr(raw).String(), VLAN: uint16(vlan), Address: workerAddress, Location: location, Port: serve.DefaultPort,
	}, true
}

// imageServer is the image server that stands with the pin of the key it serves under.
func (c convergence) imageServer() (controlplane.Server, string, bool) {
	for _, s := range c.state.Servers[RoleImageServer] {
		if pin, ok := workerimage.PinOf(s.Labels); ok {
			return s, pin, true
		}
	}
	return controlplane.Server{}, "", false
}

// writeArgs are the write's arguments: the read's VLAN and card, and the image server's address in the network.
func (c convergence) writeArgs(network controlplane.Network, standing controlplane.Server, box workerimage.Box, pin string) ([]string, error) {
	address, err := netip.ParseAddr(standing.PrivateIPs[network.ID])
	if err != nil {
		return nil, fmt.Errorf("image server %d holds no address in network %d: %w", standing.ID, network.ID, err)
	}
	mac, err := net.ParseMAC(box.MAC)
	if err != nil {
		return nil, err
	}
	return robotworker.WriteArgs(robotworker.Write{VLAN: int(box.VLAN), Address: box.Address, ImageServer: address, Port: box.Port, Pin: pin, MAC: mac})
}

func (t robotTarget) coupleSubnetStep(networkID int64) controlplane.Step {
	return controlplane.Step{What: fmt.Sprintf("couple vSwitch %s's subnet %s to the cluster network", t.name, workerSubnet), Run: func(ctx context.Context) error {
		own, err := t.ownVSwitches(ctx)
		if err != nil {
			return err
		}
		if len(own) == 0 {
			return fmt.Errorf("no vSwitch named %s is left to couple to network %d", t.name, networkID)
		}
		return t.plane.API.AddVSwitchSubnet(ctx, networkID, own[0].ID, workerSubnet)
	}}
}

// workerKey names the read the network records, so each read orders its image server through a Job of its own.
func workerKey(network controlplane.Network, server int64) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{strconv.FormatInt(server, 10), network.Labels[KeyWorkerMAC],
		network.Labels[KeyWorkerVLAN], network.Labels[KeyWorkerLocation], network.Labels[KeyWorkerInstallAt]}, " ")))
	return hex.EncodeToString(sum[:])
}

// imageServerJobStep commits the read's image-server Job only once main holds the sealed token the Job orders with.
func (c convergence) imageServerJobStep(ctx context.Context, network controlplane.Network, box workerimage.Box) (controlplane.Step, bool, error) {
	key := workerKey(network, c.req.params.robotServer)
	path, name := workerimage.DedicatedPath(key), workerimage.DedicatedJobName(key)
	gh := c.req.gh
	head, err := gh.Client.HeadCommit(ctx, gh.Repo.FullName())
	if err != nil || head == "" {
		return controlplane.Step{}, false, err
	}
	held, err := gh.heldBlobs(ctx, head)
	if err != nil {
		return controlplane.Step{}, false, err
	}
	if _, holds := held[path]; holds {
		ran, applied, failure, err := c.workerImageJob(ctx, name)
		switch {
		case err != nil:
			return controlplane.Step{}, false, err
		case applied && ran.Health == report.JobFailed:
			return controlplane.Step{}, false, handler.Refuse(imageServerFailed,
				"Job %s, which orders the image server of dedicated server %d's worker, failed: %s; the Job stays in %s so its failure stays readable",
				name, c.req.params.robotServer, cmpOr(failure, ran.Message, "the node report gives no message of it"), gh.Repo.FullName())
		case applied && ran.Health == report.JobCompleted:
			return c.readAgain(network, "Job "+name+" completed and no image server stands"), true, nil
		}
		return controlplane.Step{}, false, nil
	}
	if _, sealed := held[rollout.ComponentFile(components.AutoscalerTokenComponent)]; !sealed {
		return controlplane.Step{}, false, nil
	}
	order, err := c.imageServerOrder(network, box)
	if err != nil {
		return controlplane.Step{}, false, err
	}
	build := c.plane.WorkerBuild()
	job, err := workerimage.DedicatedJob(workerimage.DedicatedBuild{ToolsImage: c.req.k.cfg.ToolsImage(), Key: key, Profile: build.Profile,
		Extensions: build.Extensions, Box: box, Order: order})
	if err != nil {
		return controlplane.Step{}, false, err
	}
	content := string(job)
	changes := map[string]*string{path: &content}
	for other := range held {
		if workerimage.IsDedicatedPath(other) && other != path {
			changes[other] = nil
		}
	}
	message := fmt.Sprintf("Order the image server of dedicated server %d's worker", c.req.params.robotServer)
	return controlplane.Step{What: "commit Job " + name + ", which orders the worker's image server, to " + gh.Repo.FullName(), Run: func(ctx context.Context) error {
		if err := gh.commit(ctx, head, message, changes); err != nil {
			return fmt.Errorf("committing the image server Job to %s: %w", gh.Repo.FullName(), err)
		}
		return nil
	}}, true, nil
}

// imageServerOrder places the image server in the read's location, in the cluster's network behind its firewall.
func (c convergence) imageServerOrder(network controlplane.Network, box workerimage.Box) (controlplane.WorkerBuilderOrder, error) {
	firewall, ok := c.state.Firewall()
	if !ok {
		return controlplane.WorkerBuilderOrder{}, fmt.Errorf("the image server joins the cluster's firewall, and %d firewalls carry this subscription's labels", len(c.state.Firewalls))
	}
	return controlplane.WorkerBuilderOrder{
		Spec: controlplane.ServerSpec{Name: RobotName(c.req.subID) + "-image", Image: ImageServerImage, Labels: c.plane.Labels(RoleImageServer),
			NetworkIDs: []int64{network.ID}, FirewallIDs: []int64{firewall.ID}},
		Selector: c.plane.RoleSelector(RoleImageServer), Types: c.plane.ServerTypes, Locations: []string{box.Location},
	}, nil
}

// takeOutImageServerJobs takes out every image server Job main holds once the worker is written or released, as ended says.
func (c convergence) takeOutImageServerJobs(ctx context.Context, ended string) (controlplane.Step, bool, error) {
	gh := c.req.gh
	head, err := gh.Client.HeadCommit(ctx, gh.Repo.FullName())
	if err != nil || head == "" {
		return controlplane.Step{}, false, err
	}
	held, err := gh.heldBlobs(ctx, head)
	if err != nil {
		return controlplane.Step{}, false, err
	}
	changes := map[string]*string{}
	for path := range held {
		if workerimage.IsDedicatedPath(path) {
			changes[path] = nil
		}
	}
	if len(changes) == 0 {
		return controlplane.Step{}, false, nil
	}
	return controlplane.Step{What: "take out the image server Job of the " + ended + " worker from " + gh.Repo.FullName(), Run: func(ctx context.Context) error {
		return gh.commit(ctx, head, "Take out the image server Job of the "+ended+" worker", changes)
	}}, true, nil
}

func cmpOr(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

const robotLimitDetail = "Robot answered 403 RATE_LIMIT_EXCEEDED, so its hourly request limit is reached; " +
	"the operator changes nothing in Robot until a later call reads it again"

// WaitOutRobotLimit answers a Robot refusal past its request limit as a wait, since it passes once the hour's allowance refills.
func WaitOutRobotLimit(err error) error {
	if errors.Is(err, robot.ErrRateLimited) {
		return handler.Wait("%s", robotLimitDetail)
	}
	return err
}

type robotTarget struct {
	robot  *robot.Client
	server int64
	name   string
	plane  controlplane.Plane
}

func (c convergence) robotTarget() robotTarget {
	return robotTarget{robot: c.req.robot, server: c.req.params.robotServer, name: RobotName(c.req.subID), plane: c.plane}
}

// admits refuses a dedicated server that is missing, cancelled, outside the cluster's locations or adopted by another
// subscription, before the install changes anything.
func (t robotTarget) admits(ctx context.Context) error {
	server, err := t.robot.GetServer(ctx, t.server)
	switch {
	case robot.ErrorCode(err) == "SERVER_NOT_FOUND":
		return handler.Refuse("server-not-found", "Robot holds no dedicated server %d in this account, so nothing was changed", t.server)
	case err != nil:
		return fmt.Errorf("reading dedicated server %d: %w", t.server, err)
	case server.Cancelled:
		return handler.Refuse("server-cancelled", "dedicated server %d is cancelled, so no worker is installed over it and nothing was changed", t.server)
	case !slices.Contains(robot.Locations, server.Location()):
		return handler.Refuse("location-unsupported",
			"dedicated server %d is in %s, and a worker runs only in fsn1, nbg1 or hel1, where its vSwitch reaches the cluster's Cloud network, so nothing was changed", t.server, server.DC)
	case server.Name != t.name && strings.HasPrefix(server.Name, robot.NamePrefix):
		return handler.Refuse("server-taken", "dedicated server %d is named %s, the name of another mitstack subscription, so nothing was changed", t.server, server.Name)
	}
	return nil
}

type robotState struct {
	server robot.Server
	// vswitch is the oldest of the vswitches that carry the subscription's name, the one the worker uses.
	vswitch   robot.VSwitch
	vswitches int
	onSwitch  bool
	firewall  robot.Firewall
}

type robotReadKey struct {
	server int64
	name   string
}

// read reads the dedicated server, its vSwitch and its firewall once in an observe pass, whose three observers share
// the reading, and afresh outside one.
func (t robotTarget) read(ctx context.Context) (robotState, error) {
	return reqcache.Viewed(ctx, robotReadKey{t.server, t.name}, func() (robotState, error) { return t.readAfresh(ctx) })
}

// identify reads the dedicated server and lists the vSwitches named for the subscription, with each one's VLAN; a
// vSwitch's servers and the firewall, which Robot may still be applying, stay unread.
func (t robotTarget) identify(ctx context.Context) (robotState, error) {
	var st robotState
	var err error
	if st.server, err = t.robot.GetServer(ctx, t.server); err != nil {
		return st, fmt.Errorf("reading dedicated server %d: %w", t.server, err)
	}
	own, err := t.ownVSwitches(ctx)
	if err != nil {
		return st, err
	}
	if st.vswitches = len(own); st.vswitches > 0 {
		st.vswitch = own[0]
	}
	return st, nil
}

func (t robotTarget) readAfresh(ctx context.Context) (robotState, error) {
	st, err := t.identify(ctx)
	if err != nil {
		return st, err
	}
	if id := st.vswitch.ID; st.vswitches == 1 {
		if st.vswitch, err = t.robot.GetVSwitch(ctx, id); err != nil {
			return st, fmt.Errorf("reading vSwitch %d: %w", id, err)
		}
		st.onSwitch = slices.ContainsFunc(st.vswitch.Servers, func(s robot.VSwitchServer) bool { return s.Number == t.server })
	}
	if st.server.Name == t.name {
		if st.firewall, err = t.robot.GetFirewall(ctx, t.server); err != nil {
			return st, fmt.Errorf("reading the firewall of dedicated server %d: %w", t.server, err)
		}
	}
	return st, nil
}

func (t robotTarget) firewall() robot.Firewall { return WorkerFirewallFor(t.plane, t.server) }

// target is the server as the helper sees it, holding the worker's firewall before and after each step.
func (t robotTarget) target() robot.Target {
	return robot.Target{Server: t.server, Name: t.name, VSwitch: t.name, Address: workerAddress, Firewall: t.firewall()}
}

// WorkerFirewallFor is the firewall the worker on dedicated server number server holds in the cluster of plane p.
func WorkerFirewallFor(p controlplane.Plane, server int64) robot.Firewall {
	return WorkerFirewall(netip.MustParsePrefix(controlplane.NetworkIPRange), workerFor(p, server))
}

// HoldsWorkerRules reports whether the firewall is active and admits the cluster's network.
func HoldsWorkerRules(fw robot.Firewall, want robot.Firewall) bool {
	if fw.Status != "active" {
		return false
	}
	for _, rule := range want.Input {
		if !slices.ContainsFunc(fw.Input, func(r robot.Rule) bool {
			return r.Name == rule.Name && r.SrcIP == rule.SrcIP && r.Action == rule.Action
		}) {
			return false
		}
	}
	return true
}

// claimedRepair is the repair the server needs, made only while a reading taken from its claim on still asks for it,
// since an unsubscribe can have released the server after the first one.
func (c convergence) claimedRepair(ctx context.Context, network controlplane.Network) (controlplane.Step, bool, error) {
	t := c.robotTarget()
	st, err := t.read(ctx)
	if err != nil {
		return controlplane.Step{}, false, err
	}
	planned, ok, err := t.repairStep(network, st)
	if !ok || err != nil {
		return controlplane.Step{}, false, err
	}
	return c.claimed(network, controlplane.Step{What: planned.What, Run: func(ctx context.Context) error {
		t := t.afresh()
		st, err := t.readAfresh(ctx)
		if err != nil {
			return err
		}
		step, ok, err := t.repairStep(network, st)
		if err != nil {
			return err
		}
		if !ok || step.What != planned.What {
			return &handler.Waiting{Detail: fmt.Sprintf("another call changed dedicated server %d while this one claimed it, so this one changed nothing", t.server), Redrive: true}
		}
		return step.Run(ctx)
	}}), true, nil
}

// repairStep repairs the server's name, vSwitch or firewall, and refuses a cancelled vSwitch, which took the worker's VLAN.
func (t robotTarget) repairStep(network controlplane.Network, st robotState) (controlplane.Step, bool, error) {
	switch {
	case st.server.Name != t.name:
		return controlplane.Step{What: fmt.Sprintf("name dedicated server %d %s again", t.server, t.name), Run: func(ctx context.Context) error {
			_, err := t.robot.Adopt(ctx, t.server, t.name)
			return err
		}}, true, nil
	case st.vswitches == 0:
		return controlplane.Step{}, false, handler.Refuse("vswitch-lost",
			"no vSwitch named %s is left, and the worker on dedicated server %d boots on its VLAN alone, so nothing was changed; unsubscribe and subscribe again", t.name, t.server)
	case st.vswitches > 1:
		return t.sparesStep(network, st.vswitch.ID)
	case !st.onSwitch:
		return controlplane.Step{What: fmt.Sprintf("put dedicated server %d back on vSwitch %d", t.server, st.vswitch.ID), Run: func(ctx context.Context) error {
			_, err := t.robot.Couple(ctx, t.name, t.server)
			return err
		}}, true, nil
	case !HoldsWorkerRules(st.firewall, t.firewall()) || slices.ContainsFunc(st.firewall.Input, func(r robot.Rule) bool { return r.Name == helperRule }):
		return controlplane.Step{What: fmt.Sprintf("write the worker firewall of dedicated server %d again", t.server), Run: func(ctx context.Context) error {
			return t.robot.WriteFirewall(ctx, t.server, t.firewall())
		}}, true, nil
	}
	return controlplane.Step{}, false, nil
}

// sparesStep couples the oldest vSwitch before it cancels the others, since Robot never lists an uncoupled network.
func (t robotTarget) sparesStep(network controlplane.Network, oldest int64) (controlplane.Step, bool, error) {
	if network.VSwitchSubnets[oldest] == workerSubnet {
		return controlplane.Step{What: fmt.Sprintf("cancel each unused vSwitch named %s beside vSwitch %d", t.name, oldest), Run: t.cancelSpares}, true, nil
	}
	for id, subnet := range network.VSwitchSubnets {
		if subnet == workerSubnet {
			return controlplane.Step{}, false, handler.Refuse("ambiguous-vswitch",
				"the cluster network's subnet %s is on vSwitch %d, not on vSwitch %d, the oldest of those named %s, so nothing was changed; when vSwitch %d carries dedicated server %d too, cancel the others of that name in Robot, and otherwise take target %s out of each ingress load balancer in Hetzner Cloud and then that subnet off network %d, and the next subscribe gives it to vSwitch %d",
				subnet, id, oldest, t.name, id, t.server, workerAddress.Addr(), network.ID, oldest)
		}
	}
	return t.coupleSubnetStep(network.ID), true, nil
}

// cancelSpares waits while Robot lists no Cloud network on the oldest vSwitch, since Couple succeeds then and cancels none.
func (t robotTarget) cancelSpares(ctx context.Context) error {
	kept, err := t.robot.Couple(ctx, t.name, t.server)
	if err == nil && len(kept.CloudNetworks) == 0 {
		return &handler.Waiting{Detail: fmt.Sprintf("Robot lists no Cloud network on vSwitch %d yet, so no other vSwitch named %s was cancelled", kept.ID, t.name), Redrive: true}
	}
	return err
}

// release takes the server off the subscription's vSwitch, releases it, and cancels the vSwitch.
func (t robotTarget) release(ctx context.Context) error {
	t = t.afresh()
	own, err := t.ownVSwitches(ctx)
	if err != nil {
		return err
	}
	if err := t.releaseServer(ctx, own); err != nil {
		return err
	}
	return t.cancelVSwitches(ctx, own)
}

// ownVSwitches are the subscription's vSwitches that are not cancelled, the one the worker uses first.
func (t robotTarget) ownVSwitches(ctx context.Context) ([]robot.VSwitch, error) {
	all, err := t.robot.ListVSwitches(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing vSwitches: %w", err)
	}
	return robot.VSwitchesNamed(t.name, all), nil
}

// releaseServer takes the server off own, releases it without cancelling it and deletes the install's rescue keys, which
// Release leaves on a server that is its owner's again, and answers *robot.Settling until Robot has applied it.
func (t robotTarget) releaseServer(ctx context.Context, own []robot.VSwitch) error {
	if err := t.nameAgain(ctx, own); err != nil {
		return err
	}
	for _, v := range own {
		if err := t.robot.Uncouple(ctx, v.ID, t.server); err != nil {
			return fmt.Errorf("taking dedicated server %d off vSwitch %d: %w", t.server, v.ID, err)
		}
	}
	if err := t.robot.Release(ctx, t.server, t.name); err != nil {
		return err
	}
	return t.robot.DeleteKeys(ctx, t.name+"-")
}

// cancelVSwitches cancels own, and answers *robot.Settling while Robot still applies a change to one.
func (t robotTarget) cancelVSwitches(ctx context.Context, own []robot.VSwitch) error {
	for _, v := range own {
		err := t.robot.CancelVSwitch(ctx, v.ID)
		if robot.ErrorCode(err) == "VSWITCH_IN_PROCESS" {
			return &robot.Settling{What: fmt.Sprintf("a change to vSwitch %d", v.ID)}
		}
		if err != nil {
			return fmt.Errorf("cancelling vSwitch %d: %w", v.ID, err)
		}
	}
	return nil
}
