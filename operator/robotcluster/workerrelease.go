package robotcluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

// updateJob is the job of the Update whose own call ctx carries, read from that call's idempotency key, and empty on
// every other call, so a retried attempt or a subscribe never passes for a new Update.
func updateJob(ctx context.Context) string {
	env, _ := events.EnvelopeFrom(ctx)
	key := strings.Split(env.IdempotencyKey, ":")
	if len(key) < 4 || key[1] != OperationUpgrade || !controlplane.ValidLabelValue(key[2]) {
		return ""
	}
	return key[2]
}

// unwrittenServer is the number the network records of a dedicated server whose install never read as written, which
// holds no progress once a step and its clean-up both failed.
func unwrittenServer(labels map[string]string) string {
	if labels[KeyWorkerInstall] == WorkerWritten {
		return ""
	}
	return labels[KeyWorkerServer]
}

func releaseAsked(n controlplane.Network) bool {
	return n.Labels[KeyWorkerRelease] != "" && unwrittenServer(n.Labels) != ""
}

// writeMayStand is whether a write began, whose worker may have joined although the write was lost or read as failed.
func writeMayStand(labels map[string]string) bool {
	switch labels[KeyWorkerInstall] {
	case WorkerRunning, WorkerLost:
		return true
	case WorkerFailed:
		// The read records both, and a server once recorded written keeps the location alone.
		return labels[KeyWorkerMAC] != "" || labels[KeyWorkerLocation] != ""
	}
	return false
}

func (c convergence) startsOver(labels map[string]string) bool {
	return c.req.job != "" && c.req.job != labels[KeyWorkerJob]
}

// recordServerChange is the plane's record of what an Update asks of an unwritten dedicated server: its release when the
// Update names no server, and its install from the start when a new Update names it.
func (c convergence) recordServerChange(_ context.Context, p controlplane.Plane, _ controlplane.State, labels map[string]string) (string, error) {
	if c.req.params.cloudOnly {
		server := unwrittenServer(labels)
		if server == "" || labels[KeyWorkerRelease] != "" {
			return "", nil
		}
		labels[KeyWorkerRelease] = "true"
		return "dedicated server " + server + " with the Cloud pool alone", nil
	}
	if taking(labels) || labels[KeyWorkerInstall] == WorkerWritten || !c.startsOver(labels) {
		return "", nil
	}
	labels[KeyWorkerJob] = c.req.job
	// Only an Update after a failed install asks for a server taken back, and a release takes the name off by itself.
	keepAdopted := adopted(labels) && labels[KeyWorkerInstall] != WorkerFailed && labels[KeyWorkerRelease] == ""
	switch {
	case labels[KeyWorkerInstall] == WorkerRunning:
		labels[KeyWorkerInstall], labels[KeyWorkerInstallAt] = WorkerLost, strconv.FormatInt(p.Now().Unix(), 10)
	case writeMayStand(labels):
		labels[KeyWorkerInstall] = WorkerLost
	case leftHelper(labels):
		// No status, so the helper's labels read as one to delete before the read begins again.
		delete(labels, KeyWorkerInstall)
	case labels[KeyWorkerInstall] != "":
		labels[KeyWorkerInstall] = WorkerReading
	}
	for _, key := range []string{KeyWorkerRelease, KeyWorkerMAC, KeyWorkerVLAN, KeyWorkerLocation, KeyWorkerEmpty, KeyWorkerFailure} {
		delete(labels, key)
	}
	if keepAdopted {
		markAdopted(labels)
	}
	return fmt.Sprintf("any unfinished install of dedicated server %d", c.req.params.robotServer), nil
}

// recordJob records an Update that goes on with a running step, so sending it again later starts nothing over.
func (c convergence) recordJob(ctx context.Context, network controlplane.Network) (controlplane.Network, error) {
	if c.req.params.cloudOnly || !taking(network.Labels) || !c.startsOver(network.Labels) {
		return network, nil
	}
	if network.Labels[KeyWorkerRelease] != "" {
		// Only an Update that starts over ends a release, so this one must still read as new once the step has ended.
		return network, nil
	}
	record := func(labels map[string]string) {
		labels[KeyWorkerJob] = c.req.job
	}
	step := controlplane.Step{Run: func(ctx context.Context) error {
		return setNetworkLabels(ctx, c.plane, network.ID, record)
	}}
	if err := c.claimed(network, step).Run(ctx); err != nil {
		return network, err
	}
	network.Labels = maps.Clone(network.Labels)
	record(network.Labels)
	return network, nil
}

// recordedTarget is the Robot target of the server the network records, refused unless the connection lists that server.
func (k *Cluster) recordedTarget(d contract.Desired, server string) (robotTarget, error) {
	d.Params = maps.Clone(d.Params)
	d.Params[ParamRobotServer] = server
	client, err := k.robotLogin(d)
	if err != nil {
		return robotTarget{}, err
	}
	number, err := robotServerNumber(d)
	return robotTarget{robot: client, server: number, name: RobotName(d.SubscriptionID), plane: k.readPlane(nil, d)}, err
}

// droppedRefusal refuses a request naming no server while one is recorded, unless an Update released it unwritten.
func (c convergence) droppedRefusal(network controlplane.Network) error {
	detail := serverDropped(network)
	if detail == "" {
		return nil
	}
	server := unwrittenServer(network.Labels)
	if server == "" || !c.plane.Upgrading && !releaseAsked(network) {
		return handler.Refuse("dedicated-server-removed", "%s", detail)
	}
	_, err := c.req.k.recordedTarget(c.req.d, server)
	var refused *handler.Refused
	if errors.As(err, &refused) {
		return handler.Refuse(refused.Class, "dedicated server %s, whose install did not finish, cannot be released: %s; then update again with params[%q] empty", server, refused.Detail, ParamRobotServer)
	}
	return err
}

// releaseStep is the next step of taking an unwritten dedicated server out of the cluster, which first abandons the step
// a helper runs, and none while a node report has yet to show that its worker never joined.
func (c convergence) releaseStep(ctx context.Context, network controlplane.Network) (controlplane.Step, bool, error) {
	server := unwrittenServer(network.Labels)
	if taking(network.Labels) {
		target, err := c.req.k.recordedTarget(c.req.d, server)
		if err != nil {
			return controlplane.Step{}, false, err
		}
		return c.abandonStep(network, target), true, nil
	}
	if workerProgress(network) == WorkerRunning {
		return c.recordLost(network, server), true, nil
	}
	if out, outs, err := c.takeOutImageServerJobs(ctx, "released"); err != nil || outs {
		return out, outs, err
	}
	if step, ok := c.deleteImageServerStep(); ok {
		return step, true, nil
	}
	joined, reported, err := c.workerJoined(ctx, network)
	switch {
	case err != nil || !reported && writeMayStand(network.Labels):
		return controlplane.Step{}, false, err
	case joined:
		return c.recordWritten(network), true, nil
	}
	if step, ok := c.uncoupleStep(network); ok {
		return step, true, nil
	}
	target, err := c.req.k.recordedTarget(c.req.d, server)
	if err != nil {
		return controlplane.Step{}, false, err
	}
	return c.claimed(network, controlplane.Step{What: "release dedicated server " + server + " and cancel its vSwitch", Run: func(ctx context.Context) error {
		if err := target.release(ctx); err != nil {
			return settlingWait(err, true)
		}
		return setNetworkLabels(ctx, c.plane, network.ID, forgetServer)
	}}), true, nil
}

func forgetServer(labels map[string]string) {
	for _, key := range []string{KeyWorkerInstall, KeyWorkerInstallAt, KeyWorkerMAC, KeyWorkerVLAN, KeyWorkerLocation, KeyWorkerServer, KeyWorkerJob, KeyWorkerRelease, KeyWorkerEmpty, KeyWorkerFailure} {
		delete(labels, key)
	}
}

func (c convergence) deleteImageServerStep() (controlplane.Step, bool) {
	servers := c.state.Servers[RoleImageServer]
	if len(servers) == 0 {
		return controlplane.Step{}, false
	}
	return controlplane.Step{What: fmt.Sprintf("delete image server %d, which no dedicated server waits for", servers[0].ID), Run: func(ctx context.Context) error {
		return c.plane.API.DeleteServer(ctx, servers[0].ID)
	}}, true
}

func (c convergence) uncoupleStep(network controlplane.Network) (controlplane.Step, bool) {
	address := workerAddress.Addr().String()
	for _, lb := range c.state.LoadBalancers[controlplane.RoleIngress] {
		if slices.Contains(lb.TargetIPs, address) {
			return controlplane.Step{What: "stop the ingress load balancer targeting the worker at " + address, Run: func(ctx context.Context) error {
				return c.plane.API.RemoveLoadBalancerIPTarget(ctx, lb.ID, address)
			}}, true
		}
	}
	if !slices.Contains(slices.Collect(maps.Values(network.VSwitchSubnets)), workerSubnet) {
		return controlplane.Step{}, false
	}
	return controlplane.Step{What: "take the vSwitch's subnet " + workerSubnet + " off the cluster network", Run: func(ctx context.Context) error {
		return c.plane.API.DeleteSubnet(ctx, network.ID, workerSubnet)
	}}, true
}

func releaseDetail(n controlplane.Network) string {
	detail := "dedicated server " + unwrittenServer(n.Labels) + " is being released, as the request names none"
	if writeMayStand(n.Labels) {
		detail += "; its write ended at " + workerProgressAt(n) + " without reading as done, so the release waits for a node report that leaves the worker out 15 minutes after that"
	}
	return detail
}
