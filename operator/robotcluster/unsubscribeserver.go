package robotcluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/contract"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
)

// releaseRecorded releases the dedicated server that networks, the cluster's, record for an unsubscribe that names none,
// and cancels its vSwitch, while the network that records it stands. It fails before anything is deleted when it cannot.
func (k *Cluster) releaseRecorded(ctx context.Context, d contract.Desired, p controlplane.Plane, networks []controlplane.Network) (released []robotTarget, err error) {
	if len(networks) == 0 {
		return nil, k.refuseLeftInRobot(ctx, d)
	}
	for _, n := range networks {
		server := n.Labels[KeyWorkerServer]
		if server == "" && workerProgress(n) == "" {
			continue
		}
		if server == "" {
			return nil, leftInPlace("the cluster network records a dedicated server's install and not which server; name it in an Update, then unsubscribe again")
		}
		t, err := k.recordedTarget(d, server)
		var refused *handler.Refused
		if errors.As(err, &refused) {
			return nil, leftInPlace("the cluster still holds dedicated server %s, which cannot be released: %s", server, refused.Detail)
		}
		if err != nil {
			return nil, err
		}
		t = t.afresh()
		own, err := t.ownVSwitches(ctx)
		if err != nil {
			return nil, err
		}
		holds, err := t.holds(ctx, own)
		if err != nil {
			return nil, err
		}
		k.narrate(ctx, d, "deleting the dedicated server's helper, if one runs")
		if err := k.abandonHelper(ctx, d, p, t); err != nil {
			return nil, err
		}
		if holds {
			k.narrate(ctx, d, "releasing the dedicated server")
			if err := t.releaseServer(ctx, own); err != nil {
				return nil, settlingWait(err, false)
			}
		} else {
			k.narrateNotInAccount(ctx, d, t, own)
			if err := t.robot.DeleteKeys(ctx, t.name+"-"); err != nil {
				return nil, err
			}
		}
		k.narrate(ctx, d, "cancelling the dedicated server's vSwitch")
		if err := uncouple(ctx, p, n.ID); err != nil {
			return nil, err
		}
		if err := t.cancelVSwitches(ctx, own); err != nil {
			return nil, settlingWait(err, false)
		}
		released = append(released, t)
	}
	return released, nil
}

// narrateNotInAccount tells of an account without server and vSwitch, since only the owner knows if the login changed.
func (k *Cluster) narrateNotInAccount(ctx context.Context, d contract.Desired, t robotTarget, own []robot.VSwitch) {
	if len(own) > 0 {
		return
	}
	if _, err := t.robot.GetServer(ctx, t.server); robot.ErrorCode(err) == "SERVER_NOT_FOUND" {
		k.narrate(ctx, d, fmt.Sprintf("going on without releasing anything in Robot: the account of the connection's Robot login holds no dedicated server %d and no vSwitch named %s; "+
			"if they are in another account, clear the server's name and firewall there and cancel the vSwitch", t.server, t.name))
	}
}

// forgetReleased clears the server each of networks records, so an unsubscribe sent again after its Cloud delete failed
// needs no Robot login.
func forgetReleased(ctx context.Context, p controlplane.Plane, networks []controlplane.Network) error {
	for _, n := range networks {
		if n.Labels[KeyWorkerServer] == "" {
			continue
		}
		err := setNetworkLabels(ctx, p, n.ID, func(labels map[string]string) {
			clearStep(labels)
			forgetServer(labels)
		})
		if err != nil && !errors.Is(err, errNetworkGone) {
			return err
		}
	}
	return nil
}

func leftInPlace(detail string, args ...any) error {
	return handler.Refuse("robot-left-in-place", "nothing was deleted: "+detail, args...)
}

// holds is whether the server is still the subscription's to release, as one without a name on own, the subscription's
// vSwitches, is too. One of another name is not, since an earlier call released it or its owner took it back, and is
// refused while it is on own.
func (t robotTarget) holds(ctx context.Context, own []robot.VSwitch) (bool, error) {
	server, err := t.robot.GetServer(ctx, t.server)
	if robot.ErrorCode(err) == "SERVER_NOT_FOUND" {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading dedicated server %d: %w", t.server, err)
	}
	if server.Name == t.name {
		return true, nil
	}
	vswitch, on, err := t.onVSwitch(ctx, own)
	if on && lostName(server) {
		return true, nil
	}
	if on {
		return false, leftInPlace("dedicated server %d is on the cluster's vSwitch %d but is named %q and not %s; name it %s in Robot to have it released, or take it off the vSwitch there to keep it, then unsubscribe again",
			t.server, vswitch, server.Name, t.name, t.name)
	}
	return false, err
}

// lostName is whether server has no name and can be given one, which Robot's client refuses a cancelled server.
func lostName(server robot.Server) bool { return server.Name == "" && !server.Cancelled }

// nameAgain names the server when it is on own without a name. A step that read the name before a release cleared it
// joins the server like that, and robot.Client's Release leaves a server of another name as it is, its firewall too.
func (t robotTarget) nameAgain(ctx context.Context, own []robot.VSwitch) error {
	server, err := t.robot.GetServer(ctx, t.server)
	if robot.ErrorCode(err) == "SERVER_NOT_FOUND" {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading dedicated server %d: %w", t.server, err)
	}
	if !lostName(server) {
		return nil
	}
	if _, on, err := t.onVSwitch(ctx, own); !on || err != nil {
		return err
	}
	_, err = t.robot.Adopt(ctx, t.server, t.name)
	return err
}

// begunAgain is whether another call began a step on the server after this one released it.
func (t robotTarget) begunAgain(ctx context.Context) (bool, error) {
	server, err := t.robot.GetServer(ctx, t.server)
	if robot.ErrorCode(err) == "SERVER_NOT_FOUND" {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading dedicated server %d again: %w", t.server, err)
	}
	if server.Name != "" {
		return server.Name == t.name, nil
	}
	own, err := t.ownVSwitches(ctx)
	if err != nil {
		return false, err
	}
	_, on, err := t.onVSwitch(ctx, own)
	return on, err
}

func (t robotTarget) onVSwitch(ctx context.Context, own []robot.VSwitch) (int64, bool, error) {
	for _, v := range own {
		vswitch, err := t.robot.GetVSwitch(ctx, v.ID)
		if err != nil {
			return 0, false, fmt.Errorf("reading vSwitch %d: %w", v.ID, err)
		}
		if slices.ContainsFunc(vswitch.Servers, func(s robot.VSwitchServer) bool { return s.Number == t.server }) {
			return v.ID, true, nil
		}
	}
	return 0, false, nil
}

// afresh is t with a client no remembered answer is young enough for, since one may be from before the server's owner
// took it back.
func (t robotTarget) afresh() robotTarget {
	client := *t.robot
	now := client.Now
	client.ReadWindow, client.Now = 0, func() time.Time { return now().Add(robot.ReadWindow) }
	t.robot = &client
	return t
}

// takenBack is whether an adopted server is its owner's again, whom it asks about one renamed yet still on the vSwitch.
func (t robotTarget) takenBack(ctx context.Context) (bool, error) {
	t = t.afresh()
	server, err := t.robot.GetServer(ctx, t.server)
	switch {
	case robot.ErrorCode(err) == "SERVER_NOT_FOUND":
		return true, nil
	case err != nil:
		return false, fmt.Errorf("reading dedicated server %d: %w", t.server, err)
	case server.Name == t.name:
		return false, nil
	case strings.HasPrefix(server.Name, robot.NamePrefix):
		return true, nil
	}
	own, err := t.ownVSwitches(ctx)
	if err != nil {
		return false, err
	}
	vswitch, on, err := t.onVSwitch(ctx, own)
	if err != nil || !on || lostName(server) {
		return !on && err == nil, err
	}
	return false, handler.Refuse("dedicated-server-renamed",
		"dedicated server %d is on the cluster's vSwitch %d but is named %q and not %s, so its install was stopped and the server left as it is, possibly still in its rescue system; "+
			"name it %s in Robot to let the cluster go on with it, or take it off that vSwitch there to keep it, then send this request again",
		t.server, vswitch, server.Name, t.name, t.name)
}

// KeyWorkerClosed records that what the step opened on a renamed server is closed, so a rescue boot armed since is its owner's.
const KeyWorkerClosed = "mitstack.dev/worker-closed"

// abandonTaken resets nothing, and asks the owner for a reset the step owed unless unsure says why the owner is unknown.
func (c convergence) abandonTaken(ctx context.Context, h robot.Helper, network controlplane.Network, t robotTarget, left robot.Pending, unsure error) error {
	if left == (robot.Pending{}) {
		// No step was recorded, so an armed rescue system may be the owner's own.
		return errors.Join(unsure, h.Robot.DeleteKeys(ctx, t.name+"-"))
	}
	closed := network.Labels[KeyWorkerClosed] != ""
	owed := left.Booted && closed
	if !closed {
		if fw, err := t.afresh().robot.GetFirewall(ctx, t.server); err == nil && fw.Status == "in process" {
			return &handler.Waiting{Detail: fmt.Sprintf("Robot is still applying a change to the firewall of dedicated server %d, which closing what its install opened waits for", t.server), Redrive: true}
		}
		left.Taken = true
		err := h.Abandon(ctx, t.target(), left)
		if owed = onlyTaken(err); err != nil && !owed {
			return errors.Join(unsure, err)
		}
	}
	switch {
	case unsure == nil && owed:
		c.req.k.narrate(ctx, c.req.d, fmt.Sprintf("dedicated server %d was taken back during its install and was not reset; if it still runs the rescue system, reset it in Robot to boot its disk", t.server))
	case !closed && errors.As(unsure, new(*handler.Refused)):
		if err := setNetworkLabels(ctx, c.plane, network.ID, func(l map[string]string) { l[KeyWorkerClosed] = "true" }); err != nil {
			return errors.Join(unsure, err)
		}
	}
	return unsure
}

// onlyTaken is whether err holds block-kit's refusal to reset a server its owner took back, and nothing else that failed.
func onlyTaken(err error) bool {
	switch e := err.(type) {
	case *handler.Refused:
		return e.Class == "server-taken"
	case interface{ Unwrap() []error }:
		return !slices.ContainsFunc(e.Unwrap(), func(e error) bool { return !onlyTaken(e) })
	case interface{ Unwrap() error }:
		return onlyTaken(e.Unwrap())
	}
	return false
}

// uncouple takes the worker out of the cluster's load balancers and the vSwitch's subnet off the network networkID.
func uncouple(ctx context.Context, p controlplane.Plane, networkID int64) error {
	for {
		st, err := p.Read(ctx)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(st.Networks, func(n controlplane.Network) bool { return n.ID == networkID })
		if i < 0 {
			return nil
		}
		step, ok := convergence{plane: p, state: st}.uncoupleStep(st.Networks[i])
		if !ok {
			return nil
		}
		if err := step.Run(ctx); err != nil {
			return fmt.Errorf("%s: %w", step.What, err)
		}
	}
}

// refuseLeftInRobot refuses while a vSwitch of the subscription's name stands although the network is gone. A login that
// is missing or turned down stops no unsubscribe, since a cluster that never had a server need not have one that works.
func (k *Cluster) refuseLeftInRobot(ctx context.Context, d contract.Desired) error {
	user, password := d.Secrets["hetzner"]["robot_user"], d.Secrets["hetzner"]["robot_password"]
	if user == "" || password == "" {
		return nil
	}
	t := robotTarget{robot: k.cfg.RobotClient(user, password), name: RobotName(d.SubscriptionID)}.afresh()
	own, err := t.ownVSwitches(ctx)
	if robot.ErrorCode(err) == "UNAUTHORIZED" {
		k.narrate(ctx, d, "going on without knowing whether Robot still holds a vSwitch named "+t.name+": "+err.Error())
		return nil
	}
	if err != nil {
		return fmt.Errorf("the cluster network is gone, so only Robot can say whether a dedicated server is left: %w", err)
	}
	if len(own) == 0 {
		return nil
	}
	held, err := t.robot.GetVSwitch(ctx, own[0].ID)
	if err != nil {
		return fmt.Errorf("reading vSwitch %d: %w", own[0].ID, err)
	}
	var servers []int64
	for _, s := range held.Servers {
		servers = append(servers, s.Number)
	}
	return leftInPlace("the cluster network is gone, and vSwitch %d named %s still stands in Robot with dedicated servers %v on it; take each off it, clear its name and firewall, cancel the vSwitch, then unsubscribe again",
		held.ID, t.name, servers)
}
