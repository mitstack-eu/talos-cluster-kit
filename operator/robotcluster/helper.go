package robotcluster

// A Robot worker's read and write each run from a short-lived helper Cloud server, which logs in to the dedicated
// server's rescue system and deposits the step's output in a platform mailbox; the network's labels record the step a
// subscribe began, so a later subscribe takes its output, whichever process sends it.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"strconv"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/helpers/events"
	"github.com/mitstack-eu/block-kit/helpers/mailbox"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotworker"
)

const (
	// KeyWorkerHelper and KeyWorkerMailbox record the helper and mailbox of the step a subscribe began.
	KeyWorkerHelper  = "mitstack.dev/worker-helper"
	KeyWorkerMailbox = "mitstack.dev/worker-mailbox"
	// KeyWorkerPrepared and KeyWorkerBooted record whether the step adopted the server and still owes its reset; a step
	// recorded without them is taken as adopted and owing its reset, since resetting once more beats skipping one.
	KeyWorkerPrepared = "mitstack.dev/worker-prepared"
	KeyWorkerBooted   = "mitstack.dev/worker-booted"
	// bootUnknown records a step whose call ended before it said whether it reset the server and let its helper in.
	bootUnknown = "unknown"
	// loginFailed is the exit status of a helper whose own login failed, before or in the middle of its step.
	loginFailed = 255
	// KeyWorkerEmpty counts the reads whose mailbox expired empty, which end in failed at emptyReadsAllowed.
	KeyWorkerEmpty = "mitstack.dev/worker-empty"
	// KeyHelperOf labels a helper and its firewall with the subscription they serve. The helper stays outside the plane's
	// selector, and its firewall also carries the plane's labels, so a read of the plane finds one left behind.
	KeyHelperOf       = "mitstack.dev/helper-of"
	RoleHelper        = controlplane.RoleHelper
	HelperImage       = "ubuntu-24.04"
	emptyReadsAllowed = 3
	helperUnreadable  = "the helper's step left no answer the operator could read"
)

// HelperSelector selects the helpers, and their firewalls, of subscription subID of block.
func HelperSelector(block, subID string) string {
	return controlplane.KeyBlock + "=" + block + "," + KeyHelperOf + "=" + subID
}

func helperLabels(block, subID string) map[string]string {
	return map[string]string{controlplane.KeyBlock: block, KeyHelperOf: subID, controlplane.KeyRole: string(RoleHelper)}
}

// helperCloud creates each helper behind a firewall of its own that admits no inbound packet and outbound only the
// exact addresses and ports the helper names.
type helperCloud struct {
	api   controlplane.API
	block string
	subID string
	// step holds the labels that tell which step a helper runs and where its answer comes, nil for a cloud that creates none.
	step map[string]string
}

func (h helperCloud) CreateHelper(ctx context.Context, s robot.HelperServer) (int64, netip.Addr, error) {
	labels := helperLabels(h.block, h.subID)
	firewallLabels := controlplane.Plane{Block: h.block, Subscription: h.subID}.Labels(RoleHelper)
	maps.Copy(firewallLabels, labels)
	fw, err := h.api.CreateFirewall(ctx, controlplane.FirewallSpec{Name: s.Name, Labels: firewallLabels, Outbound: s.Outbound})
	if err != nil {
		return 0, netip.Addr{}, err
	}
	// The plane's types are x86 as HelperImage is, listed by preference, so one sold-out type does not stop a step.
	serverType, err := (&controlplane.OrderableTypes{API: h.api}).First(ctx, "helper", controlplane.ServerTypes, s.Location)
	if err != nil {
		return 0, netip.Addr{}, errors.Join(err, h.api.DeleteFirewall(ctx, fw.ID))
	}
	maps.Copy(labels, h.step)
	servers, err := h.api.CreateServers(ctx, controlplane.ServerSpec{
		Name: s.Name, ServerType: serverType, Location: s.Location, Image: HelperImage, UserData: s.UserData,
		Labels: labels, FirewallIDs: []int64{fw.ID}, PublicIPv4: true,
	})
	switch {
	case len(servers) == 1 && err != nil:
		return servers[0].ID, netip.Addr{}, err
	case err != nil:
		return 0, netip.Addr{}, errors.Join(err, h.api.DeleteFirewall(ctx, fw.ID))
	case len(servers) != 1:
		return 0, netip.Addr{}, fmt.Errorf("the helper's one create got %d servers from Hetzner", len(servers))
	}
	public, err := netip.ParseAddr(servers[0].PublicIPv4)
	if err != nil || !public.Is4() {
		return servers[0].ID, netip.Addr{}, fmt.Errorf("helper %d holds the public address %q, which is no IPv4 address", servers[0].ID, servers[0].PublicIPv4)
	}
	return servers[0].ID, public, nil
}

// DeleteHelper deletes the helper, then every other helper and helper firewall of the subscription, which runs one step at a time.
func (h helperCloud) DeleteHelper(ctx context.Context, id int64) error {
	if err := h.api.DeleteServer(ctx, id); err != nil {
		return fmt.Errorf("deleting helper %d: %w", id, err)
	}
	_, err := h.sweep(ctx)
	return err
}

// sweep deletes each helper of the subscription, then each helper firewall, and answers how many helpers it deleted.
func (h helperCloud) sweep(ctx context.Context) (int, error) {
	selector := HelperSelector(h.block, h.subID)
	servers, err := h.api.ListServers(ctx, selector)
	if err != nil {
		return 0, fmt.Errorf("listing the helpers: %w", err)
	}
	for i, s := range servers {
		if err := h.api.DeleteServer(ctx, s.ID); err != nil {
			return i, fmt.Errorf("deleting helper %d: %w", s.ID, err)
		}
	}
	firewalls, err := h.api.ListFirewalls(ctx, selector)
	if err != nil {
		return len(servers), fmt.Errorf("listing the helpers' firewalls: %w", err)
	}
	for _, fw := range firewalls {
		if err := h.api.DeleteFirewall(ctx, fw.ID); err != nil {
			return len(servers), fmt.Errorf("deleting the helper firewall %d: %w", fw.ID, err)
		}
	}
	return len(servers), nil
}

// PlatformMailboxes are the platform's mailboxes of subID, reached through the events callback the call carries.
func PlatformMailboxes(ctx context.Context, subID string) (robot.Mailboxes, error) {
	base, token, err := events.PlatformFrom(ctx)
	if err != nil {
		return nil, fmt.Errorf("opening the helper's mailbox: %w", err)
	}
	return mailbox.Platform{BaseURL: base, Subscription: subID, Token: token}, nil
}

func (k *Cluster) helperCloud(p controlplane.Plane) helperCloud {
	return helperCloud{api: p.API, block: k.cfg.Block, subID: p.Subscription}
}

// Helper is the robot helper that runs the kit's rescue script on the plane's dedicated server through client.
func (k *Cluster) Helper(ctx context.Context, p controlplane.Plane, client *robot.Client) (robot.Helper, error) {
	return k.helperFor(ctx, p, client, "")
}

// helperFor is Helper whose helper servers carry their step, status, and its mailbox, so a call that ends before it
// records the step leaves it for the next one to find.
func (k *Cluster) helperFor(ctx context.Context, p controlplane.Plane, client *robot.Client, status string) (robot.Helper, error) {
	boxes, err := k.cfg.Mailboxes(ctx, p.Subscription)
	if err != nil {
		return robot.Helper{}, err
	}
	cloud := k.helperCloud(p)
	cloud.step = map[string]string{KeyWorkerInstall: status}
	return robot.Helper{Robot: client, Cloud: cloud, Mailboxes: namedBox{boxes, cloud.step}, Script: robotworker.Script()}, nil
}

// namedBox writes the id of the mailbox it opens into step.
type namedBox struct {
	robot.Mailboxes
	step map[string]string
}

func (b namedBox) Open(ctx context.Context) (mailbox.Box, error) {
	box, err := b.Mailboxes.Open(ctx)
	if controlplane.ValidLabelValue(box.ID) {
		b.step[KeyWorkerMailbox] = box.ID
	}
	return box, err
}

// unrecordedStep is what a helper standing on status records of its step, which no call recorded on the network.
func (h helperCloud) unrecordedStep(ctx context.Context, status string) (map[string]string, error) {
	servers, err := h.api.ListServers(ctx, HelperSelector(h.block, h.subID))
	if err != nil {
		return nil, fmt.Errorf("listing the helpers: %w", err)
	}
	if len(servers) != 1 || servers[0].Labels[KeyWorkerInstall] != status || servers[0].Labels[KeyWorkerMailbox] == "" {
		return nil, nil
	}
	return map[string]string{KeyWorkerHelper: strconv.FormatInt(servers[0].ID, 10), KeyWorkerMailbox: servers[0].Labels[KeyWorkerMailbox],
		KeyWorkerBooted: bootUnknown}, nil
}

// pendingStep is the step the network's labels record begun and not yet taken.
func pendingStep(labels map[string]string) (robot.Pending, bool) {
	id, err := strconv.ParseInt(labels[KeyWorkerHelper], 10, 64)
	if err != nil || id <= 0 || labels[KeyWorkerMailbox] == "" {
		return robot.Pending{}, false
	}
	return stepPending(id, labels), true
}

// stepPending is the step the labels record with helper id, adopted and owing its reset unless recorded otherwise.
func stepPending(id int64, labels map[string]string) robot.Pending {
	return robot.Pending{Helper: id, Mailbox: labels[KeyWorkerMailbox],
		Prepared: labels[KeyWorkerPrepared] != "false", Booted: labels[KeyWorkerBooted] != "false"}
}

// leftHelper is whether the labels name a helper or mailbox no step waits on, whose clean-up failed.
func leftHelper(labels map[string]string) bool {
	return (labels[KeyWorkerHelper] != "" || labels[KeyWorkerMailbox] != "") && !taking(labels)
}

// leftPending is what the labels name of a helper whose clean-up failed, either part possibly missing.
func leftPending(labels map[string]string) (robot.Pending, error) {
	var id int64
	if v := labels[KeyWorkerHelper]; v != "" {
		var err error
		if id, err = strconv.ParseInt(v, 10, 64); err != nil || id < 0 {
			return robot.Pending{}, fmt.Errorf("the cluster network records the helper %q, which is no server id", v)
		}
	}
	return stepPending(id, labels), nil
}

// pendingLabels records p under a helper label even when p has no helper, since that label marks a step left to clear.
func pendingLabels(p robot.Pending) (map[string]string, error) {
	labels := map[string]string{KeyWorkerHelper: strconv.FormatInt(p.Helper, 10),
		KeyWorkerPrepared: strconv.FormatBool(p.Prepared), KeyWorkerBooted: strconv.FormatBool(p.Booted)}
	if p.Mailbox == "" {
		return labels, nil
	}
	if !controlplane.ValidLabelValue(p.Mailbox) {
		return nil, fmt.Errorf("the platform named the mailbox %q, which no Hetzner label can hold", p.Mailbox)
	}
	labels[KeyWorkerMailbox] = p.Mailbox
	return labels, nil
}

// clearStep deletes the labels that record a helper's step.
func clearStep(l map[string]string) {
	for _, k := range []string{KeyWorkerHelper, KeyWorkerMailbox, KeyWorkerPrepared, KeyWorkerBooted} {
		delete(l, k)
	}
}

// recordLeft records what a failed clean-up left, so the next Abandon takes it.
func recordLeft(ctx context.Context, p controlplane.Plane, networkID int64, err error) error {
	labels, labelErr := leftLabels(err)
	if labelErr != nil || labels == nil {
		return labelErr
	}
	return setNetworkLabels(ctx, p, networkID, func(l map[string]string) { maps.Copy(l, labels) })
}

// leftLabels are the labels recording what a failed clean-up in err left, nil when err holds none.
func leftLabels(err error) (map[string]string, error) {
	var failed *robot.CleanUpFailed
	if !errors.As(err, &failed) {
		return nil, nil
	}
	return pendingLabels(failed.Left)
}

func cleanUpFailed(err error) bool {
	var failed *robot.CleanUpFailed
	return errors.As(err, &failed)
}
