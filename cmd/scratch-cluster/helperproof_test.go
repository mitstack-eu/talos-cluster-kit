//go:build scratch

// A dedicated server's read runs from a helper Cloud server on the scratch account, and an abandoned step leaves nothing.
package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/helpers/mailbox"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster/robotworker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// proofLabelKey names the run's label; the proof's resources carry it alone.
	proofLabelKey = "SCRATCH_HELPER_LABEL"
	// proofServer is a made-up Robot server number, which only the fake holds.
	proofServer   = int64(1234567)
	proofDC       = "FSN1-DC14"
	rescueImage   = "ubuntu-24.04"
	finishWithin  = 15 * time.Minute
	askFinishEach = 20 * time.Second
)

func TestScratch_ADedicatedServersReadRunsFromAHelperAndAnAbandonedStepLeavesNothing(t *testing.T) {
	in := proofInputs(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Minute)
	defer cancel()
	hc := hetzner(in)
	t.Cleanup(func() { tearDownProof(t, in) })

	require.NoError(t, os.MkdirAll(stateDir(in.label), 0o700))
	var err error
	in.platform, in.platformToken, err = ensureStandIn(ctx, in)
	require.NoError(t, err, "the stand-in for the platform")
	rescue := newRescueStandIn(ctx, t, hc, in)
	fake := robottest.New(t)
	fake.AddServer(robottest.Server{Number: proofServer, IP: rescue.ip.String(), DC: proofDC, Status: "ready"})
	proxy := httptest.NewServer(rescue.behind(fake))
	t.Cleanup(proxy.Close)
	t.Logf("the rescue stand-in answers at %s, which the operator must never dial; the stand-in for the platform is %s", rescue.ip, in.platform)

	ctx = scratchContext(ctx, in)
	k := robotcluster.New(robotcluster.Config{Block: scratchBlock, Boundary: "mitstack-scratch-cluster-boundary", DeclaredSize: controlPlaneSize})
	plane := k.NewPlane(robotcluster.CloudAPIAt(controlplane.Endpoint, scratchBlock)(in.hetznerToken), in.label.subscription(), string(in.label))
	helper, err := k.Helper(ctx, plane, fake.ClientAt(proxy.URL))
	require.NoError(t, err)
	name := robotcluster.RobotName(in.label.subscription())
	target := robot.Target{Server: proofServer, Name: name, VSwitch: name, Firewall: robotcluster.WorkerFirewallFor(plane, proofServer)}

	began := time.Now()
	p, err := begin(ctx, fake, helper, target)
	require.NoError(t, err, "the read's Begin")
	t.Logf("Begin took %s against the fake Robot and made helper %d with mailbox %s", time.Since(began).Round(time.Millisecond), p.Helper, p.Mailbox)
	assertHelperFirewall(ctx, t, hc, in, rescue.ip, in.platform)
	out := finish(ctx, t, helper, target, p)
	t.Logf("the read's output, as the helper deposited it:\n%s", out)
	assert.Regexp(t, `(?m)^efi (yes|no)$`, out, "the read names the firmware the rescue system booted by")
	assert.Regexp(t, `(?m)^mac [0-9a-f:]{17}$`, out, "the read names the public card")
	hw, err := robot.ParseHardware(out)
	t.Logf("the worker's parse of the read: EFI %v, card %s, install disk %q, refusal %v", hw.EFI, hw.MAC, hw.Disk, err)
	rescue.assertNothingLeft(ctx, t, fake, target, p, in)

	p, err = begin(ctx, fake, helper, target)
	require.NoError(t, err, "the second read's Begin")
	t.Logf("abandoning helper %d and mailbox %s before the helper deposits", p.Helper, p.Mailbox)
	require.NoError(t, helper.Abandon(ctx, target, p), "the abandon")
	rescue.assertNothingLeft(ctx, t, fake, target, p, in)

	t.Run("a helper past the project's server limit leaves the dedicated server untouched", func(t *testing.T) {
		atLimit := cloudThrough(t, func(r *http.Request) bool { return r.Method == http.MethodPost && r.URL.Path == "/v1/servers" },
			http.StatusForbidden, `{"error":{"code":"resource_limit_exceeded","message":"server limit exceeded"}}`)
		limited, err := k.Helper(ctx, k.NewPlane(robotcluster.CloudAPIAt(atLimit, scratchBlock)(in.hetznerToken), in.label.subscription(), string(in.label)), fake.ClientAt(proxy.URL))
		require.NoError(t, err)
		before, resets, firewall := fake.State(proofServer), len(fake.FirewallsAtReset(proofServer)), fake.Firewall(proofServer)

		_, err = begin(ctx, fake, limited, target)

		var refused *controlplane.Refusal
		require.ErrorAs(t, err, &refused, "the Begin of a helper past the limit")
		after := fake.State(proofServer)
		t.Logf("Begin refused with class %s: %s", refused.Class, refused.Message)
		t.Logf("the dedicated server before: name %q, boots %s, rescue active %v; after: name %q, boots %s, rescue active %v; resets during the Begin: %d",
			before.Name, before.Booted, before.RescueActive, after.Name, after.Booted, after.RescueActive, len(fake.FirewallsAtReset(proofServer))-resets)
		assert.Equal(t, "server-limit-reached", refused.Class)
		assert.Contains(t, refused.Message, "server limit exceeded", "the refusal quotes Hetzner's limit")
		assert.Equal(t, before, after, "the dedicated server's name and boot")
		assert.Equal(t, resets, len(fake.FirewallsAtReset(proofServer)), "resets of the dedicated server")
		assert.Equal(t, firewall, fake.Firewall(proofServer), "the dedicated server's firewall")
		assertNoHelper(ctx, t, hc, in)
	})

	t.Run("a clean-up that fails halfway leaves its rest to the next Abandon, which resets nothing twice", func(t *testing.T) {
		var refusedDelete atomic.Bool
		flaky := cloudThrough(t, func(r *http.Request) bool {
			return r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/servers/") && refusedDelete.CompareAndSwap(false, true)
		}, http.StatusForbidden, `{"error":{"code":"forbidden","message":"refused by the proof"}}`)
		halfway, err := k.Helper(ctx, k.NewPlane(robotcluster.CloudAPIAt(flaky, scratchBlock)(in.hetznerToken), in.label.subscription(), string(in.label)), fake.ClientAt(proxy.URL))
		require.NoError(t, err)
		p, err := begin(ctx, fake, halfway, target)
		require.NoError(t, err, "the Begin")
		resets := len(fake.FirewallsAtReset(proofServer))

		err = halfway.Abandon(ctx, target, p)

		var failed *robot.CleanUpFailed
		require.ErrorAs(t, err, &failed, "the Abandon whose helper delete Hetzner refused")
		t.Logf("the first Abandon failed: %v; it left helper %d, mailbox %q, prepared %v, owing a reset %v; resets it made: %d",
			failed.Err, failed.Left.Helper, failed.Left.Mailbox, failed.Left.Prepared, failed.Left.Booted, len(fake.FirewallsAtReset(proofServer))-resets)
		assert.Equal(t, p.Helper, failed.Left.Helper, "the helper the clean-up left")
		assert.False(t, failed.Left.Booted, "the clean-up's own reset landed, so none is owed")
		assert.Equal(t, resets+1, len(fake.FirewallsAtReset(proofServer)), "the clean-up's one reset")

		fake.Settle()
		require.NoError(t, halfway.Abandon(ctx, target, failed.Left), "the second Abandon, with what the first left")
		t.Logf("the second Abandon succeeded; resets since the first: %d", len(fake.FirewallsAtReset(proofServer))-resets-1)
		assert.Equal(t, resets+1, len(fake.FirewallsAtReset(proofServer)), "no second reset")
		rescue.assertNothingLeft(ctx, t, fake, target, p, in)
	})
}

// cloudThrough is the Cloud API's address through a proxy that answers each request refuse matches with status and body
// in Hetzner's form, and passes every other one on.
func cloudThrough(t *testing.T, refuse func(*http.Request) bool, status int, body string) string {
	t.Helper()
	upstream, err := url.Parse(strings.TrimSuffix(controlplane.Endpoint, "/v1"))
	require.NoError(t, err)
	forward := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(upstream) }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refuse(r) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
			return
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/v1"
}

func assertNoHelper(ctx context.Context, t *testing.T, hc *hcloud.Client, in inputs) {
	t.Helper()
	selector := robotcluster.HelperSelector(scratchBlock, in.label.subscription())
	helpers, err := hc.Server.AllWithOpts(ctx, hcloud.ServerListOpts{ListOpts: hcloud.ListOpts{LabelSelector: selector}})
	require.NoError(t, err)
	firewalls, err := hc.Firewall.AllWithOpts(ctx, hcloud.FirewallListOpts{ListOpts: hcloud.ListOpts{LabelSelector: selector}})
	require.NoError(t, err)
	t.Logf("left standing: %d helpers, %d helper firewalls", len(helpers), len(firewalls))
	assert.Empty(t, helpers, "no helper of the subscription stands")
	assert.Empty(t, firewalls, "no helper firewall of the subscription stands")
}

func proofInputs(t *testing.T) inputs {
	t.Helper()
	label := runLabel(os.Getenv(proofLabelKey))
	if label == "" {
		label = "helper-proof"
	}
	require.True(t, label.valid(), "%s takes %s", proofLabelKey, labelPattern)
	in := inputs{label: label, hetznerToken: os.Getenv(keyHetznerToken)}
	require.NotEmpty(t, in.hetznerToken, "%s is unset: load the workspace .env with dotenv_load first", keyHetznerToken)
	egress, err := netip.ParseAddr(os.Getenv(keyEgress))
	require.NoError(t, err, "%s takes this workstation's public IPv4 address, the one the stand-in admits SSH from", keyEgress)
	in.egress = egress
	return in
}

// rescueStandIn is a Cloud server on a fixed address that the proxy boots as the dedicated server's rescue system.
type rescueStandIn struct {
	t        *testing.T
	hc       *hcloud.Client
	in       inputs
	ip       netip.Addr
	address  *hcloud.PrimaryIP
	firewall *hcloud.Firewall
}

func (r *rescueStandIn) name() string { return string(r.in.label) + "-rescue" }

func (r *rescueStandIn) labels() map[string]string {
	return map[string]string{loopLabel: string(r.in.label)}
}

func newRescueStandIn(ctx context.Context, t *testing.T, hc *hcloud.Client, in inputs) *rescueStandIn {
	t.Helper()
	r := &rescueStandIn{t: t, hc: hc, in: in}
	made, _, err := hc.PrimaryIP.Create(ctx, hcloud.PrimaryIPCreateOpts{Name: r.name(), Type: hcloud.PrimaryIPTypeIPv4,
		AssigneeType: "server", Location: poolLocation, AutoDelete: hcloud.Ptr(false), Labels: r.labels()})
	require.NoError(t, err, "the rescue stand-in's address")
	r.address = made.PrimaryIP
	r.ip = netip.MustParseAddr(made.PrimaryIP.IP.String())
	fw, _, err := hc.Firewall.Create(ctx, hcloud.FirewallCreateOpts{Name: r.name(), Labels: r.labels()})
	require.NoError(t, err, "the rescue stand-in's firewall, which admits nothing until Robot's firewall names an address")
	r.firewall = fw.Firewall
	return r
}

// behind fronts the fake Robot: a reset into rescue boots the stand-in with the step's key, a reset into the disk
// deletes it, and each firewall write is mirrored onto the stand-in's Cloud firewall, exact addresses only.
func (r *rescueStandIn) behind(fake *robottest.Fake) http.Handler {
	target, err := url.Parse(fake.URL)
	require.NoError(r.t, err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ModifyResponse = func(resp *http.Response) error {
		req := resp.Request
		if req.Method != http.MethodPost || resp.StatusCode >= 300 {
			return nil
		}
		ctx := context.WithoutCancel(req.Context())
		switch {
		case strings.HasPrefix(req.URL.Path, "/reset/"):
			return r.reset(ctx, fake.State(proofServer))
		case strings.HasPrefix(req.URL.Path, "/firewall/"):
			return r.mirror(ctx, fake.Firewall(proofServer))
		}
		return nil
	}
	return proxy
}

func (r *rescueStandIn) reset(ctx context.Context, state robottest.State) error {
	if err := r.deleteServer(ctx); err != nil {
		return err
	}
	if state.Booted != "rescue" {
		r.t.Logf("Robot reset the server into its disk, so the rescue stand-in is gone")
		return nil
	}
	var keys []*hcloud.SSHKey
	for i, key := range state.RescueKeys {
		made, _, err := r.hc.SSHKey.Create(ctx, hcloud.SSHKeyCreateOpts{Name: r.name() + "-key-" + string(rune('a'+i)), PublicKey: key, Labels: r.labels()})
		if err != nil {
			return err
		}
		keys = append(keys, made)
	}
	serverType, err := smallServerType(ctx, r.hc)
	if err != nil {
		return err
	}
	made, _, err := r.hc.Server.Create(ctx, hcloud.ServerCreateOpts{
		Name: r.name(), ServerType: &hcloud.ServerType{Name: serverType}, Image: &hcloud.Image{Name: rescueImage},
		Location: &hcloud.Location{Name: poolLocation}, SSHKeys: keys, Labels: r.labels(),
		PublicNet: &hcloud.ServerCreatePublicNet{EnableIPv4: true, IPv4: r.address},
		Firewalls: []*hcloud.ServerCreateFirewall{{Firewall: *r.firewall}},
	})
	if err != nil {
		return err
	}
	r.t.Logf("Robot reset the server into rescue, so the rescue stand-in %d boots on %s admitting the step's key alone", made.Server.ID, r.ip)
	return nil
}

func (r *rescueStandIn) deleteServer(ctx context.Context) error {
	server, _, err := r.hc.Server.GetByName(ctx, r.name())
	if err != nil || server == nil {
		return err
	}
	res, _, err := r.hc.Server.DeleteWithResult(ctx, server)
	if err != nil {
		return err
	}
	if err := r.hc.Action.WaitFor(ctx, res.Action); err != nil {
		return err
	}
	keys, err := r.hc.SSHKey.AllWithOpts(ctx, hcloud.SSHKeyListOpts{ListOpts: hcloud.ListOpts{LabelSelector: loopSelector(r.in)}})
	if err != nil {
		return err
	}
	for _, key := range keys {
		if strings.HasPrefix(key.Name, r.name()+"-key-") {
			if _, err := r.hc.SSHKey.Delete(ctx, key); err != nil {
				return err
			}
		}
	}
	return nil
}

// mirror sets the stand-in's inbound rules to each rule of Robot's firewall that admits one TCP port from one address.
func (r *rescueStandIn) mirror(ctx context.Context, fw robot.Firewall) error {
	var rules []hcloud.FirewallRule
	for _, rule := range fw.Input {
		src, err := netip.ParsePrefix(rule.SrcIP)
		if rule.Action != "accept" || rule.Protocol != "tcp" || err != nil || src.Bits() != 32 || strings.ContainsAny(rule.DstPort, "-,") || rule.DstPort == "" {
			continue
		}
		rules = append(rules, hcloud.FirewallRule{Direction: hcloud.FirewallRuleDirectionIn, Protocol: hcloud.FirewallRuleProtocolTCP,
			Port: hcloud.Ptr(rule.DstPort), SourceIPs: []net.IPNet{{IP: src.Addr().AsSlice(), Mask: net.CIDRMask(32, 32)}}})
		r.t.Logf("Robot's firewall admits %s to port %s, and the rescue stand-in's firewall now does too", rule.SrcIP, rule.DstPort)
	}
	if len(rules) == 0 {
		r.t.Logf("Robot's firewall admits no single address to the rescue stand-in, so its firewall admits nothing")
	}
	actions, _, err := r.hc.Firewall.SetRules(ctx, r.firewall, hcloud.FirewallSetRulesOpts{Rules: rules})
	if err != nil {
		return err
	}
	return r.hc.Action.WaitFor(ctx, actions...)
}

func (r *rescueStandIn) assertNothingLeft(ctx context.Context, t *testing.T, fake *robottest.Fake, target robot.Target, p robot.Pending, in inputs) {
	t.Helper()
	selector := robotcluster.HelperSelector(scratchBlock, in.label.subscription())
	helpers, err := r.hc.Server.AllWithOpts(ctx, hcloud.ServerListOpts{ListOpts: hcloud.ListOpts{LabelSelector: selector}})
	require.NoError(t, err)
	firewalls, err := r.hc.Firewall.AllWithOpts(ctx, hcloud.FirewallListOpts{ListOpts: hcloud.ListOpts{LabelSelector: selector}})
	require.NoError(t, err)
	stand, _, err := r.hc.Server.GetByName(ctx, r.name())
	require.NoError(t, err)
	state := fake.State(proofServer)
	_, _, takeErr := mailbox.Platform{BaseURL: in.platform, Subscription: in.label.subscription(), Token: in.platformToken}.Take(ctx, p.Mailbox)

	t.Logf("left standing: %d helpers, %d helper firewalls; the rescue stand-in deleted: %v; Robot boots %s, rescue active %v; the mailbox's take answers %v",
		len(helpers), len(firewalls), stand == nil, state.Booted, state.RescueActive, takeErr)
	assert.Empty(t, helpers, "no helper of the subscription stands")
	assert.Empty(t, firewalls, "no helper firewall of the subscription stands")
	assert.Nil(t, stand, "the server left rescue, so its stand-in is gone")
	assert.Equal(t, "disk", state.Booted, "Robot boots the server from its disk again")
	assert.False(t, state.RescueActive, "no rescue boot stays armed")
	for _, key := range fake.Keys() {
		assert.NotEqual(t, target.Name+"-rescue", key.Name, "the step's rescue key is deleted from Robot")
	}
	assert.True(t, robotcluster.HoldsWorkerRules(fake.Firewall(proofServer), target.Firewall), "Robot's firewall holds the worker's rules again")
	assert.ElementsMatch(t, target.Firewall.Input, fake.Firewall(proofServer).Input, "Robot's firewall admits only what the worker's rules do, so the rescue window is closed")
	assert.ErrorIs(t, takeErr, mailbox.ErrMissing, "the mailbox is closed on the stand-in")
}

func assertHelperFirewall(ctx context.Context, t *testing.T, hc *hcloud.Client, in inputs, rescue netip.Addr, platform string) {
	t.Helper()
	firewalls, err := hc.Firewall.AllWithOpts(ctx, hcloud.FirewallListOpts{ListOpts: hcloud.ListOpts{
		LabelSelector: robotcluster.HelperSelector(scratchBlock, in.label.subscription())}})
	require.NoError(t, err)
	require.Len(t, firewalls, 1, "one helper firewall stands")
	standIn := strings.TrimPrefix(platform, "https://")
	var got []string
	for _, rule := range firewalls[0].Rules {
		var to []string
		for _, ip := range rule.DestinationIPs {
			to = append(to, ip.String())
		}
		for _, ip := range rule.SourceIPs {
			to = append(to, "from "+ip.String())
		}
		port := ""
		if rule.Port != nil {
			port = *rule.Port
		}
		got = append(got, string(rule.Direction)+" "+string(rule.Protocol)+" "+port+" "+strings.Join(to, ","))
	}
	t.Logf("the helper's firewall %d at Hetzner holds: %s", firewalls[0].ID, strings.Join(got, "; "))
	assert.ElementsMatch(t, []string{"out tcp 22 " + rescue.String() + "/32", "out tcp 443 " + standIn + "/32"}, got,
		"no inbound rule, and outbound only the rescue system's SSH port and the mailbox's port, at exact addresses")
}

// begin calls Begin until it stops answering *robot.Settling, and has the fake Robot apply its changes after each call, as
// the real one does in the minutes before the platform calls again.
func begin(ctx context.Context, fake *robottest.Fake, helper robot.Helper, target robot.Target) (p robot.Pending, err error) {
	for range 4 {
		p, err = helper.Begin(ctx, target, robotworker.ReadArgs()...)
		fake.Settle()
		if !errors.As(err, new(*robot.Settling)) {
			return p, err
		}
	}
	return p, err
}

func finish(ctx context.Context, t *testing.T, helper robot.Helper, target robot.Target, p robot.Pending) string {
	t.Helper()
	deadline := time.Now().Add(finishWithin)
	for {
		out, done, err := helper.Finish(ctx, target, p)
		var failed *robot.StepFailed
		if errors.As(err, &failed) {
			t.Fatalf("the helper's step failed with status %d:\n%s", failed.Status, failed.Output)
		}
		require.NoError(t, err, "the step's Finish")
		if done {
			return out
		}
		require.True(t, time.Now().Before(deadline), "the helper deposited nothing within %s", finishWithin)
		require.NoError(t, askAgain(ctx, askFinishEach))
	}
}

func tearDownProof(t *testing.T, in inputs) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	kinds := hetznerKinds(hetzner(in))
	for _, selector := range runSelectors(in) {
		assert.NoError(t, sweepHetzner(ctx, in, kinds, selector), "sweeping %s", selector)
	}
	total := 0
	for _, selector := range runSelectors(in) {
		for _, kind := range kinds {
			found, err := kind.list(ctx, selector)
			assert.NoError(t, err)
			t.Logf("Hetzner %s with %s: %d", kind.name, selector, len(found))
			total += len(found)
		}
	}
	assert.Zero(t, total, "everything carrying the label is gone")
	assert.NoError(t, os.RemoveAll(stateDir(in.label)))
}
