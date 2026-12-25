package controlplane_test

// Each location runs its own immutable gateway at a fixed address: the network's default route moves off one that stops
// serving, and an upgrade replaces one location's gateway at a time, never a node.

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane/cloudtest"
	"github.com/mitstack-eu/talos-cluster-kit/gateway"
	"github.com/mitstack-eu/talos-cluster-kit/report"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const reportEvery = report.Interval

// reportReceived is when the newest node report arrived: every five minutes, until h.reportsStopAt.
func (h *harness) reportReceived() time.Time {
	if !h.reportsStopAt.IsZero() && h.now.After(h.reportsStopAt) {
		return h.reportsStopAt.Truncate(reportEvery)
	}
	return h.now.Truncate(reportEvery)
}

// withReports reads each gateway as the node report every five minutes would: serving once it runs at its address and
// h.servesAfter has passed since its creation, unless h.failing names its address, or h.unread names it and the report
// names no gateway there. Each report lists h.images.
func withReports(h *harness) {
	h.plane.ReadReport = func(_ context.Context, since time.Time) (*report.Read, error) {
		received := h.reportReceived()
		if !received.After(since) {
			return nil, nil
		}
		body := map[string]any{"images": append([]report.ImageRef{}, h.images...)}
		if h.noImageList {
			body = map[string]any{"pods": []any{}}
		}
		data, err := json.Marshal(body)
		return &report.Read{Body: data, At: received}, err
	}
	h.plane.ReadGateway = func(_ context.Context, address string, since time.Time) (controlplane.GatewayReading, error) {
		received := h.reportReceived()
		probed := received
		if !h.probesStopAt.IsZero() && probed.After(h.probesStopAt) {
			probed = h.probesStopAt
		}
		if !received.After(since) {
			return controlplane.GatewayReading{Detail: "no node report was received since " + since.Format(time.RFC3339)}, nil
		}
		oldest := received.Add(-49 * reportEvery)
		h.readBetweenCalls(address, oldest, probed)
		r := h.newestReading(address, since, received, probed)
		r.ServedSince = oldest.After(since) || slices.ContainsFunc(h.probed[address], func(earlier controlplane.GatewayReading) bool {
			return earlier.Serving && earlier.At.After(since)
		})
		return r, nil
	}
}

// readBetweenCalls records what the probe read of address at each report from oldest up to newest that no call of the
// plane read: not serving while the gateway was off, else serving, unless the harness holds it failing or unread.
func (h *harness) readBetweenCalls(address string, oldest, newest time.Time) {
	gateways := slices.DeleteFunc(h.byRole(controlplane.RoleGateway), func(gw controlplane.Server) bool { return !slices.Contains(addressesOf(gw), address) })
	for at := oldest; at.Before(newest); at = at.Add(reportEvery) {
		if slices.ContainsFunc(h.probed[address], func(r controlplane.GatewayReading) bool { return r.At.Equal(at) }) {
			continue
		}
		for _, gw := range gateways {
			if !at.After(gw.Created) {
				continue
			}
			switch ran := h.cloud.RanAt(gw.ID, at); {
			case !ran:
				h.probedReading(address, controlplane.GatewayReading{Read: true, At: at})
			case !slices.Contains(slices.Concat(h.failing, h.unread), address) && !gw.Created.Add(h.servesAfter).After(at):
				h.probedReading(address, controlplane.GatewayReading{Read: true, Serving: true, At: at})
			}
		}
	}
	slices.SortFunc(h.probed[address], func(a, b controlplane.GatewayReading) int { return a.At.Compare(b.At) })
}

// newestReading is what the report received at received, whose reading the probe took at probed, says of address.
func (h *harness) newestReading(address string, since, received, probed time.Time) controlplane.GatewayReading {
	detail := "the node report received at " + received.Format(time.RFC3339)
	// The report then gives up the probe's last reading and names why it has none, under no time it was probed.
	if received.Sub(probed) > 15*time.Minute {
		return controlplane.GatewayReading{Read: true, At: received, Detail: detail + " reads that the outside probe stopped"}
	}
	if slices.Contains(h.unread, address) || !probed.After(since) || !h.probesStandbys && slices.Contains(controlplane.GatewayStandbys[:], address) {
		return controlplane.GatewayReading{Detail: detail + " names no gateway at " + address}
	}
	if slices.Contains(h.failing, address) {
		return h.failedReading(address, since, controlplane.GatewayReading{Read: true, At: probed, Detail: detail + " reads its mirror not answering"})
	}
	for _, gw := range h.byRole(controlplane.RoleGateway) {
		// A server cut off after the report was received still ran when the report read it.
		ranAtReport := gw.Status == controlplane.ServerRunning || h.cloud.RanAt(gw.ID, received)
		if ranAtReport && slices.Contains(addressesOf(gw), address) && !gw.Created.Add(h.servesAfter).After(received) {
			return h.probedReading(address, controlplane.GatewayReading{Read: true, Serving: true, At: probed, Detail: detail})
		}
	}
	return h.failedReading(address, since, controlplane.GatewayReading{Read: true, At: probed, Detail: detail + " reads no answer from " + address})
}

func (h *harness) probedReading(address string, r controlplane.GatewayReading) controlplane.GatewayReading {
	if h.probed == nil {
		h.probed = map[string][]controlplane.GatewayReading{}
	}
	h.probed[address] = append(slices.DeleteFunc(h.probed[address], func(earlier controlplane.GatewayReading) bool { return earlier.At.Equal(r.At) }), r)
	return r
}

// failedReading is r with when the probe's reading before it, since then, found the gateway not serving too.
func (h *harness) failedReading(address string, since time.Time, r controlplane.GatewayReading) controlplane.GatewayReading {
	for _, earlier := range h.probed[address] {
		switch {
		case !earlier.At.After(since) || !earlier.At.Before(r.At):
		case earlier.Serving:
			r.FailedBefore = time.Time{}
		default:
			r.FailedBefore = earlier.At
		}
	}
	return h.probedReading(address, r)
}

func (h *harness) gatewayIn(loc string) controlplane.Server {
	h.t.Helper()
	gateways := controlplane.ServersIn(h.byRole(controlplane.RoleGateway), loc)
	require.Len(h.t, gateways, 1, "gateways in %s", loc)
	return gateways[0]
}

func (h *harness) relabelGateways(list string) {
	h.t.Helper()
	for _, gw := range h.byRole(controlplane.RoleGateway) {
		labels := maps.Clone(gw.Labels)
		labels[controlplane.KeyGatewayList] = list
		if list == "" {
			delete(labels, controlplane.KeyGatewayList)
		}
		require.NoError(h.t, h.cloud.SetServerLabels(context.Background(), gw.ID, labels))
	}
}

// builtFromAnEarlierList is a built cluster, set up by opts, whose gateways, with the ids it returns, await an Update.
func builtFromAnEarlierList(t *testing.T, opts ...func(*harness)) (*harness, []int64) {
	t.Helper()
	h := builtHarness(t, opts...)
	h.relabelGateways("an-earlier-list")
	return h, h.gatewayIDs()
}

func (h *harness) gatewayLeaf(gw controlplane.Server) *x509.Certificate {
	h.t.Helper()
	part := gatewayParts(h.t, h.cloud.UserData[gw.ID])[0]
	block, _ := pem.Decode([]byte(decodeCloudConfig(h.t, part).file(h.t, "/etc/mitstack-gateway/tls.crt").Content))
	require.NotNil(h.t, block, "the certificate of gateway %d", gw.ID)
	leaf, err := x509.ParseCertificate(block.Bytes)
	require.NoError(h.t, err)
	return leaf
}

func TestPlane_BuildsAGatewayInEachLocationAtItsOwnAddressUnderOneCA(t *testing.T) {
	h := newHarness(t)

	h.built()

	network := h.network()
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(h.ca.Cert))
	for _, loc := range controlplane.Locations {
		gw := h.gatewayIn(loc)
		address := controlplane.GatewayAddresses[loc]
		assert.Equal(t, address, gw.PrivateIPs[network.ID], "the gateway in %s's address", loc)
		assert.NotEmpty(t, gw.PublicIPv4, "the gateway in %s's public address", loc)
		assert.NotEmpty(t, gw.Labels[controlplane.KeyGatewayList], "the gateway in %s's list label", loc)
		bootstraps := loc == controlplane.GatewayLocation
		assert.Len(t, gatewayParts(t, h.cloud.UserData[gw.ID]), map[bool]int{true: 2, false: 1}[bootstraps],
			"the parts of the gateway in %s, of which only the first location's bootstraps etcd", loc)
		_, err := h.gatewayLeaf(gw).Verify(x509.VerifyOptions{Roots: roots, CurrentTime: h.now, DNSName: address})
		assert.NoError(t, err, "the gateway in %s's certificate for %s under the cluster's CA", loc, address)
	}
	assert.Len(t, h.byRole(controlplane.RoleGateway), len(controlplane.Locations), "gateways")
	require.Len(t, h.installed, 1, "installs")
	assert.Equal(t, controlplane.GatewayAddrs(), h.installed[0].Gateways, "the gateways every node pulls through")
}

func TestPlane_RecordsEachGatewayCertificatesSerialValidityAndRenewalTimeAndLabelsTheGatewayWithWhenItLapses(t *testing.T) {
	h := newHarness(t)

	h.built()

	for _, loc := range controlplane.Locations {
		gw := h.gatewayIn(loc)
		leaf := h.gatewayLeaf(gw)
		renewal := leaf.NotAfter.Add(-controlplane.GatewayCertRenewBefore)
		assert.Contains(t, h.events, fmt.Sprintf("issued the certificate of the gateway in %s at %s: serial %s, valid from %s until %s, renewed by replacing the gateway from %s",
			loc, controlplane.GatewayAddresses[loc], leaf.SerialNumber.Text(16), leaf.NotBefore.UTC().Format(time.RFC3339),
			leaf.NotAfter.UTC().Format(time.RFC3339), renewal.UTC().Format(time.RFC3339)))
		assert.Equal(t, strconv.FormatInt(leaf.NotAfter.Unix(), 10), gw.Labels[controlplane.KeyGatewayCertExpires],
			"the gateway in %s's label naming when its certificate lapses", loc)
		assert.True(t, renewal.After(leaf.NotBefore), "the certificate of the gateway in %s is renewed at %s, by its issue at %s", loc, renewal, leaf.NotBefore)
	}
}

func TestPlane_NoUserDataOrManifestHoldsTheGatewayCAKey(t *testing.T) {
	h := newHarness(t)

	h.built()

	block, _ := pem.Decode(h.ca.Key)
	require.NotNil(t, block)
	body := strings.Split(strings.TrimSpace(string(pem.EncodeToMemory(block))), "\n")
	needles := body[1 : len(body)-1]
	var haystacks []string
	for _, spec := range h.cloud.ServerSpecs {
		haystacks = append(haystacks, decodedUserData(t, spec.UserData)...)
	}
	for _, c := range h.installed {
		for _, m := range slices.Concat(c.Components.Served, c.Components.Inline) {
			haystacks = append(haystacks, string(m.Bytes))
		}
	}
	require.NotEmpty(t, haystacks)
	for _, hay := range haystacks {
		for _, needle := range needles {
			require.NotContains(t, hay, needle, "rendered user data or a manifest holds a line of the gateway CA's key")
		}
	}
}

// decodedUserData is the user data whole, each MIME part, and each file cloud-init writes from it, decoded.
func decodedUserData(t *testing.T, data string) []string {
	t.Helper()
	if data == "" {
		return nil
	}
	parts := []string{data}
	if strings.HasPrefix(data, "Content-Type: multipart/mixed") {
		parts = gatewayParts(t, data)
	}
	out := []string{data}
	for _, part := range parts {
		config := decodeCloudConfig(t, part)
		out = append(out, part)
		for _, f := range config.WriteFiles {
			out = append(out, config.file(t, f.Path).Content)
		}
	}
	return out
}

func TestPlane_MovesTheDefaultRouteOffAGatewayThatStoppedServing(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(h *harness, gw controlplane.Server)
	}{
		{"powered off", func(h *harness, gw controlplane.Server) { h.cloud.StopServer(gw.ID) }},
		{"read failing by a node report", func(h *harness, _ controlplane.Server) {
			h.failing = []string{controlplane.GatewayAddress}
			h.now = h.now.Add(reportEvery)
		}},
		{"in a location lost with the node reports, whose servers Hetzner still reads running", func(h *harness, gw controlplane.Server) {
			h.reportsStopAt = h.now
			h.cloud.Unmeasured[gw.ID] = true
			h.now = h.now.Add(controlplane.ReportSilence + reportEvery)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, withReports)
			tc.stop(h, h.gatewayIn(controlplane.GatewayLocation))

			require.NoError(t, h.ensure())

			assert.Equal(t, []controlplane.Route{{Destination: "0.0.0.0/0", Gateway: controlplane.GatewayAddresses["nbg1"]}}, h.network().Routes, "the network's routes")
			assert.Contains(t, h.events, fmt.Sprintf("routed the network's default route via gateway %d in nbg1 at %s, since the gateway at %s does not serve",
				h.gatewayIn("nbg1").ID, controlplane.GatewayAddresses["nbg1"], controlplane.GatewayAddress))
		})
	}
}

func TestPlane_NodeReportsThatStopAloneMoveNoRouteOffAGatewayHetznerStillMeasures(t *testing.T) {
	h := builtHarness(t, withReports)
	h.reportsStopAt = h.now
	h.now = h.now.Add(24 * time.Hour)
	before := h.cloud.Writes()

	require.NoError(t, h.ensure())

	assert.Equal(t, before, h.cloud.Writes(), "changes while the platform receives no report")
	assert.Empty(t, h.problems(), "the problems while the platform receives no report")
}

func TestPlane_AReportWithinTheSilenceJudgesAGatewayWithNoReadOfItsMetrics(t *testing.T) {
	h := builtHarness(t, withReports)
	h.reportsStopAt = h.now
	h.now = h.reportReceived().Add(controlplane.ReportSilence - time.Second)
	before := len(h.cloud.MetricsReads)

	require.NoError(t, h.ensure())

	assert.Len(t, h.cloud.MetricsReads, before, "reads of Hetzner's metrics")
}

func TestPlane_MovesNoRouteWhenTheGatewaysMetricsCannotBeRead(t *testing.T) {
	h := builtHarness(t, withReports)
	h.reportsStopAt = h.now
	h.now = h.now.Add(controlplane.ReportSilence + reportEvery)
	h.cloud.FailMetrics = errors.New("server error (server_error)")
	routes := h.network().Routes

	err := h.ensure()

	require.ErrorIs(t, err, h.cloud.FailMetrics)
	assert.Equal(t, routes, h.network().Routes, "the network's routes")
}

func TestPlane_ReadsTheRouteAsAProblemOnceItsGatewayFallsSilentAndHetznerHoldsNoSampleOfIt(t *testing.T) {
	h := builtHarness(t, withReports)
	gw := h.gatewayIn(controlplane.GatewayLocation)
	h.reportsStopAt = h.now
	h.cloud.Unmeasured[gw.ID] = true
	h.now = h.now.Add(controlplane.ReportSilence + reportEvery)

	problems := h.problems()

	assert.Contains(t, problems, fmt.Sprintf("network %d's default route goes to gateway %d in fsn1, which does not serve", h.network().ID, gw.ID))
}

func TestPlane_AddsTheDefaultRouteOnTheNextCallWhenItsAddFailsAfterItsDelete(t *testing.T) {
	h := builtHarness(t, withReports)
	h.cloud.StopServer(h.gatewayIn(controlplane.GatewayLocation).ID)
	h.cloud.FailRoute["add"] = errors.New("server error (server_error)")

	err := h.ensure()

	require.Error(t, err)
	assert.Contains(t, err.Error(), "the default route via 10.0.0.2 is deleted and the network has none until the next call adds it")
	assert.Empty(t, h.network().Routes, "the network's routes after the failed add")
	assert.Contains(t, h.plane.Problems(context.Background(), h.read()), fmt.Sprintf("network %d has no default route", h.network().ID))
	require.NoError(t, h.ensure())
	assert.Equal(t, []controlplane.Route{{Destination: "0.0.0.0/0", Gateway: controlplane.GatewayAddresses["nbg1"]}}, h.network().Routes, "the network's routes on the next call")
}

func TestPlane_PowersAStoppedGatewayBackOnOnceAnOutageAndReadsItUnhealthyWhenItStaysDown(t *testing.T) {
	h := builtHarness(t, withReports)
	gw := h.gatewayIn(controlplane.GatewayLocation)
	stopped := h.now

	h.cloud.StopServer(gw.ID)
	require.NoError(t, h.converge())

	assert.Equal(t, controlplane.ServerRunning, h.gatewayIn(controlplane.GatewayLocation).Status, "the stopped gateway")
	assert.Contains(t, h.events, fmt.Sprintf("powered gateway %d in fsn1 back on, which was off since Hetzner ran stop_server on it at %s", gw.ID, stopped.Format(time.RFC3339)))
	h.now = h.now.Add(2 * reportEvery)
	h.cloud.StopServer(gw.ID)
	require.NoError(t, h.converge())
	assert.Equal(t, controlplane.ServerRunning, h.gatewayIn(controlplane.GatewayLocation).Status, "a gateway stopped again after a report read it serving")
	poweredOn := h.now

	h.cloud.StopServer(gw.ID)
	require.NoError(t, h.converge())

	assert.Equal(t, controlplane.ServerOff, h.gatewayIn(controlplane.GatewayLocation).Status, "a gateway stopped again before any report read it serving")
	cause, detail := h.unhealthy()
	assert.Equal(t, controlplane.CauseGatewayDown, cause)
	assert.Contains(t, detail, fmt.Sprintf("gateway %d in fsn1 was powered back on at %s and is off", gw.ID, poweredOn.Format(time.RFC3339)))
	assert.Empty(t, h.plane.Problems(context.Background(), h.read()), "problems, with the route on another gateway")
}

func TestPlane_AGatewayWhosePowerBackOutlivesItsCallIsReadStartingNotDownAndRunsOnceItFinishes(t *testing.T) {
	h := builtHarness(t, withReports)
	gw := h.gatewayIn(controlplane.GatewayLocation)
	starts := h.sent(gw.ID, cloudtest.StartServerCommand)
	h.cloud.StopServer(gw.ID)
	h.cloud.HoldNext[controlplane.RoleGateway] = cloudtest.StartServerCommand
	require.ErrorIs(t, h.converge(), context.DeadlineExceeded, "the call whose power-back outlived it")
	h.now = h.now.Add(2 * reportEvery)

	err := h.converge()

	require.NoError(t, err, "a call while the gateway's power-back runs")
	assert.Equal(t, gw.ID, h.gatewayIn(controlplane.GatewayLocation).ID, "the gateway in fsn1 while its power-back runs")
	cause, detail := h.unhealthy()
	assert.Empty(t, cause, "the cause read while the gateway's power-back runs: %s", detail)
	assert.Contains(t, h.problems(), fmt.Sprintf("gateway %d in fsn1 is starting, since Hetzner still runs its start_server action on it", gw.ID))
	h.cloud.FinishAction(gw.ID)
	require.NoError(t, h.converge(), "the call once the gateway's power-back finished")
	assert.Equal(t, controlplane.ServerRunning, h.gatewayIn(controlplane.GatewayLocation).Status, "the gateway once its power-back finished")
	assert.Equal(t, starts+1, h.sent(gw.ID, cloudtest.StartServerCommand), "the starts sent at the gateway: %v", h.cloud.ActionsSent(gw.ID))
}

func TestPlane_AGatewayWhosePowerBackStillRunsPastTheGatewaysDeadlineIsReadDown(t *testing.T) {
	h := builtHarness(t, withReports)
	gw := h.gatewayIn(controlplane.GatewayLocation)
	h.cloud.StopServer(gw.ID)
	h.cloud.HoldNext[controlplane.RoleGateway] = cloudtest.StartServerCommand
	poweredOn := h.now
	require.ErrorIs(t, h.converge(), context.DeadlineExceeded, "the call whose power-back outlived it")
	h.now = poweredOn.Add(gateway.Deadline)

	cause, detail := h.unhealthy()

	assert.Equal(t, controlplane.CauseGatewayDown, cause, "the cause read once the gateway's power-back ran for %s", gateway.Deadline)
	assert.Contains(t, detail, fmt.Sprintf("gateway %d in fsn1 was powered back on at %s and is off", gw.ID, poweredOn.Format(time.RFC3339)))
}

// drive calls the plane, running check after each call and letting a minute pass after one that changed nothing, until
// done reads true after such a call.
func (h *harness) drive(what string, done func() bool, check func()) {
	h.t.Helper()
	for range 400 {
		before := h.cloud.Writes()
		require.NoError(h.t, h.ensure())
		check()
		if h.cloud.Writes() > before {
			continue
		}
		if done() {
			return
		}
		h.now = h.now.Add(time.Minute)
		h.cloud.Advance(h.buildTakes, h.imageTakes)
	}
	h.t.Fatalf("%s did not finish within 400 calls", what)
}

func (h *harness) upgrade(check func()) {
	h.t.Helper()
	h.beginUpgrade()
	h.drive("the upgrade", func() bool { return len(h.plane.Problems(context.Background(), h.read())) == 0 }, check)
}

// requireOneLocationWithoutItsGatewayAtMost also holds the network to one route, to a location with its gateway, and
// the cluster to nodes.
func (h *harness) requireOneLocationWithoutItsGatewayAtMost(nodes []int64) {
	h.t.Helper()
	network := h.network()
	var down []string
	for _, loc := range controlplane.Locations {
		gateways := controlplane.ServersIn(h.byRole(controlplane.RoleGateway), loc)
		if len(gateways) != 1 || gateways[0].Status != controlplane.ServerRunning || gateways[0].PrivateIPs[network.ID] != controlplane.GatewayAddresses[loc] {
			down = append(down, loc)
		}
	}
	require.LessOrEqual(h.t, len(down), 1, "locations without their running gateway at once: %v", down)
	require.Len(h.t, network.Routes, 1, "the network's routes")
	require.NotContains(h.t, down, locationOf(network.Routes[0].Gateway), "the route goes to a location without its gateway")
	require.Equal(h.t, nodes, controlplane.IDs(h.byRole(controlplane.RoleNode), controlplane.ServerID), "the nodes")
}

func TestPlane_UpgradeReplacesOneLocationsGatewayAtATimeAtItsAddressAndNoNodeAndServesTheReleaseOnlyOnceEachIsReplaced(t *testing.T) {
	h := builtHarness(t, withReports)
	current := h.gatewayIn(controlplane.GatewayLocation).Labels[controlplane.KeyGatewayList]
	nodes := controlplane.IDs(h.byRole(controlplane.RoleNode), controlplane.ServerID)
	old := controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
	built := h.servesRelease()
	h.relabelGateways("an-earlier-list")
	stale := h.servesRelease()
	installEvents := len(h.events)
	var heldEarly []string

	h.upgrade(func() {
		if h.servesRelease() {
			for _, gw := range h.byRole(controlplane.RoleGateway) {
				if gw.Labels[controlplane.KeyGatewayList] != current || gw.Status != controlplane.ServerRunning {
					heldEarly = append(heldEarly, gatewayLabel(gw))
				}
			}
		}
		h.requireOneLocationWithoutItsGatewayAtMost(nodes)
	})

	var deleted []string
	for _, e := range h.events[installEvents:] {
		if strings.HasPrefix(e, "deleted gateway") {
			deleted = append(deleted, e)
		}
	}
	require.Len(t, deleted, len(controlplane.Locations), "gateways deleted")
	for i, loc := range controlplane.Locations {
		assert.Contains(t, deleted[i], fmt.Sprintf("deleted gateway %d in %s, built from an earlier list", old[i], loc), "the replacement order")
		assert.NotContains(t, deleted[i], "outage", "the deletion event of a plane in three locations")
		gw := h.gatewayIn(loc)
		assert.NotContains(t, old, gw.ID, "the gateway in %s was not replaced", loc)
		assert.Equal(t, current, gw.Labels[controlplane.KeyGatewayList], "the replacement in %s's list", loc)
	}
	issued := slices.DeleteFunc(slices.Clone(h.events[installEvents:]), func(e string) bool { return !strings.HasPrefix(e, "issued the certificate") })
	assert.Len(t, issued, len(controlplane.Locations), "certificate events of the replacements")
	assert.NotContains(t, h.network().Labels, controlplane.KeyGatewayUpgrade, "the network's labels once the upgrade is done")
	assert.True(t, built, "whether the gateways of a cluster just built serve its release")
	assert.False(t, stale, "whether gateways built from an earlier list serve the release")
	assert.Empty(t, heldEarly, "gateways not yet built from this release's list or not running when the predicate held")
	assert.True(t, h.servesRelease(), "whether the gateways serve the release once the upgrade is done")
}

func TestPlane_AnUpgradeWhoseReplacementsServeOnlyInTheLastReportBeforeTheirDeadlineEndsWithinGatewayUpgradeBound(t *testing.T) {
	h, old := builtFromAnEarlierList(t, withReports)
	h.servesAfter = gateway.Deadline - reportEvery
	h.now = h.now.Add(h.servesAfter)
	began := h.now

	h.upgrade(func() {})

	for _, loc := range controlplane.Locations {
		assert.NotContains(t, old, h.gatewayIn(loc).ID, "the gateway in %s was not replaced", loc)
	}
	assert.LessOrEqual(t, h.now.Sub(began), controlplane.GatewayUpgradeBound, "how long the upgrade took")
}

func TestCluster_RunsTheNodeReportAndTheOutsideProbeOnceEveryReportInterval(t *testing.T) {
	set, err := newHarness(t).plane.ClusterComponents("enrolment-token")

	require.NoError(t, err)
	schedules := map[string]any{}
	for _, m := range slices.Concat(set.Served, set.Inline) {
		for _, job := range testutil.Kind(testutil.Documents(t, m.Bytes), "CronJob") {
			schedules[testutil.Field(t, job, "metadata", "name").(string)] = testutil.Field(t, job, "spec", "schedule")
		}
	}
	minutes := int(report.Interval / time.Minute)
	assert.Equal(t, fmt.Sprintf("*/%d * * * *", minutes), schedules["mitstack-node-report"], "the node report's schedule")
	assert.Equal(t, fmt.Sprintf("%d-59/%d * * * *", minutes-2, minutes), schedules["mitstack-mesh-probe"],
		"the outside probe's schedule, two minutes before each report")
}

func locationOf(address string) string {
	for loc, a := range controlplane.GatewayAddresses {
		if a == address {
			return loc
		}
	}
	return ""
}

func TestPlane_UpgradeWaitsOnAReplacementNoReportReadsServingAndNeitherReplacesTheNextNorServesTheRelease(t *testing.T) {
	h := builtHarness(t, withReports)
	nbg1, hel1 := h.gatewayIn("nbg1").ID, h.gatewayIn("hel1").ID
	h.relabelGateways("an-earlier-list")
	h.failing = []string{controlplane.GatewayAddress}
	var served []string

	h.beginUpgrade()
	for range 105 {
		require.NoError(t, h.converge())
		if h.servesRelease() {
			served = append(served, h.now.Format(time.RFC3339))
		}
		h.now = h.now.Add(time.Minute)
		h.cloud.Advance(h.buildTakes, h.imageTakes)
	}

	assert.Empty(t, served, "the times the predicate held while fsn1's replacement was never read serving")
	assert.Equal(t, nbg1, h.gatewayIn("nbg1").ID, "the gateway in nbg1")
	assert.Equal(t, hel1, h.gatewayIn("hel1").ID, "the gateway in hel1")
	replacement := h.gatewayIn(controlplane.GatewayLocation)
	assert.Contains(t, strings.Join(h.plane.Problems(context.Background(), h.read()), "; "), fmt.Sprintf(
		"gateway %d in fsn1, built from this release's list, has not been read serving since its creation at %s, so the upgrade waits on it: the node report received at %s reads its mirror not answering",
		replacement.ID, replacement.Created.Format(time.RFC3339), h.now.Truncate(reportEvery).Format(time.RFC3339)))
}

func TestPlane_UpgradeWaitsOnAReplacementNoReportNamesAndNamesTheReportThatMissedIt(t *testing.T) {
	h, _ := builtFromAnEarlierList(t, withReports)
	h.unread = []string{controlplane.GatewayAddress}

	h.beginUpgrade()
	for range 105 {
		require.NoError(t, h.converge())
		h.now = h.now.Add(time.Minute)
		h.cloud.Advance(h.buildTakes, h.imageTakes)
	}

	replacement := h.gatewayIn(controlplane.GatewayLocation)
	assert.Contains(t, strings.Join(h.plane.Problems(context.Background(), h.read()), "; "), fmt.Sprintf(
		"gateway %d in fsn1, built from this release's list, has not been read serving since its creation at %s, so the upgrade waits on it: the node report received at %s names no gateway at %s",
		replacement.ID, replacement.Created.Format(time.RFC3339), h.now.Truncate(reportEvery).Format(time.RFC3339), controlplane.GatewayAddress))
}

func (h *harness) deletedGateways(from int) []string {
	return slices.DeleteFunc(slices.Clone(h.events[from:]), func(e string) bool { return !strings.HasPrefix(e, "deleted gateway") })
}

func TestPlane_UpgradeDeletesNoGatewayWhileASecondEarlierListGatewayDoesNotServeAndNamesIt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		down    func(h *harness)
		reading string
	}{
		{"read not serving", func(h *harness) { h.failing = append(h.failing, controlplane.GatewayAddresses["hel1"]) }, "read not serving at"},
		{"with no reading", func(h *harness) { h.unread = []string{controlplane.GatewayAddresses["hel1"]} }, "has no reading"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, gateways := builtFromAnEarlierList(t, withReports)
			h.failing = []string{controlplane.GatewayAddresses["nbg1"]}
			tc.down(h)
			installEvents := len(h.events)

			h.beginUpgrade()
			h.convergeEvery(time.Minute, 30)

			assert.Equal(t, gateways, controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID), "the gateways")
			assert.Empty(t, h.deletedGateways(installEvents), "gateways deleted")
			assert.Contains(t, strings.Join(h.events[installEvents:], "\n"), fmt.Sprintf("%q %s", fmt.Sprintf("gateway %d in hel1", h.gatewayIn("hel1").ID), tc.reading),
				"the refusal names the second gateway that does not serve")
			assert.Contains(t, strings.Join(h.events[installEvents:], "\n"), "refused:redundancy-below-minimum")
		})
	}
}

func TestPlane_UpgradeReplacesTheEarlierListGatewayThatDoesNotServeBeforeAnyThatServes(t *testing.T) {
	for _, tc := range []struct {
		down   string
		unread bool
	}{{"hel1", false}, {"fsn1", false}, {"fsn1", true}} {
		down := tc.down
		t.Run(fmt.Sprintf("the gateway in %s never served, unread %t", down, tc.unread), func(t *testing.T) {
			h := builtHarness(t, withReports)
			old := map[string]int64{}
			for _, loc := range controlplane.Locations {
				old[loc] = h.gatewayIn(loc).ID
			}
			h.relabelGateways("an-earlier-list")
			h.failing = []string{controlplane.GatewayAddresses[down]}
			if tc.unread {
				h.failing, h.unread = nil, h.failing
			}
			installEvents := len(h.events)

			h.upgrade(func() {
				if len(h.deletedGateways(installEvents)) > 0 {
					h.failing, h.unread = nil, nil
				}
			})

			deleted := h.deletedGateways(installEvents)
			require.Len(t, deleted, len(controlplane.Locations), "gateways deleted")
			assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in %s, built from an earlier list", old[down], down)),
				"the first deletion: %s", deleted[0])
			for _, loc := range controlplane.Locations {
				if loc != down {
					assert.Contains(t, deleted[0], fmt.Sprintf("%q read serving at", fmt.Sprintf("gateway %d in %s", old[loc], loc)),
						"the first deletion names the gateway in %s it read serving", loc)
				}
			}
		})
	}
}

func TestPlane_UpgradeDeletesAGatewayOnlyOnReadingsReceivedAfterItsReplacementBegan(t *testing.T) {
	h, _ := builtFromAnEarlierList(t, withReports)
	installEvents := len(h.events)

	h.upgrade(func() {})

	deleted := h.deletedGateways(installEvents)
	require.Len(t, deleted, len(controlplane.Locations), "gateways deleted")
	for _, e := range deleted {
		since := stampsAfter(t, e, "judged by readings since ")
		require.Len(t, since, 1, "the deletion %q names when its replacement began", e)
		read := stampsAfter(t, e, " read serving at ")
		require.Len(t, read, len(controlplane.Locations)-1, "the deletion %q names each other gateway's reading", e)
		for _, at := range read {
			assert.False(t, at.Before(since[0]), "the deletion %q rests on a reading at %s, before its replacement began at %s", e, at, since[0])
		}
		received := stampsAfter(t, e, "the node report received at ")
		require.Len(t, received, len(controlplane.Locations)-1, "the deletion %q names the node report each reading came from", e)
		for _, at := range received {
			assert.True(t, at.After(since[0]), "the deletion %q rests on a report received at %s, by its replacement's start at %s", e, at, since[0])
		}
	}
}

func TestPlane_UpgradeBeginsAGatewaysReplacementAgainWhenAnEarlierOneBeganForAnotherList(t *testing.T) {
	h, _ := builtFromAnEarlierList(t, withReports)
	abandoned := h.now.Add(-6 * time.Hour)
	for _, gw := range h.byRole(controlplane.RoleGateway) {
		require.NoError(t, h.cloud.SetServerLabels(context.Background(), gw.ID, controlplane.BeginRemoval(gw, abandoned, "an-abandoned-list")))
	}
	started, installEvents := h.now, len(h.events)

	h.upgrade(func() {})

	deleted := h.deletedGateways(installEvents)
	require.Len(t, deleted, len(controlplane.Locations), "gateways deleted")
	for _, e := range deleted {
		since := stampsAfter(t, e, "judged by readings since ")
		require.Len(t, since, 1, "the deletion %q names when its replacement began", e)
		assert.False(t, since[0].Before(started), "the deletion %q is judged since %s, which an abandoned replacement for another list began", e, since[0])
	}
}

func stampsAfter(t *testing.T, event, marker string) []time.Time {
	t.Helper()
	var out []time.Time
	for _, part := range strings.Split(event, marker)[1:] {
		at, err := time.Parse(time.RFC3339, part[:len("2006-01-02T15:04:05Z")])
		require.NoError(t, err, "the time after %q in %q", marker, event)
		out = append(out, at)
	}
	return out
}

func TestPlane_MovesTheDefaultRouteOnlyToAGatewayAReportReadsServing(t *testing.T) {
	h := builtHarness(t, withReports)
	h.failing = []string{controlplane.GatewayAddress}
	h.unread = []string{controlplane.GatewayAddresses["nbg1"]}
	h.now = h.now.Add(reportEvery)

	require.NoError(t, h.ensure())

	assert.Equal(t, []controlplane.Route{{Destination: "0.0.0.0/0", Gateway: controlplane.GatewayAddresses["hel1"]}}, h.network().Routes,
		"the network's routes, with the gateway in nbg1 unread")
}

func TestPlane_APinBumpReplacesNoGatewayWithoutAnUpgrade(t *testing.T) {
	for _, plane := range planesInOneAndThreeLocations {
		t.Run(plane.name, func(t *testing.T) {
			h, gateways := builtFromAnEarlierList(t, plane.option)

			h.convergeEvery(time.Minute, 20)

			assert.Equal(t, gateways, controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID), "the gateways")
			assert.Empty(t, h.plane.Problems(context.Background(), h.read()), "problems")
		})
	}
}

// planesInOneAndThreeLocations are a plane in three locations and one in one location, each sending node reports.
var planesInOneAndThreeLocations = []struct {
	name   string
	option func(*harness)
}{
	{"a plane in three locations", withReports},
	{"a plane in one location", oneLocation},
}

func TestPlane_AnUpgradeWithNoGatewayToReplaceChangesNothingThoughNoReportNamesAGateway(t *testing.T) {
	h := builtHarness(t)
	h.plane.ReadGateway = func(context.Context, string, time.Time) (controlplane.GatewayReading, error) {
		return controlplane.GatewayReading{Detail: "the newest node report names no gateway"}, nil
	}
	h.plane.Upgrading = true
	before := h.cloud.Writes()

	require.NoError(t, h.converge())

	assert.Equal(t, before, h.cloud.Writes(), "what the upgrade changed")
	assert.Empty(t, h.plane.Problems(context.Background(), h.read()), "problems")
}

func (h *harness) servesRelease() bool {
	h.t.Helper()
	ok, err := h.plane.GatewaysServeRelease(context.Background(), h.read())
	require.NoError(h.t, err)
	return ok
}

func (h *harness) awaitsRelease() bool {
	h.t.Helper()
	ok, err := h.plane.GatewaysAwaitRelease(h.read())
	require.NoError(h.t, err)
	return ok
}

func TestPlane_GatewaysAwaitTheReleaseWhileAGatewayOfAnEarlierListStandsAndServeItOnlyOnceEveryLocationsGatewayOfItsListServes(t *testing.T) {
	for _, tc := range []struct {
		name           string
		arrange        func(*harness)
		awaits, serves bool
	}{
		{"every location's gateway is built from this release's list and serves", (*harness).built, false, true},
		{"every location's gateway is built from this release's list and the one in fsn1 fails its probe", func(h *harness) {
			h.built()
			h.failing = []string{controlplane.GatewayAddress}
		}, false, false},
		{"the gateway in hel1 is built from an earlier list", func(h *harness) {
			h.built()
			hel1 := h.gatewayIn("hel1")
			labels := maps.Clone(hel1.Labels)
			labels[controlplane.KeyGatewayList] = "an-earlier-list"
			require.NoError(h.t, h.cloud.SetServerLabels(context.Background(), hel1.ID, labels))
		}, true, false},
		{"the gateway in hel1 is lost and the others are built from this release's list", func(h *harness) {
			h.built()
			require.NoError(h.t, h.cloud.DeleteServer(context.Background(), h.gatewayIn("hel1").ID))
		}, false, false},
		{"the cluster has no network", func(*harness) {}, true, false},
		{"the cluster was built with one gateway", singleGateway, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, withReports)
			tc.arrange(h)

			assert.Equal(t, tc.awaits, h.awaitsRelease(), "whether the gateways await the release")
			assert.Equal(t, tc.serves, h.servesRelease(), "whether they serve it")
		})
	}
}

func gatewayLabel(gw controlplane.Server) string {
	return fmt.Sprintf("gateway %d in %s from %s, %s", gw.ID, gw.Location, gw.Labels[controlplane.KeyGatewayList], gw.Status)
}

func TestPlane_RefusesToRebuildALostGatewayWithoutTheGatewayCA(t *testing.T) {
	h := builtHarness(t)
	require.NoError(t, h.cloud.DeleteServer(context.Background(), h.gatewayIn("hel1").ID))
	h.lostCA, h.plane.GatewayCA = true, nil
	writes := h.cloud.Writes()

	assert.Equal(t, "gateway-ca-unknown", refusalClass(t, h.ensure()))
	assert.Equal(t, writes, h.cloud.Writes(), "writes on a refused call")
}

// singleGateway leaves the cluster as a release before per-zone gateways built it: one gateway, in fsn1, with no list
// label, and no CA the block keeps.
func singleGateway(h *harness) {
	h.built()
	for _, loc := range controlplane.Locations[1:] {
		require.NoError(h.t, h.cloud.DeleteServer(context.Background(), h.gatewayIn(loc).ID))
	}
	h.relabelGateways("")
	h.lostCA, h.plane.GatewayCA = true, nil
}

func TestPlane_KeepsAClusterBuiltWithOneGatewayAndReadsItUnhealthyWithItsRemedy(t *testing.T) {
	h := newHarness(t, withReports)
	singleGateway(h)
	writes := h.cloud.Writes()

	require.NoError(t, h.converge())

	assert.Equal(t, writes, h.cloud.Writes(), "writes to a cluster built with one gateway")
	assert.Empty(t, h.plane.Problems(context.Background(), h.read()), "problems")
	cause, detail := h.unhealthy()
	assert.Equal(t, controlplane.CauseSingleGateway, cause)
	assert.True(t, strings.HasSuffix(cause, "; rebuild the cluster"), "the cause names its remedy: %s", cause)
	assert.Contains(t, detail, "carries no "+controlplane.KeyGatewayList+" label")
}

func TestPlane_RefusesTheUpgradeOfAClusterBuiltWithOneGateway(t *testing.T) {
	h := newHarness(t, withReports)
	singleGateway(h)
	writes := h.cloud.Writes()
	h.plane.Upgrading = true

	assert.Equal(t, "gateway-predates-zones", refusalClass(t, h.ensure()))
	assert.Equal(t, writes, h.cloud.Writes(), "writes on a refused upgrade")
}

func TestBuilder_TheOutsideProbeReadsEachGatewaysMirrorUnderTheGatewayCAAndTheReportATLSConnectionToLetsEncrypt(t *testing.T) {
	h := installedOnce(t)

	manifests := inlineManifests(t, builderConfiguration(t, h))

	env := map[string]map[string]string{}
	for _, job := range testutil.Kind(manifests["mitstack-node-report"], "CronJob") {
		env[testutil.Field(t, job, "metadata", "name").(string)] = testutil.ContainerEnv(t,
			testutil.Field(t, job, "spec", "jobTemplate", "spec", "template", "spec", "containers", "0"))
	}
	var gateways []string
	for _, loc := range controlplane.Locations {
		gateways = append(gateways, controlplane.GatewayAddresses[loc])
	}
	probe, report := env["mitstack-mesh-probe"], env["mitstack-node-report"]
	assert.Equal(t, strings.Join(gateways, " "), probe["GATEWAYS"], "each gateway's mirror the outside probe reads")
	assert.Equal(t, strings.Join(gateways, " "), report["GATEWAYS"], "each gateway the report names a reading of")
	assert.Equal(t, string(h.installed[0].GatewayCA), probe["GATEWAY_CA"], "the CA the outside probe trusts for the mirrors")
	assert.NotContains(t, probe["GATEWAY_CA"], "PRIVATE KEY", "the outside probe carries the CA's certificate alone")
	assert.Equal(t, "https://acme-v02.api.letsencrypt.org/directory", report["EGRESS_URL"], "the TLS connection the report opens")
}

func TestBuilder_TheOutsideProbeOfAPlaneInOneLocationReadsEachStandbyAddressUnderTheGatewayAddressItsCertificateNames(t *testing.T) {
	h := installedOnce(t, oneLocation)

	manifests := inlineManifests(t, builderConfiguration(t, h))

	want := controlplane.GatewayAddress
	for _, standby := range controlplane.GatewayStandbys {
		want += " " + standby + "@" + controlplane.GatewayAddress
	}
	probing := 0
	for _, job := range testutil.Kind(manifests["mitstack-node-report"], "CronJob") {
		env := testutil.ContainerEnv(t, testutil.Field(t, job, "spec", "jobTemplate", "spec", "template", "spec", "containers", "0"))
		if gateways, ok := env["GATEWAYS"]; ok {
			probing++
			assert.Equal(t, want, gateways, "the gateways %s reads", testutil.Field(t, job, "metadata", "name"))
		}
	}
	assert.Positive(t, probing, "the CronJobs that read the gateways")
}

// upgradeToFailingReplacement starts an upgrade whose first replacement no report reads serving, and drives the plane
// until that replacement runs at its address, past the minutes fsn1 waits on a node report without a gateway.
func upgradeToFailingReplacement(h *harness) controlplane.Server {
	h.t.Helper()
	h.built()
	h.relabelGateways("an-earlier-list")
	h.failing = []string{controlplane.GatewayAddress}
	h.beginUpgrade()
	for range 30 {
		require.NoError(h.t, h.converge())
		for _, gw := range controlplane.ServersIn(h.byRole(controlplane.RoleGateway), controlplane.GatewayLocation) {
			if gw.Labels[controlplane.KeyGatewayList] != "an-earlier-list" && gw.Status == controlplane.ServerRunning {
				return gw
			}
		}
		h.now = h.now.Add(time.Minute)
		h.cloud.Advance(h.buildTakes, h.imageTakes)
	}
	h.t.Fatal("the replacement in fsn1 never ran")
	return controlplane.Server{}
}

func TestPlane_NamesAReplacementRunningPastItsDeadlineUnhealthyAndKeepsWaitingWithoutDeletingAGateway(t *testing.T) {
	h := newHarness(t, withReports)
	replacement := upgradeToFailingReplacement(h)
	others := []int64{h.gatewayIn("nbg1").ID, h.gatewayIn("hel1").ID}
	deadline := replacement.Created.Add(gateway.Deadline)
	h.now = deadline.Add(-reportEvery)
	require.NoError(t, h.converge(), "a reading before the deadline")
	h.now = deadline.Add(time.Minute)

	require.NoError(t, h.converge())

	cause, detail := h.unhealthy()
	missed := fmt.Sprintf("gateway %d in fsn1 runs past its deadline at %s, %s after its creation, and the newest node report since its creation does not read it serving",
		replacement.ID, deadline.UTC().Format(time.RFC3339), gateway.Deadline)
	assert.Equal(t, controlplane.CauseGatewayOverdue, cause)
	assert.Contains(t, detail, missed)
	assert.Contains(t, strings.Join(h.plane.Problems(context.Background(), h.read()), "; "), missed, "the step still waits and names the deadline")
	assert.Equal(t, others, []int64{h.gatewayIn("nbg1").ID, h.gatewayIn("hel1").ID}, "the gateways the upgrade has yet to replace")
	assert.Equal(t, replacement.ID, h.gatewayIn(controlplane.GatewayLocation).ID, "the replacement past its deadline")

	h.failing = nil
	for range 2 {
		h.now = h.now.Add(reportEvery)
		require.NoError(t, h.converge())
	}

	assert.NotContains(t, controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID), others[0],
		"a replacement read serving after its deadline lets the upgrade move on, once a report from after nbg1's replacement began reads it")
	cause, _ = h.unhealthy()
	assert.Empty(t, cause)
}

func TestPlane_NamesNoDeadlineForAReplacementThatHasNotReachedIt(t *testing.T) {
	h := newHarness(t, withReports)
	replacement := upgradeToFailingReplacement(h)
	h.now = replacement.Created.Add(gateway.Deadline - time.Minute)

	require.NoError(t, h.converge())

	cause, detail := h.unhealthy()
	assert.Empty(t, cause, detail)
	problems := strings.Join(h.plane.Problems(context.Background(), h.read()), "; ")
	assert.Contains(t, problems, fmt.Sprintf("gateway %d in fsn1, built from this release's list, has not been read serving", replacement.ID))
	assert.NotContains(t, problems, "deadline")
}

// gatewayFailures are the two ways a gateway built from this release's list fails, each with the cause it reads.
var gatewayFailures = []struct {
	name, cause string
	fail        func(h *harness, gw controlplane.Server)
}{
	{"running past its deadline without serving", controlplane.CauseGatewayOverdue, func(h *harness, gw controlplane.Server) {
		h.failing = append(h.failing, controlplane.GatewayAddresses[gw.Location])
		h.now = gw.Created.Add(gateway.Deadline)
		require.NoError(h.t, h.converge(), "the first reading not serving")
		h.now = h.now.Add(reportEvery)
	}},
	{"down after its one power-on", controlplane.CauseGatewayDown, func(h *harness, gw controlplane.Server) {
		h.cloud.StopServer(gw.ID)
		require.NoError(h.t, h.converge())
		h.cloud.StopServer(gw.ID)
	}},
}

func (h *harness) gatewayIDs() []int64 {
	return controlplane.IDs(h.byRole(controlplane.RoleGateway), controlplane.ServerID)
}

func (h *harness) runsInPlaceOf(failed controlplane.Server) bool {
	gateways := controlplane.ServersIn(h.byRole(controlplane.RoleGateway), failed.Location)
	return len(gateways) == 1 && gateways[0].ID != failed.ID && gateways[0].Status == controlplane.ServerRunning &&
		gateways[0].PrivateIPs[h.network().ID] == controlplane.GatewayAddresses[failed.Location]
}

func (h *harness) servesInPlaceOf(failed controlplane.Server) bool {
	h.t.Helper()
	if !h.runsInPlaceOf(failed) {
		return false
	}
	r, err := h.plane.ReadGateway(context.Background(), controlplane.GatewayAddresses[failed.Location], h.gatewayIn(failed.Location).Created)
	require.NoError(h.t, err)
	return r.Serving
}

func TestPlane_ReplacesAFailedGatewayOfThisReleasesListAtItsAddressFromTheSameListOnceAFreshReportReadsTheOthersServing(t *testing.T) {
	for _, tc := range gatewayFailures {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, withReports)
			failed := h.gatewayIn(controlplane.GatewayLocation)
			nbg1, from := h.gatewayIn("nbg1"), len(h.events)

			tc.fail(h, failed)
			var routesOnceGone []controlplane.Route
			require.NoError(t, h.advance(2*time.Hour, func() bool {
				if routesOnceGone == nil && !slices.Contains(h.gatewayIDs(), failed.ID) {
					routesOnceGone, h.failing = h.network().Routes, nil
				}
				return h.servesInPlaceOf(failed)
			}))

			successor := h.gatewayIn(controlplane.GatewayLocation)
			assert.Equal(t, failed.Labels[controlplane.KeyGatewayList], successor.Labels[controlplane.KeyGatewayList], "the successor's list")
			assert.Equal(t, strconv.FormatInt(failed.ID, 10), successor.Labels[controlplane.KeyGatewayReplaces], "the gateway the successor replaced")
			assert.Equal(t, []controlplane.Route{{Destination: "0.0.0.0/0", Gateway: controlplane.GatewayAddresses["nbg1"]}}, routesOnceGone,
				"the network's routes once the failed gateway is gone")
			assert.Contains(t, h.events[from:], fmt.Sprintf("routed the network's default route via gateway %d in nbg1 at %s, since the gateway at %s does not serve",
				nbg1.ID, controlplane.GatewayAddresses["nbg1"], controlplane.GatewayAddress))
			deleted := h.deletedGateways(from)
			require.Len(t, deleted, 1, "gateways deleted")
			assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, which ", failed.ID)), "the deletion: %s", deleted[0])
			since := stampsAfter(t, deleted[0], "judged by readings since ")
			require.Len(t, since, 1, "the deletion %q names when its replacement began", deleted[0])
			read := stampsAfter(t, deleted[0], " read serving at ")
			require.Len(t, read, len(controlplane.Locations)-1, "the deletion %q names each other gateway's reading", deleted[0])
			for _, at := range read {
				assert.False(t, at.Before(since[0]), "the deletion %q rests on a reading at %s, before its replacement began at %s", deleted[0], at, since[0])
			}
			assert.NotContains(t, h.network().Labels, controlplane.KeyGatewayFailed+controlplane.GatewayLocation, "the network's labels once the successor stands")
			assert.Empty(t, h.plane.Problems(context.Background(), h.read()), "problems")
		})
	}
}

func TestPlane_RefusesToReplaceAGatewayWhoseLocationCanOrderNoSuccessorBeforeItDeletesIt(t *testing.T) {
	upgrade := func(h *harness) {
		h.relabelGateways("an-earlier-list")
		h.beginUpgrade()
	}
	fail := func(h *harness) { gatewayFailures[0].fail(h, h.gatewayIn(controlplane.GatewayLocation)) }
	for _, tc := range []struct {
		name  string
		plane func(h *harness)
		begin func(h *harness)
	}{
		{"an upgrade's gateway of an earlier list", withReports, upgrade},
		{"a gateway that failed", withReports, fail},
		{"an upgrade's only gateway of a plane in one location", oneLocation, upgrade},
		{"the failed only gateway of a plane in one location", oneLocation, fail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, tc.plane)
			gateways, from := h.gatewayIDs(), len(h.events)
			h.cloud.SoldOut = controlplane.GatewayServerTypes
			tc.begin(h)

			var err error
			for range 30 {
				if err = h.converge(); err != nil {
					break
				}
				h.now = h.now.Add(time.Minute)
			}

			assert.Equal(t, "server-unavailable", refusalClass(t, err))
			assert.ErrorContains(t, err, controlplane.GatewayLocation, "the refusal names the location")
			assert.Equal(t, gateways, h.gatewayIDs(), "the gateways")
			assert.Empty(t, h.deletedGateways(from), "gateways deleted")
		})
	}
}

func (h *harness) requireRouteOnARunningGateway() {
	h.t.Helper()
	network := h.network()
	require.Len(h.t, network.Routes, 1, "the network's routes")
	gateways := controlplane.ServersIn(h.byRole(controlplane.RoleGateway), locationOf(network.Routes[0].Gateway))
	require.Len(h.t, gateways, 1, "gateways at %s, where the route goes", network.Routes[0].Gateway)
	require.Equal(h.t, controlplane.ServerRunning, gateways[0].Status, "the gateway the route goes to")
}

func TestPlane_AnUpgradeReplacesItsReplacementPastItsDeadlineWithoutServingFromTheSameListAndMovesOn(t *testing.T) {
	h := newHarness(t, withReports)
	failed := upgradeToFailingReplacement(h)
	earlier := []int64{h.gatewayIn("nbg1").ID, h.gatewayIn("hel1").ID}
	h.now = failed.Created.Add(gateway.Deadline)
	from := len(h.events)

	h.upgrade(func() {
		if !slices.Contains(h.gatewayIDs(), failed.ID) {
			h.failing = nil
		}
		h.requireRouteOnARunningGateway()
	})

	deleted := h.deletedGateways(from)
	require.Len(t, deleted, len(controlplane.Locations), "gateways deleted")
	assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, which runs past its deadline at ", failed.ID)),
		"the first deletion: %s", deleted[0])
	assert.Equal(t, strconv.FormatInt(failed.ID, 10), h.gatewayIn(controlplane.GatewayLocation).Labels[controlplane.KeyGatewayReplaces], "the gateway fsn1's successor replaced")
	for _, loc := range controlplane.Locations {
		assert.Equal(t, failed.Labels[controlplane.KeyGatewayList], h.gatewayIn(loc).Labels[controlplane.KeyGatewayList], "the list of the gateway in %s", loc)
	}
	assert.NotContains(t, h.gatewayIDs(), earlier[0], "the gateway in nbg1 the upgrade moved on to")
	assert.NotContains(t, h.gatewayIDs(), earlier[1], "the gateway in hel1 the upgrade moved on to")
	assert.NotContains(t, h.network().Labels, controlplane.KeyGatewayUpgrade, "the network's labels once the upgrade is done")
}

func TestPlane_ReplacesNoFailedGatewayWhileASecondGatewayDoesNotServeAndNamesIt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		down    func(h *harness)
		reading string
	}{
		{"read not serving", func(h *harness) { h.failing = append(h.failing, controlplane.GatewayAddresses["hel1"]) }, "read not serving at"},
		{"with no reading", func(h *harness) { h.unread = []string{controlplane.GatewayAddresses["hel1"]} }, "has no reading"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, withReports)
			gateways, from := h.gatewayIDs(), len(h.events)
			gatewayFailures[0].fail(h, h.gatewayIn(controlplane.GatewayLocation))
			tc.down(h)

			h.convergeEvery(time.Minute, 30)

			assert.Equal(t, gateways, h.gatewayIDs(), "the gateways")
			assert.Empty(t, h.deletedGateways(from), "gateways deleted")
			events := strings.Join(h.events[from:], "\n")
			assert.Contains(t, events, fmt.Sprintf("%q %s", fmt.Sprintf("gateway %d in hel1", h.gatewayIn("hel1").ID), tc.reading),
				"the refusal names the second gateway that does not serve")
			assert.Contains(t, events, "refused:redundancy-below-minimum")
		})
	}
}

func TestPlane_DeletesNoGatewayAndMovesNoRouteWhileNoNodeReportReadsTheGatewaysPastTheirDeadline(t *testing.T) {
	noReport := func(h *harness) {
		h.plane.ReadReport = func(context.Context, time.Time) (*report.Read, error) { return nil, nil }
		h.plane.ReadGateway = func(_ context.Context, _ string, since time.Time) (controlplane.GatewayReading, error) {
			return controlplane.GatewayReading{Detail: "no node report was received since " + since.Format(time.RFC3339)}, nil
		}
	}
	for _, tc := range []optionCase{
		{"with no node report at all", []func(*harness){noReport}},
		{"from a block that reads no node report", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, tc.opts...)
			gateways, routes, from := h.gatewayIDs(), h.network().Routes, len(h.events)
			require.NotEmpty(t, routes, "the route the cluster was built with")
			for _, gw := range h.byRole(controlplane.RoleGateway) {
				if deadline := gw.Created.Add(gateway.Deadline); deadline.After(h.now) {
					h.now = deadline
				}
			}

			h.convergeEvery(time.Minute, 30)

			assert.Equal(t, gateways, h.gatewayIDs(), "the gateways")
			assert.Empty(t, h.deletedGateways(from), "gateways deleted")
			assert.Equal(t, routes, h.network().Routes, "the route, which moves to no gateway without a reading")
			note := h.unjudged()
			for _, loc := range controlplane.Locations {
				gw := h.gatewayIn(loc)
				assert.Contains(t, note, fmt.Sprintf("gateway %d in %s", gw.ID, loc), "the note names the gateway in %s", loc)
				_, began := controlplane.RemovalBegan(gw, gw.Labels[controlplane.KeyGatewayList])
				assert.False(t, began, "a replacement of the gateway in %s begun without a reading", loc)
			}
		})
	}
}

func TestPlane_LeavesASuccessorThatFailsFromTheSameListInPlaceAndReadsUnhealthyNamingBothGateways(t *testing.T) {
	h := builtHarness(t, withReports)
	failed := h.gatewayIn(controlplane.GatewayLocation)
	gatewayFailures[0].fail(h, failed)
	require.NoError(t, h.advance(2*time.Hour, func() bool { return h.runsInPlaceOf(failed) }))
	successor, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)

	h.now = successor.Created.Add(gateway.Deadline)
	h.convergeEvery(reportEvery, 3)

	assert.Equal(t, successor.ID, h.gatewayIn(controlplane.GatewayLocation).ID, "the successor that failed from the same list")
	assert.Empty(t, h.deletedGateways(from), "gateways deleted")
	cause, detail := h.unhealthy()
	assert.Equal(t, controlplane.CauseGatewayFailedAgain, cause)
	assert.Contains(t, detail, fmt.Sprintf("gateway %d in fsn1 runs past its deadline at ", successor.ID))
	assert.Contains(t, detail, fmt.Sprintf("gateway %d", failed.ID), "the detail names the gateway the successor replaced")
}

func TestPlane_ReplacesAFailedGatewayOfThisReleaseBuiltWhileAnIngressLoadBalancerWasMissingAndNamesItUntilThen(t *testing.T) {
	for _, tc := range gatewayFailures {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, withReports)
			mark, err := h.plane.OneIngressMark()
			require.NoError(t, err)
			h.relabelGateways(mark)
			failed := h.gatewayIn(controlplane.GatewayLocation)
			tc.fail(h, failed)
			require.NoError(t, h.converge())

			cause, detail, err := h.plane.Unhealthy(context.Background(), h.read())
			replaced := h.advance(2*time.Hour, func() bool {
				if !slices.Contains(h.gatewayIDs(), failed.ID) {
					h.failing = nil
				}
				return h.servesInPlaceOf(failed)
			})

			require.NoError(t, err)
			assert.Equal(t, tc.cause, cause, "the cause while the failed gateway stands")
			assert.Contains(t, detail, fmt.Sprintf("gateway %d in fsn1", failed.ID))
			assert.Contains(t, detail, "the block began replacing it at ")
			assert.NoError(t, replaced, "the replacement of the failed gateway")
		})
	}
}

func TestPlane_KeepsAGatewayAReportReadsServingJustAfterItsDeadlineAndEndsItsReplacement(t *testing.T) {
	for name, knows := range map[string]string{"one that knows every load balancer": ".each-lb", "one built while a load balancer was missing": ""} {
		t.Run(name, func(t *testing.T) {
			h := builtHarness(t, withReports)
			mark, err := h.plane.OneIngressMark()
			require.NoError(t, err)
			h.relabelGateways(mark + knows)
			gw := h.gatewayIn(controlplane.GatewayLocation)
			gatewayFailures[0].fail(h, gw)
			require.NoError(t, h.converge())
			require.NotEmpty(t, h.gatewayIn(controlplane.GatewayLocation).Labels[controlplane.KeyRemovalBegan], "the replacement begun on the call past the deadline")
			from := len(h.events)

			h.failing = nil
			for range 3 {
				h.now = h.now.Add(reportEvery)
				require.NoError(t, h.converge())
			}

			kept := h.gatewayIn(controlplane.GatewayLocation)
			assert.Equal(t, gw.ID, kept.ID, "the gateway read serving after its deadline")
			assert.Empty(t, h.deletedGateways(from), "gateways deleted")
			assert.NotContains(t, kept.Labels, controlplane.KeyRemovalBegan, "a replacement still under way on a gateway that serves")
			cause, detail := h.unhealthy()
			assert.Empty(t, cause, detail)
		})
	}
}

func TestPlane_DeletesAFailedGatewayOnTheCallAfterHetznerRefusedItsDeleteWithNoSecondRouteMove(t *testing.T) {
	h := builtHarness(t, withReports)
	failed := h.gatewayIn(controlplane.GatewayLocation)
	gatewayFailures[0].fail(h, failed)
	require.NoError(t, h.converge())
	h.now = h.now.Add(reportEvery)
	h.cloud.FailDelete = errors.New("server error (server_error)")
	routed := func() int {
		return len(slices.DeleteFunc(slices.Clone(h.events), func(e string) bool { return !strings.HasPrefix(e, "routed the network's default route") }))
	}
	err := h.ensure()
	require.Error(t, err)
	assert.Contains(t, err.Error(), fmt.Sprintf("deleting the gateway %d in fsn1", failed.ID))
	require.Contains(t, h.gatewayIDs(), failed.ID, "the gateway whose delete Hetzner refused")
	moves := routed()

	require.NoError(t, h.ensure())

	assert.NotContains(t, h.gatewayIDs(), failed.ID, "the failed gateway on the next call")
	assert.Equal(t, moves, routed(), "route moves on the next call")
	assert.Equal(t, []controlplane.Route{{Destination: "0.0.0.0/0", Gateway: controlplane.GatewayAddresses["nbg1"]}}, h.network().Routes, "the network's routes")
}

func TestPlane_ReadsAFailedGatewayUnhealthyNamingItAndTheReplacementUnderWay(t *testing.T) {
	for _, tc := range gatewayFailures {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, withReports)
			failed := h.gatewayIn(controlplane.GatewayLocation)
			tc.fail(h, failed)
			require.NoError(t, h.converge())

			cause, detail := h.unhealthy()

			began, ok := controlplane.RemovalBegan(h.gatewayIn(controlplane.GatewayLocation), failed.Labels[controlplane.KeyGatewayList])
			require.True(t, ok, "the replacement under way")
			assert.Equal(t, tc.cause, cause)
			assert.Contains(t, cause, "the block replaces it from the same list", "the cause names the plane's own replacement")
			assert.Contains(t, detail, fmt.Sprintf("gateway %d in fsn1", failed.ID))
			assert.Contains(t, detail, "the block began replacing it at "+began.Format(time.RFC3339))
		})
	}
}

func TestPlane_LeavesAGatewayOfAnEarlierListDownAfterItsPowerOnToAnUpgradeAndNamesThatRemedy(t *testing.T) {
	h, _ := builtFromAnEarlierList(t, withReports)
	gw, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)
	gatewayFailures[1].fail(h, gw)

	h.convergeEvery(time.Minute, 30)

	assert.Equal(t, gw.ID, h.gatewayIn(controlplane.GatewayLocation).ID, "the gateway built from an earlier list")
	assert.Empty(t, h.deletedGateways(from), "gateways deleted")
	cause, _ := h.unhealthy()
	assert.Equal(t, controlplane.CauseEarlierGatewayDown, cause)
	assert.True(t, strings.HasSuffix(cause, "replace it with an upgrade"), "the cause names its remedy: %s", cause)
}

func TestPlane_ReadsACachedGatewayListWithoutCopyingTheComponentManifests(t *testing.T) {
	const calls = 5
	set := components.Default()
	manifestBytes := 0
	for _, m := range slices.Concat(set.Served, set.Inline) {
		manifestBytes += len(m.Bytes)
	}
	// A hit allocates its key and the parsed extra images, a few kilobytes at most, far under a hundredth of one copy.
	bound := uint64(manifestBytes / 100)
	cases := []struct {
		name  string
		plane controlplane.Plane
	}{
		{"a plane hosting nothing", controlplane.Plane{}},
		{"a plane hosting the platform", controlplane.Plane{Hosting: &controlplane.Hosting{}}},
		{"a plane with runners", controlplane.Plane{Runners: runnerInputs()}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.plane.GatewayListDigest()
			require.NoError(t, err, "the call that fills the cache")

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range calls {
				_, err = tc.plane.GatewayListDigest()
			}
			runtime.ReadMemStats(&after)

			require.NoError(t, err)
			perCall := (after.TotalAlloc - before.TotalAlloc) / calls
			assert.Less(t, perCall, bound,
				"a cached GatewayListDigest() allocates %d bytes a call; want under %d, a hundredth of the default set's %d manifest bytes",
				perCall, bound, manifestBytes)
		})
	}
}

// outage is what each deletion of a plane in one location's only gateway says of the outage it begins and its bound.
var outage = fmt.Sprintf("this begins an outage, since it is the plane's only gateway: the nodes pull no image and reach nothing outside the network until its successor serves, within %s of the successor's creation",
	gateway.Deadline)

// replacedGateway is a gateway an upgrade replaced, the one built in its place, and when the replacement began.
type replacedGateway struct {
	old, successor controlplane.Server
	began          time.Time
}

// replacedByUpgrade upgrades the plane from an earlier list and gives each gateway it replaced, in the order it did.
func replacedByUpgrade(h *harness) []replacedGateway {
	h.t.Helper()
	h.relabelGateways("an-earlier-list")
	var replaced []replacedGateway
	h.upgrade(func() {
		for _, loc := range h.plane.NodeLocations() {
			for _, gw := range h.gatewaysIn(loc) {
				unix, err := strconv.ParseInt(gw.Labels[controlplane.KeyRemovalBegan], 10, 64)
				if err == nil && !slices.ContainsFunc(replaced, func(r replacedGateway) bool { return r.old.ID == gw.ID }) {
					replaced = append(replaced, replacedGateway{old: gw, began: time.Unix(unix, 0).UTC()})
				}
			}
		}
	})
	for i := range replaced {
		replaced[i].successor = h.gatewayIn(replaced[i].old.Location)
	}
	return replaced
}

func TestPlane_AnUpgradeAsksForANodeReportAsEachStepThatWaitsOnOneBeginsAndTellsWhenEachGatewayGoesIsBuiltAndServes(t *testing.T) {
	for _, tc := range []struct {
		name            string
		option          func(*harness)
		zones, perZone  int
		asksAfterTheEnd bool
	}{
		{"a plane in three locations", withReports, 3, 3, true},
		{"a plane in one location, whose cluster sends no report while its only gateway is gone", oneLocation, 1, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, tc.option)
			from := len(h.events)
			h.asked = nil

			replaced := replacedByUpgrade(h)

			require.Len(t, replaced, tc.zones, "the gateways the upgrade replaced")
			require.Len(t, h.asked, tc.zones*tc.perZone, "the node reports asked for: %v", h.asked)
			var told []string
			for i, r := range replaced {
				asked := h.asked[i*tc.perZone : (i+1)*tc.perZone]
				created := r.successor.Created.Format(time.RFC3339)
				assert.Equal(t, awaitedReport{since: r.began}, asked[0], "asked for as the removal of the gateway in %s began", r.old.Location)
				if tc.asksAfterTheEnd {
					assert.Empty(t, asked[1].gateway, "the gateway asked about once %s had none", r.old.Location)
					assert.False(t, asked[1].since.Before(r.began) || asked[1].since.After(r.successor.Created), "asked once %s had no gateway, since %s", r.old.Location, asked[1].since)
				}
				assert.Equal(t, awaitedReport{r.successor.Created, controlplane.GatewayAddresses[r.old.Location]}, asked[tc.perZone-1], "asked for as the successor in %s was made", r.old.Location)
				told = append(told,
					fmt.Sprintf("began replacing gateway %d in %s, built from an earlier list, at %s; ", r.old.ID, r.old.Location, r.began.Format(time.RFC3339)),
					fmt.Sprintf("deleted gateway %d in %s, ", r.old.ID, r.old.Location),
					fmt.Sprintf("created gateway %d in %s at %s", r.successor.ID, r.successor.Location, created),
					fmt.Sprintf("gateway %d in %s, created at %s, serves: the node report received at ", r.successor.ID, r.successor.Location, created))
			}
			events := h.events[from:]
			for _, line := range told {
				at := slices.IndexFunc(events, func(e string) bool { return strings.HasPrefix(e, line) })
				require.GreaterOrEqual(t, at, 0, "no event opens with %q after the one before it: %v", line, h.events[from:])
				events = events[at+1:]
			}
		})
	}
}

func TestPlane_ASuccessorBuiltBesideItsGatewayIsAwaitedAtItsStandbyAddress(t *testing.T) {
	h, _ := staleOnlyGateway(t)
	h.asked = nil

	h.upgrade(func() {})

	assert.Equal(t, []awaitedReport{{h.gatewayIn(controlplane.GatewayLocation).Created, controlplane.GatewayStandbys[0]}}, h.asked, "the node reports asked for")
}

// requireNoGatewayKept fails on an event since from in which the guard keeps a gateway, which a plane in one location,
// with no other gateway to wait on, never writes.
func (h *harness) requireNoGatewayKept(from int) {
	h.t.Helper()
	for _, e := range h.events[from:] {
		require.NotContains(h.t, e, "keeps gateway", "an event of a plane in one location")
	}
}

func TestPlane_AnUpgradeOfAPlaneInOneLocationDeletesItsOnlyGatewayNamingTheOutageAndEndsOnceItsSuccessorServesAtTheSameAddressFromThisReleasesList(t *testing.T) {
	h := builtHarness(t, oneLocation)
	old := h.gatewayIn(controlplane.GatewayLocation)
	current, release := old.Labels[controlplane.KeyGatewayList], h.mirrored(old)
	identity, _ := h.plane.Outputs(h.read())
	h.relabelGateways("an-earlier-list")
	h.images = []report.ImageRef{earlierTools}
	from := len(h.events)

	h.upgrade(func() { h.requireNoGatewayKept(from) })

	deleted := h.deletedGateways(from)
	require.Len(t, deleted, 1, "gateways deleted")
	assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, built from an earlier list, ", old.ID)), "the deletion: %s", deleted[0])
	assert.Contains(t, deleted[0], outage, "the deletion names the outage and its bound")
	successor := h.gatewayIn(controlplane.GatewayLocation)
	assert.NotEqual(t, old.ID, successor.ID, "the gateway in fsn1 was not replaced")
	assert.Equal(t, current, successor.Labels[controlplane.KeyGatewayList], "the successor's list")
	assert.Equal(t, controlplane.GatewayAddress, successor.PrivateIPs[h.network().ID], "the successor's private address")
	assert.ElementsMatch(t, append(release, earlierTools.Image), h.mirrored(successor), "the successor mirrors the release's list and the image the newest report names")
	outputs, _ := h.plane.Outputs(h.read())
	for _, key := range []string{"enrolmentTokenSha256", "issuerBucket", "issuerUrl"} {
		assert.Equal(t, identity[key], outputs[key], "the %s output once the successor serves", key)
	}
	assert.NotContains(t, h.network().Labels, controlplane.KeyGatewayUpgrade, "the network's labels once the upgrade ends")
	assert.Empty(t, h.plane.Problems(context.Background(), h.read()), "problems")
}

func TestPlane_AnUpgradeOfAPlaneInOneLocationWhoseGatewayHetznerDeletedAfterItBeganBuildsOneSuccessorAndTakesItsMarkOff(t *testing.T) {
	h := builtHarness(t, oneLocation)
	current := h.gatewayIn(controlplane.GatewayLocation).Labels[controlplane.KeyGatewayList]
	h.relabelGateways("an-earlier-list")
	h.beginUpgrade()
	require.Contains(t, h.network().Labels, controlplane.KeyGatewayUpgrade, "the upgrade's mark")
	h.lose(controlplane.GatewayLocation)
	specs, from := len(h.cloud.ServerSpecs), len(h.events)

	h.drive("the rebuild", func() bool { return len(h.plane.Problems(context.Background(), h.read())) == 0 }, func() {})

	var created []string
	for _, spec := range h.cloud.ServerSpecs[specs:] {
		if controlplane.Role(spec.Labels[controlplane.KeyRole]) == controlplane.RoleGateway {
			created = append(created, spec.Location)
		}
	}
	assert.Equal(t, []string{controlplane.GatewayLocation}, created, "the gateways the plane created")
	assert.Empty(t, h.deletedGateways(from), "gateways the plane deleted")
	assert.Equal(t, current, h.gatewayIn(controlplane.GatewayLocation).Labels[controlplane.KeyGatewayList], "the successor's list")
	assert.NotContains(t, h.network().Labels, controlplane.KeyGatewayUpgrade, "the network's labels once the successor serves")
}

func TestPlane_KeepsTheFailedOnlyGatewayOfAPlaneInOneLocationAndRefusesBeforeAnyDeletionWhileItCouldBuildNoSuccessor(t *testing.T) {
	for _, tc := range []struct {
		name, class, names string
		arrange            func(h *harness)
	}{
		{"no node report lists the images its successor keeps", controlplane.ClassGatewayImagesUnread, "the newest node report, read at ",
			func(h *harness) { h.noImageList = true }},
		{"neither the network nor the gateway holds the enrolment and issuer labels", controlplane.ClassGatewayLabelsLost, "subscribe again",
			func(h *harness) {
				h.builtByAnEarlierRelease()
				gw := h.gatewayIn(controlplane.GatewayLocation)
				labels := maps.Clone(gw.Labels)
				delete(labels, controlplane.KeyEnrolmentSHA256)
				delete(labels, controlplane.KeyIssuerBucket)
				require.NoError(h.t, h.cloud.SetServerLabels(context.Background(), gw.ID, labels))
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, oneLocation)
			tc.arrange(h)
			failed, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)

			gatewayFailures[0].fail(h, failed)
			var err error
			for range 10 {
				if err = h.converge(); err != nil {
					break
				}
				h.now = h.now.Add(reportEvery)
			}

			assert.Equal(t, tc.class, refusalClass(t, err), "the refusal of %v", err)
			assert.ErrorContains(t, err, tc.names)
			assert.Equal(t, []int64{failed.ID}, h.gatewayIDs(), "the gateways")
			assert.Empty(t, h.deletedGateways(from), "gateways deleted")
		})
	}
}

func TestPlane_ReplacesTheFailedOnlyGatewayOfAPlaneInOneLocationOnceNamingTheOutageAndLeavesASuccessorThatFailsTooUnhealthy(t *testing.T) {
	for _, tc := range gatewayFailures {
		t.Run(tc.name, func(t *testing.T) {
			h := builtHarness(t, oneLocation)
			failed, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)

			tc.fail(h, failed)
			require.NoError(t, h.advance(2*time.Hour, func() bool {
				h.requireNoGatewayKept(from)
				if !slices.Contains(h.gatewayIDs(), failed.ID) {
					h.failing = nil
				}
				return h.servesInPlaceOf(failed)
			}))

			successor := h.gatewayIn(controlplane.GatewayLocation)
			assert.Equal(t, failed.Labels[controlplane.KeyGatewayList], successor.Labels[controlplane.KeyGatewayList], "the successor's list")
			assert.Equal(t, strconv.FormatInt(failed.ID, 10), successor.Labels[controlplane.KeyGatewayReplaces], "the gateway the successor replaced")
			deleted := h.deletedGateways(from)
			require.Len(t, deleted, 1, "gateways deleted")
			assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, which ", failed.ID)), "the deletion: %s", deleted[0])
			assert.Contains(t, deleted[0], outage, "the deletion names the outage and its bound")
			assert.NotContains(t, h.network().Labels, controlplane.KeyGatewayFailed+controlplane.GatewayLocation, "the network's labels once the successor stands")

			from = len(h.events)
			gatewayFailures[0].fail(h, successor)
			h.convergeEvery(reportEvery, 3)

			assert.Equal(t, successor.ID, h.gatewayIn(controlplane.GatewayLocation).ID, "the successor that failed from the same list")
			assert.Empty(t, h.deletedGateways(from), "gateways deleted after the successor failed")
			cause, detail := h.unhealthy()
			assert.Equal(t, controlplane.CauseGatewayFailedAgain, cause)
			assert.Contains(t, detail, fmt.Sprintf("gateway %d", failed.ID), "the detail names the gateway the successor replaced")
		})
	}
}

func TestPlane_JudgesAGatewayPastItsDeadlineFailedOnlyOnTwoReadingsInARowNotServing(t *testing.T) {
	for _, plane := range planesInOneAndThreeLocations {
		t.Run(plane.name, func(t *testing.T) {
			h := builtHarness(t, plane.option)
			gw := h.gatewayIn(controlplane.GatewayLocation)
			list := gw.Labels[controlplane.KeyGatewayList]
			h.now = gw.Created.Add(gateway.Deadline)

			for _, reading := range []struct {
				failing []string
				says    string
			}{
				{[]string{controlplane.GatewayAddress}, "one reading not serving"},
				{nil, "a reading serving"},
				{[]string{controlplane.GatewayAddress}, "a reading not serving that follows one serving"},
			} {
				h.failing = reading.failing
				require.NoError(t, h.converge())
				cause, _ := h.unhealthy()
				assert.Empty(t, cause, "the cause after %s", reading.says)
				_, began := controlplane.RemovalBegan(h.gatewayIn(controlplane.GatewayLocation), list)
				assert.False(t, began, "a replacement begun after %s", reading.says)
				h.now = h.now.Add(reportEvery)
			}

			cause, detail := h.unhealthy()
			assert.Equal(t, controlplane.CauseGatewayOverdue, cause, "the cause after a second reading in a row not serving")
			assert.Contains(t, detail, "the outside probe read it not serving twice in a row, at ")
		})
	}
}

func TestPlane_ARepeatedReadingOfAProbeThatStoppedNeverJudgesAGatewayFailed(t *testing.T) {
	for _, plane := range planesInOneAndThreeLocations {
		t.Run(plane.name, func(t *testing.T) {
			h := builtHarness(t, plane.option)
			gw, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)
			h.now = gw.Created.Add(gateway.Deadline)
			h.failing, h.probesStopAt = []string{controlplane.GatewayAddress}, h.reportReceived()

			h.convergeEvery(reportEvery, 5)

			_, began := controlplane.RemovalBegan(h.gatewayIn(controlplane.GatewayLocation), gw.Labels[controlplane.KeyGatewayList])
			assert.False(t, began, "a replacement begun on one reading that keeps coming back")
			assert.Empty(t, h.deletedGateways(from), "gateways deleted on one reading that keeps coming back")
			cause, _ := h.unhealthy()
			assert.Empty(t, cause, "the cause while the probe is stopped")
			assert.Contains(t, h.unjudged(), fmt.Sprintf("gateway %d in fsn1", gw.ID), "the note while the probe is stopped")

			h.probesStopAt = time.Time{}
			cause, _ = h.unhealthy()
			assert.Equal(t, controlplane.CauseGatewayOverdue, cause, "the cause once the probe reads it not serving again")
			assert.NotContains(t, h.unjudged(), fmt.Sprintf("gateway %d in fsn1", gw.ID), "the note once it is judged failed")
		})
	}
}

func TestPlane_JudgesARunningGatewayFailedAfterItsPowerOnOnlyOnTwoReadingsNotServing(t *testing.T) {
	for _, plane := range planesInOneAndThreeLocations {
		t.Run(plane.name, func(t *testing.T) {
			h := builtHarness(t, plane.option)
			gw := h.gatewayIn(controlplane.GatewayLocation)
			h.cloud.StopServer(gw.ID)
			require.NoError(t, h.converge(), "the power-on")
			h.failing = []string{controlplane.GatewayAddress}

			h.now = h.now.Add(reportEvery)
			require.NoError(t, h.converge())
			first, _ := h.unhealthy()
			h.now = h.now.Add(reportEvery)
			second, _ := h.unhealthy()

			assert.Empty(t, first, "the cause after one reading not serving since the power-on")
			assert.Equal(t, controlplane.CauseGatewayDown, second, "the cause after two")
		})
	}
}

func TestPlane_PowersAGatewayBackOnInEachLaterOutageOnceAReportReadItServingSinceItsLastPowerOn(t *testing.T) {
	poweredBackOn := func(h *harness) {
		h.cloud.StopServer(h.gatewayIn(controlplane.GatewayLocation).ID)
		require.NoError(h.t, h.converge(), "the first outage's power-on")
	}
	for _, tc := range []struct {
		name  string
		since time.Duration
		mark  func(h *harness)
	}{
		{"an hour after its power-on, which the kept reports still reach back to", time.Hour, poweredBackOn},
		{"a week after its power-on, which no kept report reaches back to", 7 * 24 * time.Hour, poweredBackOn},
		{"with the mark an earlier release left on it months ago", time.Hour, func(h *harness) {
			gw := h.gatewayIn(controlplane.GatewayLocation)
			labels := maps.Clone(gw.Labels)
			labels[controlplane.KeyPoweredOnAt] = strconv.FormatInt(h.now.AddDate(0, -2, 0).Unix(), 10)
			require.NoError(h.t, h.cloud.SetServerLabels(context.Background(), gw.ID, labels))
		}},
	} {
		for _, plane := range planesInOneAndThreeLocations {
			t.Run(tc.name+", in "+plane.name, func(t *testing.T) {
				h := builtHarness(t, plane.option)
				gw, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)
				tc.mark(h)
				h.now = h.now.Add(tc.since)

				h.cloud.StopServer(gw.ID)
				h.now = h.now.Add(2 * reportEvery)
				require.NoError(t, h.converge())

				assert.Empty(t, h.deletedGateways(from), "gateways deleted")
				now := h.gatewayIn(controlplane.GatewayLocation)
				assert.Equal(t, gw.ID, now.ID, "the gateway after the second outage")
				assert.Equal(t, controlplane.ServerRunning, now.Status, "the gateway after the second outage")
			})
		}
	}
}

func TestPlane_AReadingFromBeforeAGatewaysLastStartNeverCountsAgainstIt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start func(h *harness, gw controlplane.Server)
	}{
		{"off for half an hour and switched on by hand", func(h *harness, gw controlplane.Server) {
			h.cloud.StopServer(gw.ID)
			h.now = h.now.Add(6 * reportEvery)
			require.NoError(h.t, h.cloud.PowerOnServer(context.Background(), gw.ID))
			h.failing = []string{controlplane.GatewayAddress}
		}},
		{"reset by hand after one reading not serving", func(h *harness, gw controlplane.Server) {
			h.failing = []string{controlplane.GatewayAddress}
			require.NoError(h.t, h.converge())
			h.now = h.now.Add(time.Minute)
			h.cloud.ResetServer(gw.ID)
		}},
	} {
		for _, plane := range planesInOneAndThreeLocations {
			t.Run(tc.name+", in "+plane.name, func(t *testing.T) {
				h := builtHarness(t, plane.option)
				gw, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)
				h.now = gw.Created.Add(gateway.Deadline)
				tc.start(h, gw)

				h.now = h.now.Add(reportEvery)
				require.NoError(t, h.converge())

				_, began := controlplane.RemovalBegan(h.gatewayIn(controlplane.GatewayLocation), gw.Labels[controlplane.KeyGatewayList])
				assert.False(t, began, "a replacement begun on the first reading since the start")
				assert.Empty(t, h.deletedGateways(from), "gateways deleted")
				cause, _ := h.unhealthy()
				assert.Empty(t, cause, "the cause after the first reading since the start")
				assert.Contains(t, h.unjudged(), fmt.Sprintf("gateway %d in fsn1", gw.ID), "the note after the first reading since the start")

				h.now = h.now.Add(reportEvery)
				cause, _ = h.unhealthy()
				assert.Equal(t, controlplane.CauseGatewayOverdue, cause, "the cause after the second reading since the start")
			})
		}
	}
}

func TestPlane_JudgesNoGatewayFailedWhileHetznerDoesNotNameItsLastStartAndSaysSo(t *testing.T) {
	for _, tc := range []struct {
		name, says string
		hide       func(h *harness, gw controlplane.Server)
	}{
		{"its actions cannot be read", "server error (server_error)", func(h *harness, _ controlplane.Server) {
			h.cloud.FailPowerActions = errors.New("server error (server_error)")
		}},
		{"its list names no start, though it reaches back to the gateway's creation", "Hetzner lists no start of it", func(h *harness, gw controlplane.Server) {
			h.cloud.ForgetPowerActions(gw.ID)
		}},
		{"its list names a stop last, though the gateway runs", "Hetzner lists no start of it", func(h *harness, gw controlplane.Server) {
			h.cloud.StopServer(gw.ID)
			h.cloud.Servers[gw.ID].Status = controlplane.ServerRunning
		}},
	} {
		for _, plane := range planesInOneAndThreeLocations {
			t.Run(tc.name+", in "+plane.name, func(t *testing.T) {
				h := builtHarness(t, plane.option)
				gw, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)
				gatewayFailures[0].fail(h, gw)
				cause, _ := h.unhealthy()
				require.Equal(t, controlplane.CauseGatewayOverdue, cause, "the cause while Hetzner names the start")
				tc.hide(h, gw)

				require.NoError(t, h.converge())

				_, began := controlplane.RemovalBegan(h.gatewayIn(controlplane.GatewayLocation), gw.Labels[controlplane.KeyGatewayList])
				assert.False(t, began, "a replacement begun")
				assert.Empty(t, h.deletedGateways(from), "gateways deleted")
				cause, _ = h.unhealthy()
				assert.Empty(t, cause, "the cause")
				assert.Contains(t, h.unjudged(), fmt.Sprintf("gateway %d in fsn1", gw.ID), "the note")
				assert.Contains(t, h.unjudged(), tc.says, "the note")
			})
		}
	}
}

func TestPlane_JudgesAGatewayThatStartedBeforeHetznersListOfActionsReachesBackToFailedOnTwoReadings(t *testing.T) {
	for _, plane := range planesInOneAndThreeLocations {
		t.Run(plane.name, func(t *testing.T) {
			h := builtHarness(t, plane.option)
			gw := h.gatewayIn(controlplane.GatewayLocation)
			h.cloud.ForgetPowerActions(gw.ID)
			h.failing = []string{controlplane.GatewayAddress}

			causes := map[int]string{}
			for _, days := range []int{89, 91} {
				h.now = gw.Created.AddDate(0, 0, days)
				h.unhealthy()
				h.now = h.now.Add(reportEvery)
				causes[days], _ = h.unhealthy()
			}

			assert.Equal(t, map[int]string{89: "", 91: controlplane.CauseGatewayOverdue}, causes, "the cause by the gateway's age in days")
		})
	}
}

// statusLineKept is how much of a status line the platform keeps.
const statusLineKept = 300

func TestPlane_TheNoteOnGatewaysNotJudgedFailedOpensWithWhatAPersonCanDo(t *testing.T) {
	for _, tc := range []struct {
		name string
		hide func(h *harness)
	}{
		{"no report names one of them", func(h *harness) { h.unread = []string{controlplane.GatewayAddress} }},
		{"no report names any of them", func(h *harness) { h.unread = slices.Collect(maps.Values(controlplane.GatewayAddresses)) }},
		{"the outside probe stopped", func(h *harness) {
			h.failing, h.probesStopAt = []string{controlplane.GatewayAddress}, h.reportReceived()
		}},
	} {
		for _, plane := range planesInOneAndThreeLocations {
			t.Run(tc.name+", in "+plane.name, func(t *testing.T) {
				h := builtHarness(t, plane.option)
				h.now = h.gatewayIn("fsn1").Created.Add(2 * gateway.Deadline)
				tc.hide(h)
				h.now = h.now.Add(reportEvery)

				note := h.unjudged()

				kept := note[:min(len(note), statusLineKept)]
				assert.Contains(t, kept, fmt.Sprintf("gateway %d in fsn1", h.gatewayIn("fsn1").ID), "the part the platform keeps")
				assert.Contains(t, kept, "read its console log in Hetzner", "the part the platform keeps")
				assert.Contains(t, kept, "delete the server if it failed, and the block builds another", "the part the platform keeps")
			})
		}
	}
}

func TestPlane_ReplacesTheOnlyGatewayOfAPlaneInOneLocationOnTheSecondOfTwoReadingsInARowNotServing(t *testing.T) {
	h := builtHarness(t, oneLocation)
	gw, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)

	h.failing, h.now = []string{controlplane.GatewayAddress}, gw.Created.Add(gateway.Deadline)
	require.NoError(t, h.converge())
	assert.Empty(t, h.deletedGateways(from), "gateways deleted on the first reading not serving")
	cause, _ := h.unhealthy()
	assert.Empty(t, cause, "the cause after one reading not serving")

	h.failing = nil
	h.now = h.now.Add(reportEvery)
	require.NoError(t, h.converge())
	h.failing = []string{controlplane.GatewayAddress}
	h.now = h.now.Add(reportEvery)
	require.NoError(t, h.converge())
	assert.Empty(t, h.deletedGateways(from), "gateways deleted on a reading not serving that follows one serving")

	h.now = h.now.Add(reportEvery)
	require.NoError(t, h.converge())
	deleted := h.deletedGateways(from)
	require.Len(t, deleted, 1, "gateways deleted on the second consecutive reading not serving")
	assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, which ", gw.ID)), "the deletion: %s", deleted[0])
}

func TestPlane_APlaneInOneLocationKeepsItsOnlyGatewayWhenTheOnlyReportNotServingWasReceivedInTheSecondItWasFirstRead(t *testing.T) {
	h := builtHarness(t, oneLocation)
	gw, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)
	gatewayFailures[0].fail(h, gw)
	h.now = h.now.Truncate(time.Second).Add(700 * time.Millisecond)
	received := h.now.Truncate(time.Second).Add(400 * time.Millisecond)
	h.plane.ReadGateway = func(_ context.Context, _ string, since time.Time) (controlplane.GatewayReading, error) {
		if !received.After(since) {
			return controlplane.GatewayReading{Detail: "no node report was received since " + since.Format(time.RFC3339)}, nil
		}
		return controlplane.GatewayReading{Read: true, At: received, Detail: "the node report received at " + received.Format(time.RFC3339Nano) + " reads its mirror not answering"}, nil
	}

	require.NoError(t, h.converge())

	assert.Empty(t, h.deletedGateways(from), "gateways deleted on one report not serving, received in the second it was first read")
}

// unhealthy is the cause and detail the plane's Unhealthy reads now, failing the test on an error.
func (h *harness) unhealthy() (cause, detail string) {
	h.t.Helper()
	cause, detail, err := h.plane.Unhealthy(context.Background(), h.read())
	require.NoError(h.t, err)
	return cause, detail
}

// unjudged is what the plane says now of each gateway not read serving that it does not judge failed.
func (h *harness) unjudged() string {
	h.t.Helper()
	note, err := h.plane.UnjudgedGateways(context.Background(), h.read())
	require.NoError(h.t, err)
	return note
}

// unhealthyDetailsUntilDeleted steps the plane one call at a time until it deletes a gateway and gives each detail
// Unhealthy names in between.
func (h *harness) unhealthyDetailsUntilDeleted(from int) []string {
	h.t.Helper()
	var details []string
	for range 50 {
		_, detail := h.unhealthy()
		if detail != "" {
			details = append(details, detail)
		}
		require.NoError(h.t, h.ensure())
		if len(h.deletedGateways(from)) > 0 {
			return details
		}
	}
	h.t.Fatalf("no gateway deleted after 50 calls; details named: %q", details)
	return nil
}

func TestPlane_UnhealthyNamesTheReplacementOfTheOnlyGatewayOfAPlaneInOneLocationAsAShortOutageAndNoOtherGateway(t *testing.T) {
	h := builtHarness(t, oneLocation)
	gw, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)
	assert.Empty(t, h.unjudged(), "the note while the gateway serves")
	gatewayFailures[0].fail(h, gw)

	details := h.unhealthyDetailsUntilDeleted(from)

	require.NotEmpty(t, details, "the details Unhealthy names before the deletion")
	for _, detail := range details {
		assert.Contains(t, detail, "short outage", "the detail of a plane in one location")
		assert.NotContains(t, detail, "other gateways", "the detail of a plane in one location")
	}
	assert.True(t, slices.ContainsFunc(details, func(d string) bool { return strings.Contains(d, "began replacing it at") }), "a detail once the replacement began: %q", details)
}

func TestPlane_UnhealthySaysAPlaneInThreeLocationsReplacesAFailedGatewayOnceTheOtherGatewaysServe(t *testing.T) {
	h := builtHarness(t, withReports)
	failed, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)
	gatewayFailures[0].fail(h, failed)
	_, before := h.unhealthy()
	require.NoError(t, h.converge())
	h.now = h.now.Add(reportEvery)

	details := append([]string{before}, h.unhealthyDetailsUntilDeleted(from)...)

	require.NotEmpty(t, details, "the details Unhealthy names before the deletion")
	for _, detail := range details {
		assert.Contains(t, detail, "reads the other gateways serving", "the detail of a plane in three locations")
		assert.NotContains(t, detail, "outage", "the detail of a plane in three locations")
	}
}

func TestPlane_APlaneInThreeLocationsDeletesAFailedGatewayOnTheReportAfterItsSecondReadingNotServing(t *testing.T) {
	h := builtHarness(t, withReports)
	failed, from := h.gatewayIn(controlplane.GatewayLocation), len(h.events)

	gatewayFailures[0].fail(h, failed)
	require.NoError(t, h.converge())
	h.now = h.now.Add(reportEvery)
	require.NoError(t, h.converge())

	deleted := h.deletedGateways(from)
	require.Len(t, deleted, 1, "gateways deleted by the report after the second one not serving, which the guard reads the others by")
	assert.True(t, strings.HasPrefix(deleted[0], fmt.Sprintf("deleted gateway %d in fsn1, which ", failed.ID)), "the deletion: %s", deleted[0])
}
