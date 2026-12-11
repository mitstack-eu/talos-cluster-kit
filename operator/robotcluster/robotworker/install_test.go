package robotworker

// The read and the install of a Robot worker against the Robot fake, a rescue system's SSH server and a Cloud whose
// standing image server runs the serve program, so the real rescue script, curl and dd run against fake disks.

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/rescuessh/rescuesshtest"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/block-kit/handler"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testServer = 2345678
	testMAC    = "02:00:5e:10:00:01"
	// testDisk carries the serial that sorts first on the kernel name listed second, so the install must pick by serial.
	testDisk, testOtherDisk = "nvme1n1", "nvme0n1"
	// oldDisk is shorter than testImage, since dd writes over a disk without truncating it.
	oldDisk   = "an old disk"
	testImage = "a metal image"
	// standingID is the Cloud ID of the image server the cluster's Job ordered.
	standingID int64 = 7
)

var (
	testNetwork = netip.MustParsePrefix("10.0.0.0/16")
	testSerials = map[string]string{testOtherDisk: "S000TESTDISK2", testDisk: "S000TESTDISK1"}
)

type harness struct {
	robot     *robottest.Fake
	rescue    *rescueHost
	cloud     *fakeCloud
	installer Installer
	in        robotcluster.WorkerInstall
}

func newHarness(t *testing.T, dc string) *harness {
	fake := robottest.New(t)
	fake.AddServer(robottest.Server{Number: testServer, IP: "203.0.113.10", DC: dc})
	rescue := newRescueHost(t, fake)
	cloud := &fakeCloud{t: t, port: testutil.FreePort(t)}
	return &harness{
		robot: fake, rescue: rescue, cloud: cloud,
		installer: Installer{RescueAddress: func(string) string { return rescue.Addr }, DialInterval: 10 * time.Millisecond},
		in: robotcluster.WorkerInstall{
			Robot: fake.Client(), Cloud: cloud, Network: testNetwork, From: netip.MustParseAddr("198.51.100.7"),
			Worker: Worker{Server: testServer, Name: "mitstack-shop-wk1", VSwitch: "mitstack-shop", Hostname: "shop-wk1", Address: netip.MustParsePrefix("10.0.1.2/24")},
		},
	}
}

func (h *harness) read(t *testing.T) (robot.Reading, error) {
	h.rescue.SetEnv(h.rescue.env)
	return h.installer.Read(t.Context(), h.in)
}

// stand stands the image server the cluster's Job orders for a card mac, and hands it to the install.
func (h *harness) stand(t *testing.T, mac string) {
	card, err := net.ParseMAC(mac)
	require.NoError(t, err)
	h.in.MAC, h.in.Port = card, h.cloud.port
	h.in.ImageServer, h.in.Pin = h.cloud.stand()
}

func (h *harness) install(t *testing.T) error {
	h.rescue.SetEnv(h.rescue.env)
	return h.installer.Install(t.Context(), h.in)
}

func assertFirewallRestored(t *testing.T, h *harness) {
	assert.Equal(t, robotcluster.WorkerFirewall(testNetwork, h.in.Worker).Input, h.robot.Firewall(testServer).Input,
		"the worker firewall returns without the rescue SSH rule")
}

func assertDisksUntouched(t *testing.T, h *harness) {
	assert.Equal(t, oldDisk, h.rescue.disk(t, testDisk))
	for _, call := range h.rescue.tools.Calls(t) {
		assert.NotRegexp(t, "^(wipefs|sgdisk|mdadm) ", call, "no disk is cleared")
	}
}

func TestRead_ReadsTheCardTheVLANAndTheLocationAndLeavesTheDisksAlone(t *testing.T) {
	h := newHarness(t, "NBG1-DC3")

	read, err := h.read(t)

	require.NoError(t, err)
	card, err := net.ParseMAC(testMAC)
	require.NoError(t, err)
	assert.Equal(t, robot.Reading{Hardware: robot.Hardware{EFI: true, MAC: card, Disk: "S000TESTDISK1"}, VLAN: robot.FirstVLAN, Location: "nbg1"}, read)
	assertDisksUntouched(t, h)
	assertFirewallRestored(t, h)
}

func TestRead_RefusesAServerThatDidNotBootItsRescueSystemByUEFI(t *testing.T) {
	h := newHarness(t, "FSN1-DC14")
	require.NoError(t, os.RemoveAll(filepath.Join(h.rescue.sys, "firmware", "efi")))

	_, err := h.read(t)

	var refused *handler.Refused
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "firmware-not-uefi", refused.Class)
	assertDisksUntouched(t, h)
	assertFirewallRestored(t, h)
}

func TestInstall_WritesTheMetalImageFromTheStandingImageServerOverTheVSwitchOntoTheDiskItRead(t *testing.T) {
	h := newHarness(t, "NBG1-DC3")
	read, err := h.read(t)
	require.NoError(t, err)
	h.stand(t, read.Hardware.MAC.String())

	require.NoError(t, h.install(t))

	assert.Equal(t, testImage, h.rescue.disk(t, testDisk), "the image lands on the disk with the first serial")
	assert.Equal(t, oldDisk, h.rescue.disk(t, testOtherDisk))
	assert.NoFileExists(t, filepath.Join(h.cloud.served.Dir, "image.raw"), "the image server deletes the image once served")
	assert.Subset(t, h.rescue.tools.Calls(t), []string{
		"sgdisk --zap-all " + h.rescue.dev + "/" + testDisk,
		"ip link add link eth0 name vsw0 type vlan id 4000",
		"ip link set vsw0 mtu 1400 up",
		"ip addr add 10.0.1.2/24 dev vsw0",
		"ip link del vsw0",
	})
	assert.Equal(t, []int64{standingID}, h.cloud.deleted, "the standing image server is deleted once it served")
	assertFirewallRestored(t, h)
}

func TestInstall_RefusesACardOtherThanTheOneTheImageServerWasOrderedForAndDeletesTheImageServer(t *testing.T) {
	h := newHarness(t, "FSN1-DC14")
	h.stand(t, "9c:6b:00:55:d8:f5")

	err := h.install(t)

	var refused *handler.Refused
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "worker-card-changed", refused.Class)
	assertDisksUntouched(t, h)
	assert.Equal(t, []int64{standingID}, h.cloud.deleted, "the image server built for the other card is deleted")
	assertFirewallRestored(t, h)
}

func TestInstall_WaitsThroughCurlsRetriesForAnImageServerThatFirstAnswersNothing(t *testing.T) {
	h := newHarness(t, "FSN1-DC14")
	h.cloud.dropFirst = true
	h.stand(t, testMAC)

	require.NoError(t, h.install(t), "the rescue system ran sleep or gave up after the image server's first unanswered connection")

	assert.True(t, h.cloud.dropped.Load(), "the image server's port closed the rescue system's first connection unanswered")
	assert.Equal(t, testImage, h.rescue.disk(t, testDisk), "the image lands once the image server answers")
}

func TestInstall_LeavesTheDisksAloneWhenTheImageServerNeverAnswersWithThePinnedKey(t *testing.T) {
	for name, tc := range map[string]struct {
		silent, otherKey bool
		err              string
	}{
		"silent":    {silent: true, err: "gave no answer after 3 retries"},
		"other key": {otherKey: true, err: "other than the pinned"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, "NBG1-DC3")
			h.cloud.silent, h.cloud.otherKey = tc.silent, tc.otherKey
			h.stand(t, testMAC)
			h.rescue.env = append(h.rescue.env, "RESCUE_FETCH_ATTEMPTS=3")

			require.ErrorContains(t, h.install(t), tc.err)

			assertDisksUntouched(t, h)
			assert.Equal(t, []int64{standingID}, h.cloud.deleted, "the image server is deleted")
			assertFirewallRestored(t, h)
		})
	}
}

// rescueHost admits a key only while Robot reads the server booted into its rescue with that key, and runs each
// command with env against fake disks and commands.
type rescueHost struct {
	*rescuesshtest.Host
	sys, dev string
	tools    *testutil.Tools
	env      []string
}

func newRescueHost(t *testing.T, fake *robottest.Fake) *rescueHost {
	sys, dev := t.TempDir(), t.TempDir()
	for name, serial := range testSerials {
		testutil.WriteFile(t, filepath.Join(sys, "block", name, "device", "serial"), serial+"\n")
		testutil.WriteFile(t, filepath.Join(sys, "block", name, "size"), "1000215216\n")
		testutil.WriteFile(t, filepath.Join(sys, "block", name, name+"p1", "partition"), "1\n")
		testutil.WriteFile(t, filepath.Join(dev, name), oldDisk)
		testutil.WriteFile(t, filepath.Join(dev, name+"p1"), "")
	}
	testutil.WriteFile(t, filepath.Join(sys, "class", "net", "eth0", "address"), testMAC+"\n")
	require.NoError(t, os.MkdirAll(filepath.Join(sys, "firmware", "efi"), 0o755))
	tools := testutil.NewTools(t, map[string]string{
		"ip":     `[ "$*" != "-o route show default" ] || echo "default via 203.0.113.1 dev eth0 proto static"`,
		"wipefs": "", "sgdisk": "", "mdadm": "", "vgs": "", "vgchange": "",
		"sleep": testutil.FailingSleep,
	})
	host := rescuesshtest.New(t, func(key string) bool {
		s := fake.State(testServer)
		return s.Booted == "rescue" && slices.Contains(s.RescueKeys, key)
	})
	return &rescueHost{Host: host, sys: sys, dev: dev, tools: tools,
		env: tools.Env("RESCUE_SYS="+sys, "RESCUE_DEV="+dev, "RESCUE_FETCH_DELAY=0.1", "RESCUE_FETCH_ATTEMPTS=100")}
}

func (h *rescueHost) disk(t *testing.T, name string) string {
	data, err := os.ReadFile(filepath.Join(h.dev, name))
	require.NoError(t, err)
	return string(data)
}

// fakeCloud stands one image server, which hands testImage on 127.0.0.1 under the key its pin names or another
// (otherKey), never (silent), or after one unanswered ask (dropFirst).
type fakeCloud struct {
	t                           *testing.T
	port                        int
	silent, dropFirst, otherKey bool
	deleted                     []int64
	served                      *testutil.Served
	started                     chan struct{}
	dropped                     atomic.Bool
	first                       net.Listener
}

func (c *fakeCloud) CreateServer(context.Context, robot.ShortLivedServer) (int64, error) {
	return 0, errors.New("the fake Cloud orders no image server for the install")
}

// stand starts the image server the cluster's Job ordered, and returns its ID and the pin of its key.
func (c *fakeCloud) stand() (int64, string) {
	pinned, err := serve.NewKey("an image server", time.Now())
	require.NoError(c.t, err)
	key := pinned
	if c.otherKey {
		key, err = serve.NewKey("another server", time.Now())
		require.NoError(c.t, err)
	}
	c.served, c.started = testutil.ServeDir(c.t, key, "image.raw", testImage), make(chan struct{})
	switch {
	case c.dropFirst:
		c.first, err = net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(c.port))
		require.NoError(c.t, err)
		go func() {
			defer close(c.started)
			if conn, err := c.first.Accept(); err == nil {
				_ = conn.Close()
				_ = c.first.Close()
				c.dropped.Store(true)
				assert.NoError(c.t, c.served.Start(c.port))
			}
		}()
		return standingID, pinned.Pin
	case !c.silent:
		require.NoError(c.t, c.served.Start(c.port))
	}
	close(c.started)
	return standingID, pinned.Pin
}

func (c *fakeCloud) ServerAddress(context.Context, int64) (netip.Addr, error) {
	return netip.MustParseAddr("127.0.0.1"), nil
}

// DeleteServer gives the image server a moment to exit on its own once it served, before it stops it.
func (c *fakeCloud) DeleteServer(_ context.Context, id int64) error {
	c.deleted = append(c.deleted, id)
	if c.first != nil {
		_ = c.first.Close()
	}
	<-c.started
	c.served.Stop(2 * time.Second)
	return nil
}
