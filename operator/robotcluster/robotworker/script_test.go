package robotworker

// The rescue script's read and write, run by bash against fake disks, a fake card and an image server on 127.0.0.1.

import (
	"bytes"
	"errors"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testMAC = "02:00:5e:10:00:01"
	// testDisk carries the serial that sorts first on the kernel name listed second, so the write must pick by serial.
	testDisk, testOtherDisk = "nvme1n1", "nvme0n1"
	// oldDisk is shorter than testImage, since dd writes over a disk without truncating it.
	oldDisk   = "an old disk"
	testImage = "a metal image"
)

var testSerials = map[string]string{testOtherDisk: "S000TESTDISK2", testDisk: "S000TESTDISK1"}

// stepArg is the pattern block-kit's helper requires of every argument it hands the rescue system.
var stepArg = regexp.MustCompile(`^[A-Za-z0-9._:/+=@-]{1,128}$`)

// rescue is a rescue system's /sys and /dev, with fake disk tools that log their calls.
type rescue struct {
	sys, dev string
	tools    *testutil.Tools
	env      []string
}

func newRescue(t *testing.T, extra map[string]string) *rescue {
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
	fakes := map[string]string{
		"ip":     `[ "$*" != "-o route show default" ] || echo "default via 203.0.113.1 dev eth0 proto static"`,
		"wipefs": "", "sgdisk": "", "mdadm": "", "vgs": "", "vgchange": "",
		"sleep": testutil.FailingSleep,
	}
	for name, body := range extra {
		fakes[name] = body
	}
	tools := testutil.NewTools(t, fakes)
	return &rescue{sys: sys, dev: dev, tools: tools, env: tools.Env("RESCUE_SYS="+sys, "RESCUE_DEV="+dev, "RESCUE_FETCH_DELAY=0.1", "RESCUE_FETCH_ATTEMPTS=100")}
}

// run runs the script as the helper does, its arguments after bash -s, and returns its output and exit status.
func (r *rescue) run(t *testing.T, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command("bash", append([]string{"-s", "--"}, args...)...)
	cmd.Stdin, cmd.Env = bytes.NewReader(Script()), r.env
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return string(out), exit.ExitCode()
	}
	require.NoError(t, err)
	return string(out), 0
}

func (r *rescue) disk(t *testing.T, name string) string {
	data, err := os.ReadFile(filepath.Join(r.dev, name))
	require.NoError(t, err)
	return string(data)
}

func (r *rescue) assertDisksUntouched(t *testing.T) {
	assert.Equal(t, oldDisk, r.disk(t, testDisk))
	assert.Equal(t, oldDisk, r.disk(t, testOtherDisk))
	for _, call := range r.tools.Calls(t) {
		assert.NotRegexp(t, "^(wipefs|sgdisk|mdadm) ", call, "no disk is cleared")
	}
}

// imageServer serves testImage on 127.0.0.1 under the key its pin names or another (otherKey), never (silent), or
// after one unanswered ask (dropFirst).
type imageServer struct {
	port                        int
	pin                         string
	silent, otherKey, dropFirst bool
	dropped                     atomic.Bool
	served                      *testutil.Served
}

func (s *imageServer) start(t *testing.T) {
	s.port = testutil.FreePort(t)
	pinned, err := serve.NewKey("an image server", time.Now())
	require.NoError(t, err)
	s.pin = pinned.Pin
	key := pinned
	if s.otherKey {
		key, err = serve.NewKey("another server", time.Now())
		require.NoError(t, err)
	}
	s.served = testutil.ServeDir(t, key, "image.raw", testImage)
	t.Cleanup(func() { s.served.Stop(2 * time.Second) })
	switch {
	case s.dropFirst:
		first, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(s.port))
		require.NoError(t, err)
		go func() {
			if conn, err := first.Accept(); err == nil {
				_ = conn.Close()
				_ = first.Close()
				s.dropped.Store(true)
				assert.NoError(t, s.served.Start(s.port))
			}
		}()
	case !s.silent:
		require.NoError(t, s.served.Start(s.port))
	}
}

func writeArgs(t *testing.T, s *imageServer, mac string) []string {
	t.Helper()
	card, err := net.ParseMAC(mac)
	require.NoError(t, err)
	args, err := WriteArgs(Write{VLAN: robot.FirstVLAN, Address: netip.MustParsePrefix("10.0.1.2/24"), ImageServer: netip.MustParseAddr("127.0.0.1"),
		Port: s.port, Pin: s.pin, MAC: card})
	require.NoError(t, err)
	return args
}

func TestScript_TheReadNamesTheFirmwareTheCardAndEachDiskAndTouchesNoDisk(t *testing.T) {
	r := newRescue(t, nil)

	out, status := r.run(t, ReadArgs()...)

	require.Equal(t, 0, status, out)
	hw, err := robot.ParseHardware(out)
	require.NoError(t, err)
	card, err := net.ParseMAC(testMAC)
	require.NoError(t, err)
	assert.Equal(t, robot.Hardware{EFI: true, MAC: card, Disk: "S000TESTDISK1"}, hw)
	r.assertDisksUntouched(t)
}

func TestScript_TheReadNamesAFirmwareThatDidNotBootByUEFI(t *testing.T) {
	r := newRescue(t, nil)
	require.NoError(t, os.RemoveAll(filepath.Join(r.sys, "firmware", "efi")))

	out, status := r.run(t, ReadArgs()...)

	require.Equal(t, 0, status, out)
	hw, err := robot.ParseHardware(out)
	require.NoError(t, err)
	assert.False(t, hw.EFI)
}

func TestScript_TheReadFailsWhenItFindsNoPublicCardRatherThanNameAnEmptyOne(t *testing.T) {
	r := newRescue(t, map[string]string{"ip": "true"})

	out, status := r.run(t, ReadArgs()...)

	assert.NotEqual(t, 0, status, out)
	assert.NotContains(t, out, "mac \n", "the read names no empty card")
	assert.Contains(t, out, "no default route", "the read says why it found no card")
}

func TestScript_TheReadFailsWhenThePublicCardNamesNoAddressRatherThanNameAnEmptyOne(t *testing.T) {
	r := newRescue(t, nil)
	testutil.WriteFile(t, filepath.Join(r.sys, "class", "net", "eth0", "address"), "")

	out, status := r.run(t, ReadArgs()...)

	assert.NotEqual(t, 0, status, out)
	assert.NotContains(t, out, "mac \n", "the read names no empty card")
	assert.Contains(t, out, "names no address", "the read says why it named no card")
}

func TestScript_TheWriteStreamsTheImageOverTheVSwitchOntoTheDiskWithTheFirstSerial(t *testing.T) {
	r := newRescue(t, nil)
	s := &imageServer{}
	s.start(t)

	out, status := r.run(t, writeArgs(t, s, testMAC)...)

	require.Equal(t, 0, status, out)
	assert.Equal(t, testImage, r.disk(t, testDisk), "the image lands on the disk with the first serial")
	assert.Equal(t, oldDisk, r.disk(t, testOtherDisk))
	assert.Subset(t, r.tools.Calls(t), []string{
		"sgdisk --zap-all " + r.dev + "/" + testDisk,
		"ip link add link eth0 name vsw0 type vlan id 4000",
		"ip link set vsw0 mtu 1400 up",
		"ip addr add 10.0.1.2/24 dev vsw0",
		"ip route add 127.0.0.1/32 via 10.0.1.1 dev vsw0",
		"ip link del vsw0",
	})
}

func TestScript_TheWriteRefusesACardOtherThanTheOneTheImageWasBuiltForWithItsOwnStatus(t *testing.T) {
	r := newRescue(t, nil)
	s := &imageServer{}
	s.start(t)

	out, status := r.run(t, writeArgs(t, s, "9c:6b:00:55:d8:f5")...)

	assert.Equal(t, StatusCardChanged, status, out)
	assert.Contains(t, out, testMAC)
	r.assertDisksUntouched(t)
	assert.NotContains(t, r.tools.Calls(t), "ip link add link eth0 name vsw0 type vlan id 4000", "no vSwitch link comes up for another card")
}

func TestScript_TheWriteReadsTheCardWhateverCaseItIsNamedIn(t *testing.T) {
	r := newRescue(t, nil)
	testutil.WriteFile(t, filepath.Join(r.sys, "class", "net", "eth0", "address"), "02:00:5E:10:00:01\n")
	s := &imageServer{}
	s.start(t)

	out, status := r.run(t, writeArgs(t, s, testMAC)...)

	require.Equal(t, 0, status, out)
	assert.Equal(t, testImage, r.disk(t, testDisk))
}

func TestScript_TheWriteWaitsThroughCurlsRetriesForAnImageServerThatFirstAnswersNothing(t *testing.T) {
	r := newRescue(t, nil)
	s := &imageServer{dropFirst: true}
	s.start(t)

	out, status := r.run(t, writeArgs(t, s, testMAC)...)

	require.Equal(t, 0, status, "the rescue system ran sleep or gave up after the image server's first unanswered connection: %s", out)
	assert.True(t, s.dropped.Load(), "the image server's port closed the rescue system's first connection unanswered")
	assert.Equal(t, testImage, r.disk(t, testDisk))
}

func TestScript_TheWriteGivesUpOnASilentImageServerWithItsOwnStatusAndTouchesNoDisk(t *testing.T) {
	r := newRescue(t, nil)
	r.env = append(r.env, "RESCUE_FETCH_ATTEMPTS=3")
	s := &imageServer{silent: true}
	s.start(t)

	out, status := r.run(t, writeArgs(t, s, testMAC)...)

	assert.Equal(t, StatusImageServerSilent, status, out)
	assert.Contains(t, out, "gave no answer after 3 retries")
	r.assertDisksUntouched(t)
}

func TestScript_TheWriteRefusesAnImageServerPresentingAnotherKeyAndTouchesNoDisk(t *testing.T) {
	r := newRescue(t, nil)
	s := &imageServer{otherKey: true}
	s.start(t)

	out, status := r.run(t, writeArgs(t, s, testMAC)...)

	assert.Equal(t, 1, status, out)
	assert.Contains(t, out, "other than the pinned")
	r.assertDisksUntouched(t)
}

// The helper's mailbox lives 15 minutes, which also hold the helper's boot, the rescue boot and the stream.
func TestScript_TheWriteWaitsForTheImageServerSixMinutesAtMostByDefault(t *testing.T) {
	r := newRescue(t, map[string]string{"curl": "exit 7"})
	r.env = r.tools.Env("RESCUE_SYS="+r.sys, "RESCUE_DEV="+r.dev)
	s := &imageServer{silent: true}
	s.start(t)

	out, status := r.run(t, writeArgs(t, s, testMAC)...)

	require.Equal(t, StatusImageServerSilent, status, out)
	var retries, delay int
	for _, call := range r.tools.Calls(t) {
		if m := regexp.MustCompile(`^curl .*--retry ([0-9]+) --retry-delay ([0-9]+) `).FindStringSubmatch(call); m != nil {
			retries, _ = strconv.Atoi(m[1])
			delay, _ = strconv.Atoi(m[2])
		}
	}
	require.Positive(t, retries, "curl waited through no retries: %v", r.tools.Calls(t))
	assert.LessOrEqual(t, retries*delay, 360, "curl waits %d retries %d seconds apart", retries, delay)
}

func TestWriteArgs_EachArgumentMatchesThePatternTheHelperSendsAndRefusesWhatDoesNot(t *testing.T) {
	card, err := net.ParseMAC(testMAC)
	require.NoError(t, err)
	good := Write{VLAN: robot.FirstVLAN, Address: netip.MustParsePrefix("10.0.1.2/24"), ImageServer: netip.MustParseAddr("10.0.0.9"),
		Port: serve.DefaultPort, Pin: "sha256//" + string(bytes.Repeat([]byte("A"), 43)) + "=", MAC: card}
	args, err := WriteArgs(good)
	require.NoError(t, err)
	assert.Equal(t, []string{"write", "4000", "10.0.1.2/24", "10.0.1.1", "10.0.0.9", strconv.Itoa(serve.DefaultPort), good.Pin, testMAC}, args)
	for _, a := range append(args, ReadArgs()...) {
		assert.Regexp(t, stepArg, a)
	}

	for name, change := range map[string]func(*Write){
		"pin":          func(w *Write) { w.Pin = "sha256//not a pin" },
		"port":         func(w *Write) { w.Port = 0 },
		"image server": func(w *Write) { w.ImageServer = netip.MustParseAddr("2001:db8::1") },
		"address":      func(w *Write) { w.Address = netip.Prefix{} },
		"card":         func(w *Write) { w.MAC = nil },
		"vlan":         func(w *Write) { w.VLAN = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := good
			change(&bad)
			_, err := WriteArgs(bad)
			assert.Error(t, err)
		})
	}
}
