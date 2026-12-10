package robotworker

// The install of a Robot worker against the Robot fake, a rescue system's SSH server and a Cloud serving the image.

import (
	"net/netip"
	"path/filepath"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testServer = 2345678

type harness struct {
	robot     *robottest.Fake
	rescue    *rescueHost
	cloud     *fakeCloud
	installer Installer
	worker    Worker
}

func newHarness(t *testing.T, dc string) *harness {
	fake := robottest.New(t)
	fake.AddServer(robottest.Server{Number: testServer, IP: "203.0.113.10", DC: dc})
	rescue := newRescueHost(t, fake, testServer)
	port := freePort(t)
	cloud := &fakeCloud{t: t, port: port}
	return &harness{
		robot: fake, rescue: rescue, cloud: cloud,
		installer: Installer{
			Robot: fake.Client(), Cloud: cloud, Cluster: testutil.NewCluster(t), From: netip.MustParseAddr("198.51.100.7"),
			RescueAddress: func(string) string { return rescue.Addr }, DialInterval: 10 * time.Millisecond, Port: port,
		},
		worker: Worker{Server: testServer, Name: "mitstack-shop-wk1", VSwitch: "mitstack-shop", Hostname: "shop-wk1", Address: netip.MustParsePrefix("10.0.1.2/24")},
	}
}

func (h *harness) install(t *testing.T) error {
	h.rescue.SetEnv(h.rescue.env)
	return h.installer.Install(t.Context(), h.worker)
}

func assertCleanedUp(t *testing.T, h *harness) {
	assert.Empty(t, h.robot.Keys(), "the one-time rescue key is deleted")
	assert.Equal(t, robotcluster.WorkerFirewall(h.installer.Cluster.Network, h.worker).Input, h.robot.Firewall(testServer).Input,
		"the worker firewall returns without the rescue SSH rule")
}

func TestInstall_WritesTheMetalImageOverTheVSwitchInEachLocation(t *testing.T) {
	for _, tc := range []struct{ location, dc, hostKey string }{{"fsn1", "FSN1-DC14", ""}, {"nbg1", "NBG1-DC3", "md5"}, {"hel1", "HEL1-DC1", "sha256"}} {
		t.Run(tc.location, func(t *testing.T) {
			h := newHarness(t, tc.dc)
			h.robot.HostKeys = map[string][]string{"": nil, "md5": {h.rescue.FingerprintMD5()}, "sha256": {h.rescue.FingerprintSHA256()}}[tc.hostKey]

			require.NoError(t, h.install(t))

			require.Len(t, h.cloud.created, 1)
			assert.Equal(t, robot.ShortLivedServer{Name: "mitstack-shop-wk1-image", Location: tc.location, Image: "docker-ce", UserData: h.cloud.created[0].UserData}, h.cloud.created[0])
			text := userDataFiles(t, h.cloud.created[0].UserData)[serveConfigPath]
			assert.Contains(t, text, `mac(link.permanent_addr) == "`+testMAC+`"`)
			assert.Contains(t, text, "shop-wk1")
			config := testutil.Documents(t, []byte(text))
			assert.Equal(t, tc.location, testutil.Field(t, testutil.Kind(config, "KubeNodeConfig")[0], "labels", "topology.kubernetes.io/zone"))
			assert.Equal(t, h.cloud.image, h.rescue.disk(t, testDisk), "the image lands on the disk with the first serial")
			assert.Equal(t, oldDisk, h.rescue.disk(t, testOtherDisk))
			assert.NoFileExists(t, filepath.Join(h.cloud.dir, "image.raw"), "the image server deletes the image once served")
			assert.Subset(t, h.rescue.tools.Calls(t), []string{
				"sgdisk --zap-all " + h.rescue.dev + "/" + testDisk,
				"ip link add link eth0 name vsw0 type vlan id 4000",
				"ip link set vsw0 mtu 1400 up",
				"ip addr add 10.0.1.2/24 dev vsw0",
				"ip link del vsw0",
			})
			assert.Equal(t, []int64{1}, h.cloud.deleted, "the image server is deleted")
			assertCleanedUp(t, h)
		})
	}
}

func TestInstall_WaitsThroughCurlsRetriesForAnImageServerThatFirstAnswersNothing(t *testing.T) {
	h := newHarness(t, "FSN1-DC14")
	h.cloud.dropFirst = true

	require.NoError(t, h.install(t), "the rescue system ran sleep or gave up after the image server's first unanswered connection")

	assert.True(t, h.cloud.dropped.Load(), "the image server's port closed the rescue system's first connection unanswered")
	assert.Equal(t, h.cloud.image, h.rescue.disk(t, testDisk), "the image lands once the image server answers")
}

func TestInstall_RefusesARescueSystemWhoseHostKeyRobotDidNotName(t *testing.T) {
	h := newHarness(t, "HEL1-DC1")
	h.robot.HostKeys = []string{"SHA256:bQg19BgeJ2qso3fT1u1q9RrW25lITHoeLNIli/UWguY"}

	require.ErrorContains(t, h.install(t), "none of the host keys Robot named")

	assert.Empty(t, h.rescue.Sent(), "nothing runs in a rescue system presenting another host key")
	assert.Empty(t, h.cloud.created)
	assertCleanedUp(t, h)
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
			h.rescue.env = append(h.rescue.env, "RESCUE_FETCH_ATTEMPTS=3")

			require.ErrorContains(t, h.install(t), tc.err)

			assert.Equal(t, oldDisk, h.rescue.disk(t, testDisk))
			for _, call := range h.rescue.tools.Calls(t) {
				assert.NotRegexp(t, "^(wipefs|sgdisk|mdadm) ", call, "no disk is cleared before the image server answers with the pinned key")
			}
			assert.Equal(t, []int64{1}, h.cloud.deleted, "the image server is deleted")
			assertCleanedUp(t, h)
		})
	}
}
