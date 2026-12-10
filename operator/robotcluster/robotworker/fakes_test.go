package robotworker

// A rescue system's SSH server and a Cloud that runs the image server's own serve program, so an install runs the
// real rescue script, curl and dd end to end against fake disks.

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/rescuessh/rescuesshtest"
	"github.com/mitstack-eu/block-kit/capabilities/hetzner/robot/robottest"
	"github.com/mitstack-eu/talos-cluster-kit/serve"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

const (
	testMAC = "02:00:5e:10:00:01"
	// testDisk carries the serial that sorts first on the kernel name listed second, so the install must pick by serial.
	testDisk, testOtherDisk = "nvme1n1", "nvme0n1"
	oldDisk                 = "the disk as the earlier install left it"
)

var testSerials = map[string]string{testOtherDisk: "S000TESTDISK2", testDisk: "S000TESTDISK1"}

// failingSleep stands in for sleep in every fake command set, since each wait proceeds on a signal or on curl's own
// retries and none runs a timer of its own.
const failingSleep = `echo "a script ran sleep $*" >&2; exit 1`

// rescueHost admits a key only while Robot reads the server booted into its rescue with that key, and runs each
// command with env against fake disks and commands.
type rescueHost struct {
	*rescuesshtest.Host
	dev   string
	tools *testutil.Tools
	env   []string
}

func newRescueHost(t *testing.T, fake *robottest.Fake, number int64) *rescueHost {
	sys, dev := t.TempDir(), t.TempDir()
	for name, serial := range testSerials {
		writeFile(t, filepath.Join(sys, "block", name, "device", "serial"), serial+"\n")
		writeFile(t, filepath.Join(sys, "block", name, "size"), "1000215216\n")
		writeFile(t, filepath.Join(sys, "block", name, name+"p1", "partition"), "1\n")
		writeFile(t, filepath.Join(dev, name), oldDisk)
		writeFile(t, filepath.Join(dev, name+"p1"), "")
	}
	writeFile(t, filepath.Join(sys, "class", "net", "eth0", "address"), testMAC+"\n")
	require.NoError(t, os.MkdirAll(filepath.Join(sys, "firmware", "efi"), 0o755))
	tools := testutil.NewTools(t, map[string]string{
		"ip":     `[ "$*" != "-o route show default" ] || echo "default via 203.0.113.1 dev eth0 proto static"`,
		"wipefs": "", "sgdisk": "", "mdadm": "", "vgs": "", "vgchange": "",
		"sleep": failingSleep,
	})
	host := rescuesshtest.New(t, func(key string) bool {
		s := fake.State(number)
		return s.Booted == "rescue" && slices.Contains(s.RescueKeys, key)
	})
	return &rescueHost{Host: host, dev: dev, tools: tools,
		env: tools.Env("RESCUE_SYS="+sys, "RESCUE_DEV="+dev, "RESCUE_FETCH_DELAY=0.1", "RESCUE_FETCH_ATTEMPTS=100")}
}

func (h *rescueHost) disk(t *testing.T, name string) string {
	data, err := os.ReadFile(filepath.Join(h.dev, name))
	require.NoError(t, err)
	return string(data)
}

// fakeCloud runs the serve program from the image server's user data on 127.0.0.1, serving an image that embeds the
// worker configuration the user data carries, with otherKey a TLS key other than the pinned one, and with silent none.
// With dropFirst, the server's port closes its first connection unanswered, as an image server still building its
// image answers the rescue system's first ask with nothing, and only then starts the serve program.
type fakeCloud struct {
	t         *testing.T
	otherKey  bool
	silent    bool
	dropFirst bool
	created   []robot.ShortLivedServer
	deleted   []int64
	image     string
	dir       string
	serve     *exec.Cmd
	exited    chan struct{}
	dropped   atomic.Bool
	first     net.Listener
	started   chan struct{}
}

func (c *fakeCloud) CreateServer(_ context.Context, s robot.ShortLivedServer) (int64, error) {
	c.created = append(c.created, s)
	files := userDataFiles(c.t, s.UserData)
	c.dir = c.t.TempDir()
	cert, key := files[serve.CertPath], files[serve.KeyPath]
	if c.otherKey {
		other, err := newServeKey()
		require.NoError(c.t, err)
		cert, key = other.CertPEM, other.KeyPEM
	}
	c.image = "metal image embedding\n" + files[serveConfigPath]
	for name, content := range map[string]string{"tls.crt": cert, "tls.key": key, "image.raw": c.image, "serve.py": files[serve.ProgramPath]} {
		writeFile(c.t, filepath.Join(c.dir, name), content)
	}
	if c.silent {
		return int64(len(c.created)), nil
	}
	c.started = make(chan struct{})
	if !c.dropFirst {
		c.start()
		return int64(len(c.created)), nil
	}
	var err error
	c.first, err = net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(servePort))
	require.NoError(c.t, err)
	go func() {
		if conn, err := c.first.Accept(); err == nil {
			_ = conn.Close()
			_ = c.first.Close()
			c.dropped.Store(true)
			c.start()
			return
		}
		close(c.started)
	}()
	return int64(len(c.created)), nil
}

func (c *fakeCloud) start() {
	defer close(c.started)
	serve := exec.Command("python3", "-I", filepath.Join(c.dir, "serve.py"), "127.0.0.1", strconv.Itoa(servePort),
		filepath.Join(c.dir, "tls.crt"), filepath.Join(c.dir, "tls.key"), filepath.Join(c.dir, "image.raw"))
	if err := serve.Start(); err != nil {
		c.t.Errorf("starting the serve program: %v", err)
		return
	}
	exited := make(chan struct{})
	c.serve, c.exited = serve, exited
	go func() { _ = serve.Wait(); close(exited) }()
}

func (c *fakeCloud) ServerAddress(context.Context, int64) (netip.Addr, error) {
	return netip.MustParseAddr("127.0.0.1"), nil
}

// DeleteServer gives the serve program a moment to exit on its own once it served, before it stops it.
func (c *fakeCloud) DeleteServer(_ context.Context, id int64) error {
	c.deleted = append(c.deleted, id)
	if c.started == nil {
		return nil
	}
	if c.first != nil {
		_ = c.first.Close()
	}
	<-c.started
	if c.serve == nil {
		return nil
	}
	select {
	case <-c.exited:
	case <-time.After(2 * time.Second):
		_ = c.serve.Process.Kill()
		<-c.exited
	}
	return nil
}

func userDataFiles(t *testing.T, userData string) map[string]string {
	body, ok := strings.CutPrefix(userData, "#cloud-config\n")
	require.True(t, ok, "the user data is no cloud-config")
	var config struct {
		WriteFiles []serve.File `yaml:"write_files"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(body), &config))
	files := map[string]string{}
	for _, f := range config.WriteFiles {
		content := f.Content
		if f.Encoding == "gz+b64" {
			raw, err := base64.StdEncoding.DecodeString(content)
			require.NoError(t, err)
			r, err := gzip.NewReader(bytes.NewReader(raw))
			require.NoError(t, err)
			unzipped, err := io.ReadAll(r)
			require.NoError(t, err)
			content = string(unzipped)
		}
		files[f.Path] = content
	}
	return files
}

func writeFile(t *testing.T, path, content string) {
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

func freePort(t *testing.T) int {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}
