// Package recovery brings a cluster's etcd and OpenBao back on three new control servers from one snapshot of each,
// by running its script on the cluster's helper server over SSH.
package recovery

import (
	"bytes"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/etcd"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

//go:embed scripts/recover.sh
var recoverScript string

const (
	// keyLifetime leaves room below the script's limit of eight hours for a helper server whose clock runs behind.
	keyLifetime = 7*time.Hour + 30*time.Minute
	// clockSkew dates a key back, so that a server whose clock runs behind takes it at once.
	clockSkew = 5 * time.Minute
	// cleanUpTime bounds the script's own clean-up, and the second login that repeats it.
	cleanUpTime = time.Minute
	// helperMemory is a file system in memory, so an opened key never reaches the helper server's disk.
	helperMemory = "/dev/shm/recover-cluster-"
)

const (
	stepInputs = "check the inputs"
	stepWhole  = "the whole recovery"
)

// Helper is the server on the cluster's private network that runs the recovery, as root over SSH.
type Helper struct {
	Address string
	// KeyFile and KnownHostsFile are the paths of the SSH key and of the file that holds the server's host key.
	KeyFile, KnownHostsFile string
}

// Control is a new control server, which carries the node name of the one it replaces.
type Control struct {
	Name    string
	Address netip.Addr
}

// Recovery is one recovery of a cluster that lost all its control servers.
type Recovery struct {
	Helper Helper
	// Controls are the three new control servers, of which the first restores etcd.
	Controls []Control
	// Workers names every worker that is still there, since the restore deletes the Node object of any other.
	Workers []string
	// API is the private address of the cluster's API, which must not answer before the recovery.
	API netip.AddrPort
	// SecretsFile is the path of the cluster's Talos secrets, which sign the admin keys.
	SecretsFile string
	// EtcdSnapshot and OpenBaoSnapshot are the paths of the two opened copies.
	EtcdSnapshot, OpenBaoSnapshot string
	// Now is the clock the admin keys are dated by, or nil for time.Now.
	Now func() time.Time
}

// file is one file the script receives.
type file struct {
	name    string
	content []byte
}

// Run runs the recovery, writes each step's time to out, and however it ends deletes what it put on the helper server or
// names the folder it could not delete.
func (r Recovery) Run(ctx context.Context, out io.Writer) error {
	began := time.Now()
	in, err := r.readInputs()
	if err != nil {
		return fmt.Errorf("stopped at %q, before anything changed: %w", stepInputs, err)
	}
	printTime(out, stepInputs, began)
	if err := r.Helper.command(ctx, out, "true").Run(); err != nil {
		return fmt.Errorf("could not log in to the helper server, so nothing was sent there and nothing changed: %w", errors.Join(err, ctx.Err()))
	}
	keys, err := r.mintKeys(in)
	if err != nil {
		return fmt.Errorf("sign the admin keys, before anything changed: %w", err)
	}
	if err := r.runOnHelper(ctx, out, in.old, append(keys,
		file{"bootstrap.sh", etcd.BootstrapScript()},
		file{"etcd.snapshot", in.etcdSnapshot},
		file{"openbao.snapshot", in.openBaoSnapshot})); err != nil {
		return err
	}
	printTime(out, stepWhole, began)
	return nil
}

func printTime(out io.Writer, step string, began time.Time) {
	fmt.Fprintf(out, "recovery: %s: %d s\n", step, int(time.Since(began).Seconds()))
}

func (r Recovery) mintKeys(in *inputs) ([]file, error) {
	now := time.Now
	if r.Now != nil {
		now = r.Now
	}
	issued := now().Add(-clockSkew)
	talosconfig, err := in.secrets.AdminTalosconfig(r.Controls[0].Address, keyLifetime, issued)
	if err != nil {
		return nil, err
	}
	kubeconfig, err := in.secrets.AdminKubeconfig("https://"+r.API.String(), keyLifetime, issued)
	if err != nil {
		return nil, err
	}
	return []file{{"talosconfig", talosconfig}, {"kubeconfig", kubeconfig}}, nil
}

func (r Recovery) runOnHelper(ctx context.Context, out io.Writer, old []netip.Addr, files []file) error {
	id := make([]byte, 8)
	if _, err := rand.Read(id); err != nil {
		return fmt.Errorf("name the recovery's folder: %w", err)
	}
	dir := helperMemory + hex.EncodeToString(id)
	ended := r.Helper.runScript(ctx, out, r.scriptArgs(dir, old), files)
	if ended == nil {
		return nil
	}
	if errors.Is(ended, errNeverStarted) {
		return ended
	}
	switch exitCode(ended) {
	case notDeleted:
		return fmt.Errorf("both stores are back, but the helper server still holds what the lines above name, so delete that server: %w", ended)
	case sshLost, killedBySignal:
		ended = fmt.Errorf("the connection to the helper server broke or the recovery was killed there, so how far the recovery got is unknown and both stores may be back: %w", ended)
	default:
		ended = fmt.Errorf("the recovery did not finish, and the lines above say where it stopped: %w", ended)
	}
	if err := r.Helper.stopAndDelete(context.WithoutCancel(ctx), out, dir); err != nil {
		return errors.Join(ended, fmt.Errorf("delete the helper server, since the recovery may still run there and %s may hold admin keys and both copies: %w", dir, err))
	}
	return ended
}

// The exit codes that say more than that the script failed.
const (
	// notDeleted is the script's own, for a recovery that finished and left a folder it could not delete.
	notDeleted = 3
	// sshLost is ssh's own, and killedBySignal is what os/exec reports for an ssh that a signal ended.
	sshLost        = 255
	killedBySignal = -1
)

var errNeverStarted = errors.New("the recovery never started on the helper server, so nothing was sent there and nothing changed")

// exitCode is the code a failed ssh ended with, and killedBySignal when err does not tell.
func exitCode(err error) int {
	var ended *exec.ExitError
	if !errors.As(err, &ended) {
		return killedBySignal
	}
	return ended.ExitCode()
}

func (r Recovery) scriptArgs(dir string, old []netip.Addr) []string {
	args := []string{"--dir", dir, "--api", r.API.String()}
	for _, control := range r.Controls {
		args = append(args, "--control", control.Name+"="+control.Address.String())
	}
	for _, worker := range r.Workers {
		args = append(args, "--keep", worker)
	}
	for _, address := range old {
		args = append(args, "--old", address.String())
	}
	return append(args,
		"--talosctl", "https://github.com/siderolabs/talos/releases/download/"+tools.Pin("TALOS_VERSION")+"/talosctl-linux-amd64", tools.Pin("TALOSCTL_SHA256"),
		"--kubectl", "https://dl.k8s.io/release/"+tools.Pin("KUBERNETES_VERSION")+"/bin/linux/amd64/kubectl", tools.Pin("KUBECTL_SHA256"))
}

// runScript sends the files on stdin, which it closes to interrupt the script, so that the script still cleans up.
func (h Helper) runScript(ctx context.Context, out io.Writer, args []string, files []file) error {
	cmd := h.command(ctx, out, "bash", append([]string{"-c", recoverScript, "recover.sh"}, args...)...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	cmd.Cancel = stdin.Close
	cmd.WaitDelay = cleanUpTime
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("%w: %w", errNeverStarted, err)
	}
	// The script counts what arrives, so its own end tells of a send that broke off.
	go func() { _ = send(stdin, files) }()
	// Wait also fails when an interrupt came after the script had finished.
	if err := cmd.Wait(); err != nil && !cmd.ProcessState.Success() {
		return errors.Join(err, ctx.Err())
	}
	return nil
}

func send(to io.Writer, files []file) error {
	for _, f := range files {
		if _, err := fmt.Fprintf(to, "%s %d\n", f.name, len(f.content)); err != nil {
			return err
		}
		if _, err := io.Copy(to, bytes.NewReader(f.content)); err != nil {
			return err
		}
	}
	_, err := io.WriteString(to, "end\n")
	return err
}

// stopScript waits for the script to clean up, deletes what is left, and fails when it had to kill the script, since a
// command the script had started may go on.
const stopScript = `
killed=0
if pid=$(cat "$1/pid" 2> /dev/null) && kill "$pid" 2> /dev/null; then
  timeout "${RECOVERY_STOP_SECONDS:-30}" tail --pid="$pid" -f /dev/null || { kill -KILL "$pid"; killed=1; }
fi
rm -rf -- "$1" && exit "$killed"`

// stopAndDelete ends a script that did not see its connection break, and deletes the folder of one that could not.
func (h Helper) stopAndDelete(ctx context.Context, out io.Writer, dir string) error {
	ctx, cancel := context.WithTimeout(ctx, cleanUpTime)
	defer cancel()
	return h.command(ctx, out, "bash", "-c", stopScript, "stop-recovery", dir).Run()
}

// command runs program with args on the helper server in a process group of its own, so that Ctrl-C in the terminal
// reaches this program alone and the script still says how it stopped.
func (h Helper) command(ctx context.Context, out io.Writer, program string, args ...string) *exec.Cmd {
	remote := program
	for _, arg := range args {
		remote += " '" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
	}
	cmd := exec.CommandContext(ctx, "ssh", "-i", h.KeyFile, "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes", "-o", "UserKnownHostsFile="+h.KnownHostsFile, "-o", "ConnectTimeout=20",
		"-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=4", "root@"+h.Address, remote)
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return cmd
}
