package recovery_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/recovery"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	throwawayToken = "s.throwaway-root-token-4c1e"
	etcdContent    = "etcd-content-5f1c"
	openBaoContent = "openbao-content-8d27"
	// heardBefore is the last heartbeat of a node that writes none any more.
	heardBefore = "2020-01-01T00:00:00.000000Z"
)

// fakeState has a fake print what a test set for a name, or a default.
const fakeState = `state() { if [ -e "$HOME/state/$1" ]; then cat "$HOME/state/$1"; else printf '%s' "$2"; fi; }
`

// fakeSSH runs the remote command on this machine, unless the login is refused or the connection is set to break.
const fakeSSH = fakeState + `
remote="${!#}"
opened=$(grep -o -m1 '/dev/shm/[A-Za-z0-9-]*' <<<"$remote" | head -n 1 || true)
case "$(state ssh "") $remote" in
  "refused "*) echo "Permission denied (publickey)." >&2; exit 255 ;;
  *" true") exit 0 ;;
  "lost and deaf "*"--control"*)
    mkdir -m 700 "$opened"
    bash -c 'trap "" TERM; echo $$ > "$1/pid"; echo begun > "$HOME/begun"; exec tail -f /dev/null' deaf "$opened" > /dev/null 2>&1 &
    echo $! > "$HOME/left-running"
    read -r _ < "$HOME/begun"
    exit 255 ;;
  "lost half way "*"--control"*)
    mkfifo "$HOME/open"
    exec 8<> "$HOME/open"
    cat <&0 >&8 2> /dev/null &
    bash -c "$remote" < "$HOME/open" > /dev/null 2>&1 &
    echo $! > "$HOME/left-running"
    read -r _ < "$HOME/begun"
    exit 255 ;;
  "slow to end "*"--control"*) bash -c "$remote"; echo begun > "$HOME/begun"; cat > /dev/null; exit 0 ;;
  "cut short "*"/bootstrap.sh"*) head -c 6000 | bash -c "$remote"; exit ;;
  "lost for good "*) [ -d "$opened" ] || mkdir -m 700 "$opened"; exit 255 ;;
  "lost "*"--control"*) mkdir -m 700 "$opened"; echo none > "$HOME/left-running"; exit 255 ;;
esac
exec bash -c "$remote"
`

// fakeCurl hands over the other fakes as the tools it fetches, and else exits as curl does at that host and port.
const fakeCurl = fakeState + `
asked=$* url="${!#}"
while [ $# -gt 0 ]; do [ "$1" != --output ] || out=$2; shift; done
case $url in
  *talosctl-linux-amd64) cp "$HOME/talosctl" "$out" ;;
  */kubectl) cp "$HOME/kubectl" "$out" ;;
  *)
    host=${url#*://}
    code=$(state "curl-${host%%/*}" 7)
    case $code in 7 | 28) opened=0.000000 ;; stalls) [[ $url == http://* ]] && opened=0.000212 || opened=0.000000; code=28 ;; broken) opened="" code=2 ;; *) opened=0.000212 ;; esac
    [[ $asked != *time_connect* ]] || printf %s "$opened"
    exit "$code" ;;
esac
`

const fakeTalosctl = fakeState + `
cat "$2" >> "$HOME/keys-used"
for arg; do [ "${previous:-}" != -n ] || node=$arg; previous=$arg; done
case "$*" in
  *" version"*) [ -z "$(state undeletable "")" ] || chmod 0500 "${0%/*}"; exit "$(state "talos-$node" 0)" ;;
  *" get machinetype"*) state "machinetype-$node" controlplane ;;
  *" get nodename"*) state "nodename-$node" "cp-$((${node##*.} - 96))" ;;
  *" get apiserverconfig kube-apiserver"*) state "endpoint-$node" https://10.0.0.3:6443 ;;
  *" service etcd"*)
    [ -z "$(state "unregistered-$node" "")" ] || { echo 'service "etcd" is not registered on any nodes' >&2; exit 1; }
    [ -e "$HOME/restored" ] && now=Running health=OK || now=Preparing health=?
    printf 'NODE     %s\nID       etcd\nSTATE    %s\nHEALTH   %s\n' "$node" "$(state "etcd-$node" $now)" "$(state "health-$node" $health)" ;;
  *" ls /var/lib/etcd"*) state "etcd-data-$node" $'.\n' ;;
  *" bootstrap "*)
    if [ "$(state bootstrap 0)" = hangs ]; then echo begun > "$HOME/begun"; read -r _ < "$HOME/never"; fi
    touch "$HOME/restored"
    exit "$(state bootstrap 0)" ;;
  *" etcd members"*) state members "$(printf 'NODE ID HOSTNAME PEER URLS CLIENT URLS LEARNER\n'
    for i in 1 2 3; do printf '10.0.0.97 %s cp-%s https://10.0.0.%s:2380 https://10.0.0.%s:2379 false\n' $i $i $((96 + i)) $((96 + i)); done)" ;;
esac
`

// fakeKubectl keeps OpenBao's state in files: init makes openbao-0 the active member, a restore keeps what it is sent.
const fakeKubectl = fakeState + `
[ "$1" != --kubeconfig ] || cat "$2" >> "$HOME/keys-used"
[[ "$*" =~ openbao-([0-2]) ]] && member=${BASH_REMATCH[1]}
case "$*" in
  *"get nodes -o name"*) state nodes $'node/cp-1\nnode/cp-2\nnode/cp-3\nnode/wk-1\nnode/wk-gone\n' ;;
  *"get nodes -o jsonpath"*) state ready $'cp-1 True\ncp-2 True\ncp-3 True\nwk-1 True\n' ;;
  *"get leases --watch-only"*)
    echo >> "$HOME/watches"
    [ ! -e "$HOME/restarted-2" ] || [ "$(wc -l < "$HOME/watches")" -lt "$(state watches-until-up 1)" ] || echo heard > "$HOME/state/restarted-2"
    echo lease.coordination.k8s.io/cp-1 ;;
  *"get leases"*) for node in cp-1 cp-2 cp-3 wk-1; do printf '%s %s\n' "$node" "$(state "heard-$node" "$(date +%s%N)")"; done ;;
  *"get pods -o name"*) state pods $'pod/openbao-0\npod/openbao-1\npod/openbao-2\npod/openbao-tools\n' ;;
  *"operator init"*)
    [ "$(state init 0)" = 0 ] || exit 2
    touch "$HOME/initialised"
    printf '{\n  "recovery_keys_b64": [\n    "cmVjb3Zlcnk="\n  ],\n  "root_token": "%s"\n}\n' ` + throwawayToken + ` ;;
  *"snapshot restore"*) cat > "$HOME/loaded"; exit "$(state restore 0)" ;;
  *"token lookup"*)
    [ "$(cat)" = ` + throwawayToken + ` ] || exit 1
    case $(state throwaway unknown) in unknown) echo "Code: 403. Errors:" >&2; exit 2 ;; unread) echo "error: the pod refused" >&2; exit 1 ;; esac ;;
  *"delete pod"*) touch "$HOME/restarted-$member" ;;
  *"bao status"*)
    [ "$(state "status-$member" read)" = read ] || { echo "error: the pod refused" >&2; exit 1; }
    [ ! -e "$HOME/restarted-$member" ] || [ "$(state "restarted-$member" heard)" = heard ] || exit 1
    initialised=$(state "initialised-$member" false) sealed=true leader=""
    [ ! -e "$HOME/initialised" ] || { initialised=true sealed=$(state "sealed-$member" false) leader='"leader_address": "https://openbao-0:8200",'; }
    [ "$member$sealed" = 0false ] && self=true || self=false
    printf '{\n  "type": "static",\n  "initialized": %s,\n  "sealed": %s,\n  %s\n  "is_self": %s\n}\n' "$initialised" "$sealed" "$leader" "$self"
    [ "$sealed" = false ] || exit 2 ;;
esac
`

// helper stands for the helper server and the cluster behind it, each answering as state sets it.
type helper struct {
	*testutil.Tools
	// inputs and temporary are the caller's folder of files and the folder of temporary files.
	inputs, temporary string
}

func newHelper(t *testing.T) *helper {
	t.Helper()
	h := &helper{inputs: t.TempDir(), temporary: t.TempDir(), Tools: testutil.NewTools(t, map[string]string{
		"ssh": fakeSSH, "curl": fakeCurl, "talosctl": fakeTalosctl, "kubectl": fakeKubectl,
		"sha256sum": fakeState + `cat > /dev/null; exit "$(state sha256sum 0)"`})}
	require.NoError(t, os.Mkdir(filepath.Join(h.Dir, "state"), 0o700))
	for _, fifo := range []string{"begun", "never"} {
		require.NoError(t, syscall.Mkfifo(filepath.Join(h.Dir, fifo), 0o600))
	}
	for _, address := range []string{"97", "98", "99"} {
		h.set(t, "curl-10.0.0."+address+":50000", "60")
	}
	t.Setenv("PATH", h.Dir+":"+os.Getenv("PATH"))
	t.Setenv("HOME", h.Dir)
	t.Setenv("TMPDIR", h.temporary)
	t.Setenv("RECOVERY_WAIT_SECONDS", "0")
	return h
}

func (h *helper) set(t *testing.T, name, value string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(h.Dir, "state", name), []byte(value), 0o600))
}

func (h *helper) read(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(h.Dir, name))
	require.NoError(t, err)
	return string(data)
}

func (h *helper) input(t *testing.T, name string, content []byte) string {
	t.Helper()
	path := filepath.Join(h.inputs, name)
	require.NoError(t, os.WriteFile(path, content, 0o600))
	return path
}

// recovery is a recovery of three control servers beside one worker, from two whole copies.
func (h *helper) recovery(t *testing.T) recovery.Recovery {
	t.Helper()
	return recovery.Recovery{
		Helper: recovery.Helper{Address: "203.0.113.9", KeyFile: "helper-key", KnownHostsFile: "helper-hosts"},
		Controls: []recovery.Control{{Name: "cp-1", Address: netip.MustParseAddr("10.0.0.97")},
			{Name: "cp-2", Address: netip.MustParseAddr("10.0.0.98")}, {Name: "cp-3", Address: netip.MustParseAddr("10.0.0.99")}},
		Workers: []string{"wk-1"}, API: netip.MustParseAddrPort("10.0.0.3:6443"),
		SecretsFile:     h.input(t, "secrets.yaml", testutil.ReadTestdata(t, "secrets.yaml")),
		EtcdSnapshot:    h.input(t, "etcd.snapshot", etcdSnapshot("10.0.0.97", "10.0.0.98", "10.0.0.99")),
		OpenBaoSnapshot: h.input(t, "openbao.snapshot", openBaoSnapshot(t)),
	}
}

// changed matches a call that changes a store, a Node or a pod.
var changed = regexp.MustCompile(`^(?:talosctl|kubectl) .*?(?:(bootstrap --recover-from|delete node \S+|operator init|delete pod \S+)|(openbao-\d) .*snapshot (restore))`)

func (h *helper) changes(t *testing.T) []string {
	t.Helper()
	made := []string{}
	for _, call := range h.Calls(t) {
		if match := changed.FindStringSubmatch(call); match != nil {
			made = append(made, strings.TrimSpace(strings.Join(match[1:], " ")))
		}
	}
	return made
}

// checkClean checks that no opened file is left on either machine and that the caller's own files are.
func (h *helper) checkClean(t *testing.T) {
	t.Helper()
	for _, opened := range openedFolder.FindAllString(strings.Join(h.Calls(t), "\n"), -1) {
		assert.NoDirExists(t, opened, "the folder of opened files on the helper server")
	}
	left, err := os.ReadDir(h.temporary)
	require.NoError(t, err)
	assert.Empty(t, left, "what is left among the temporary files")
	kept, err := os.ReadDir(h.inputs)
	require.NoError(t, err)
	assert.Len(t, kept, 3, "the caller's own files")
}

// checkSecret checks that neither what was printed nor any argument holds a key, the token or a copy's content.
func (h *helper) checkSecret(t *testing.T, printed string) {
	t.Helper()
	minted := regexp.MustCompile(`[A-Za-z0-9+/=]{60,}`).FindAllString(h.read(t, "keys-used"), -1)
	require.GreaterOrEqual(t, len(minted), 3, "the authority, certificate and key of a minted credential")
	seen := printed + strings.Join(h.Calls(t), "\n")
	for _, secret := range append(append(testutil.SecretValues(t), minted...), throwawayToken, etcdContent, openBaoContent, "PRIVATE KEY") {
		assert.False(t, strings.Contains(seen, secret), "a secret of %d characters shows in the output or in an argument", len(secret))
	}
}

// etcdSnapshot is a copy as etcd takes it: whole pages naming the nodes and each member's address, then their digest.
func etcdSnapshot(members ...string) []byte {
	var pages bytes.Buffer
	pages.WriteString(etcdContent)
	for _, node := range []string{"cp-1", "cp-2", "cp-3", "wk-1", "wk-gone"} {
		fmt.Fprintf(&pages, "\x00\x0a\x16/registry/minions/%s\x10\x02\x18\x02", node)
	}
	for i, member := range members {
		fmt.Fprintf(&pages, `{"id":%d,"peerURLs":["https://%s:2380"],"name":"cp-%d"}`, i+1, member, i+1)
	}
	pages.Write(make([]byte, 4096-pages.Len()))
	digest := sha256.Sum256(pages.Bytes())
	return append(pages.Bytes(), digest[:]...)
}

// openBaoSnapshot is a copy as OpenBao takes it, a gzip archive holding the digest of each file in it, but stored
// uncompressed so that its content is found wherever it shows.
func openBaoSnapshot(t *testing.T) []byte {
	t.Helper()
	files := []struct{ name, content string }{{"meta.json", `{"Index":7}`}, {"state.bin", openBaoContent + strings.Repeat("x", 9000)}}
	var sums, out bytes.Buffer
	packed, err := gzip.NewWriterLevel(&out, gzip.NoCompression)
	require.NoError(t, err)
	archive := tar.NewWriter(packed)
	add := func(name, content string) {
		require.NoError(t, archive.WriteHeader(&tar.Header{Name: name, Size: int64(len(content)), Mode: 0o600}))
		_, err := archive.Write([]byte(content))
		require.NoError(t, err)
	}
	for _, file := range files {
		fmt.Fprintf(&sums, "%x  %s\n", sha256.Sum256([]byte(file.content)), file.name)
		add(file.name, file.content)
	}
	add("SHA256SUMS", sums.String())
	require.NoError(t, archive.Close())
	require.NoError(t, packed.Close())
	require.Contains(t, out.String(), openBaoContent, "the content checkSecret looks for")
	return out.Bytes()
}
