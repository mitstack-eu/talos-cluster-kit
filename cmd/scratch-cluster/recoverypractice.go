package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/hetznercloud/hcloud-go/v2/hcloud"
	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/nodeconfig"
	"github.com/mitstack-eu/talos-cluster-kit/tools"
)

// The stages of the recovery practice, before and after a person deletes and orders the control servers and runs
// recover-cluster.
const (
	practicePrepare = "prepare"
	practiceJudge   = "judge"
)

const (
	// practiceDir holds, in the run's directory, both copies and the marks that a later judge compares.
	practiceDir       = "recovery-practice"
	practiceMarksFile = "marks.json"
	practiceControls  = 3
	// practiceKeyLifetime outlasts one stage, whose key goes with it.
	practiceKeyLifetime = time.Hour
	// practiceUnread is what the script prints for a mark no answer came for.
	practiceUnread = "unread"
	// sshLost is ssh's own exit code for a connection it could not make or keep, and killedBySignal is what
	// ProcessState.ExitCode gives for an interrupted one.
	sshLost        = 255
	killedBySignal = -1
)

// practiceMarks are the values of one preparation: first is in the copies, and later was written after them.
type practiceMarks struct {
	First string `json:"first"`
	Later string `json:"later"`
}

type practiceControl struct{ name, address string }

// practiceScript marks and copies both stores, or reads the marks back, on the jump host with keys and marks as a tar on
// stdin, and shares no code with package recovery, since copyCommand puts this file into releases that predate it.
// Usage: <stage> <talosctl url> <sha256> <kubectl url> <sha256> <name>=<address>...
const practiceScript = `
set -euo pipefail
export LC_ALL=C
umask 077
readonly NAMESPACE=app-recovery-practice MARK=recovery-practice WRITER=app-secrets-writer
readonly CALL_SECONDS=60 COPY_SECONDS=300
stage=$1
fetch=("${@:2:4}")
shift 5
dir=$(mktemp -d /dev/shm/recovery-practice-XXXXXX)
tools=$(mktemp -d)
trap 'rm -rf -- "$dir" "$tools"' EXIT
trap 'exit 130' INT TERM HUP PIPE
exec 4>&1 1>&2
tar -xf - -C "$dir"
exec < /dev/null

fail() { echo "$*" >&2; exit 1; }

fetch_tool() {
  curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' --connect-timeout 10 \
    --max-time 300 --retry 3 --output "$tools/$1" "$2"
  sha256sum --check --status <<< "$3  $tools/$1" || fail "the $1 at $2 is not the one the kit pins"
  chmod 0700 "$tools/$1"
}

kube() { timeout "${seconds:-$CALL_SECONDS}" "$tools/kubectl" --kubeconfig "$dir/kubeconfig" "$@"; }

in_openbao() { kube -n openbao exec -i "openbao-$1" -c openbao -- "${@:2}"; }

# with_token sends the token before the command's own stdin, so it is no process's argument.
with_token() {
  { printf '%s\n' "$token"; cat; } | in_openbao "$1" sh -c 'read -r BAO_TOKEN; export BAO_TOKEN; exec "$@"' sh "${@:2}"
}

log_in() {
  local jwt
  jwt=$(kube -n "$2" create token "$3")
  token=$(printf %s "$jwt" | in_openbao "$1" bao write -field=token auth/kubernetes/login "role=$4" jwt=-)
  [ -n "$token" ] || fail "OpenBao gave $3 no token"
}

find_active() {
  local member status
  for member in 0 1 2; do
    status=$(in_openbao "$member" bao status -format=json) || fail "openbao-$member is sealed or did not tell its status"
    ! grep -q '"is_self": true' <<< "$status" || active=$member
  done
  [ -n "$active" ] || fail "no member leads OpenBao"
}

check_talos_ports() {
  local control address status
  for control in "$@"; do
    address=${control#*=} status=0
    curl --silent --output /dev/null --connect-timeout 5 --max-time 10 "https://$address:50000" || status=$?
    case $status in
      7 | 28) fail "port 50000 of ${control%%=*} ($address) does not answer from the helper server" ;;
    esac
  done
}

write_mark() {
  local value
  value=$(< "$dir/$1")
  printf 'apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\n  namespace: %s\ndata:\n  mark: "%s"\n' \
    "$MARK-$1" "$NAMESPACE" "$value" | kube apply -f -
  log_in "$active" "$NAMESPACE" "$WRITER" "$WRITER"
  printf '{"data":{"mark":"%s"}}' "$value" | with_token "$active" bao write "kv/data/apps/$NAMESPACE/$MARK-$1" - > /dev/null
}

prepare() {
  local active="" token="" first=${1#*=}
  check_talos_ports "$@"
  find_active
  printf 'apiVersion: v1\nkind: Namespace\nmetadata:\n  name: %s\n---\napiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: %s\n  namespace: %s\n' \
    "$NAMESPACE" "$WRITER" "$NAMESPACE" | kube apply -f -
  kube -n mitstack-node get serviceaccount mitstack-openbao-snapshot > /dev/null 2>&1 ||
    kube -n mitstack-node create serviceaccount mitstack-openbao-snapshot
  write_mark before
  timeout "$COPY_SECONDS" "$tools/talosctl" --talosconfig "$dir/talosconfig" -e "$first" -n "$first" etcd snapshot "$dir/etcd.snapshot"
  log_in "$active" mitstack-node mitstack-openbao-snapshot cluster-snapshot
  seconds=$COPY_SECONDS with_token "$active" bao operator raft snapshot save /dev/stdout > "$dir/openbao.snapshot"
  gzip --test "$dir/openbao.snapshot" || fail "the copy of OpenBao is incomplete"
  write_mark after
  tar -cf - -C "$dir" etcd.snapshot openbao.snapshot >&4
}

read_etcd() {
  local value
  value=$(kube --server "https://$1:6443" --tls-server-name "$1" -n "$NAMESPACE" get configmap "$MARK-$2" \
    --ignore-not-found -o 'jsonpath={.data.mark}') || value=unread
  echo "${value:-absent}"
}

read_openbao() {
  local answer
  if answer=$(with_token "$1" bao read -format=json "kv/data/apps/$NAMESPACE/$MARK-$2" 2>&1); then
    sed -n 's/^ *"mark": "\([0-9a-f]*\)".*/\1/p' <<< "$answer"
  elif [[ $answer == *"No value found"* ]]; then
    echo absent
  else
    echo "$answer" >&2
    echo unread
  fi
}

# judge logs in before it reads etcd, which leaves the new token time to reach every member of OpenBao.
judge() {
  local active="" token="" control member mark
  find_active
  log_in "$active" "$NAMESPACE" "$WRITER" "$WRITER"
  for control in "$@"; do
    for mark in before after; do
      echo "etcd ${control#*=} $mark $(read_etcd "${control#*=}" "$mark")" >&4
    done
  done
  for member in 0 1 2; do
    for mark in before after; do
      echo "OpenBao openbao-$member $mark $(read_openbao "$member" "$mark")" >&4
    done
  done
}

fetch_tool talosctl "${fetch[0]}" "${fetch[1]}"
fetch_tool kubectl "${fetch[2]}" "${fetch[3]}"
"$stage" "$@"
`

func checkRecoveryPracticeFlag(in inputs) []string {
	switch {
	case in.recoveryPractice == "":
		return nil
	case in.recoveryPractice != practicePrepare && in.recoveryPractice != practiceJudge:
		return []string{fmt.Sprintf("-recovery-practice takes %s or %s, not %q", practicePrepare, practiceJudge, in.recoveryPractice)}
	case in.teardown:
		return []string{"-recovery-practice works on a cluster that stands, so it takes no -teardown beside it"}
	}
	return nil
}

// practiseRecovery runs one stage of the practice through the run's jump host, and orders and deletes nothing.
func practiseRecovery(ctx context.Context, hc *hcloud.Client, in inputs) error {
	dir := filepath.Join(stateDir(in.label), practiceDir)
	marks, err := readJSON[practiceMarks](filepath.Join(dir, practiceMarksFile))
	if err != nil {
		return fmt.Errorf("reading the marks of the practice: %w", err)
	}
	prepared := marks != practiceMarks{}
	switch {
	case in.recoveryPractice == practicePrepare && prepared:
		return refuse("the practice of %s is prepared already, and its copies are in %s", in.label, dir)
	case in.recoveryPractice == practiceJudge && !prepared:
		return refuse("the practice of %s has no marks to judge: run -recovery-practice %s first", in.label, practicePrepare)
	}
	if !prepared {
		if marks, err = newPracticeMarks(); err != nil {
			return err
		}
	}
	host, controls, api, err := findPracticeServers(ctx, hc, in)
	if err != nil {
		return err
	}
	files, err := practiceFiles(in.label, marks, controls[0].address, api)
	if err != nil {
		return err
	}
	answer, err := runPractice(ctx, in, host, controls, files)
	if err != nil {
		return err
	}
	if in.recoveryPractice == practiceJudge {
		return judgePractice(answer, marks, controls)
	}
	if err := keepPractice(dir, answer, marks); err != nil {
		return fmt.Errorf("the practice is not prepared, and %s may hold a copy of etcd or OpenBao: %w", dir, err)
	}
	return nil
}

func newPracticeMarks() (practiceMarks, error) {
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		return practiceMarks{}, err
	}
	return practiceMarks{First: hex.EncodeToString(random[:16]), Later: hex.EncodeToString(random[16:])}, nil
}

// findPracticeServers finds the jump host's public address, the control servers and the API's private address.
func findPracticeServers(ctx context.Context, hc *hcloud.Client, in inputs) (string, []practiceControl, string, error) {
	jump, _, err := hc.Server.GetByName(ctx, accessName(in))
	if err != nil {
		return "", nil, "", fmt.Errorf("finding the jump host: %w", err)
	}
	if jump == nil {
		return "", nil, "", refuse("the run's jump host %s is gone, and the practice makes no server", accessName(in))
	}
	if err := in.label.refuseForeign("server", jump.Name, jump.Labels); err != nil {
		return "", nil, "", err
	}
	network, api, err := findAPI(ctx, hc, in)
	if err != nil {
		return "", nil, "", err
	}
	servers, err := hc.Server.AllWithOpts(ctx, hcloud.ServerListOpts{ListOpts: hcloud.ListOpts{
		LabelSelector: clusterSelector(in) + "," + controlplane.KeyRole + "=" + string(controlplane.RoleNode)}})
	if err != nil {
		return "", nil, "", fmt.Errorf("finding the control servers: %w", err)
	}
	var controls []practiceControl
	for _, server := range servers {
		private := server.PrivateNetFor(network)
		if private == nil {
			return "", nil, "", fmt.Errorf("the control server %s has no address on the cluster's network", server.Name)
		}
		controls = append(controls, practiceControl{server.Name, private.IP.String()})
	}
	if len(controls) != practiceControls {
		return "", nil, "", fmt.Errorf("the practice takes %d control servers, and the cluster has %d", practiceControls, len(controls))
	}
	slices.SortFunc(controls, func(a, b practiceControl) int { return strings.Compare(a.name, b.name) })
	return jump.PublicNet.IPv4.IP.String(), controls, api, nil
}

// practiceFiles is the tar the script receives: short-lived admin keys and both marks.
func practiceFiles(label runLabel, marks practiceMarks, control, api string) ([]byte, error) {
	bundle, err := os.ReadFile(filepath.Join(stateDir(label), "talos-secrets.yaml"))
	if err != nil {
		return nil, fmt.Errorf("reading the cluster's keys the run minted: %w", err)
	}
	// The parser's own error can quote the file.
	secrets, err := nodeconfig.ParseSecrets(bundle)
	if err != nil {
		return nil, errors.New("the file of the keys the run minted does not hold a cluster's Talos secrets")
	}
	address, err := netip.ParseAddr(control)
	if err != nil {
		return nil, err
	}
	talosconfig, err := secrets.AdminTalosconfig(address, practiceKeyLifetime, time.Now())
	if err != nil {
		return nil, err
	}
	kubeconfig, err := adminKubeconfigFor(practiceKeyLifetime, bundle, "https://"+api+":6443", api, time.Now())
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	archive := tar.NewWriter(&out)
	for _, file := range []struct {
		name    string
		content []byte
	}{{"talosconfig", talosconfig}, {"kubeconfig", kubeconfig}, {"before", []byte(marks.First)}, {"after", []byte(marks.Later)}} {
		if err := archive.WriteHeader(&tar.Header{Name: file.name, Size: int64(len(file.content)), Mode: 0o600}); err != nil {
			return nil, err
		}
		if _, err := archive.Write(file.content); err != nil {
			return nil, err
		}
	}
	if err := archive.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func runPractice(ctx context.Context, in inputs, host string, controls []practiceControl, files []byte) ([]byte, error) {
	args := []string{in.recoveryPractice,
		"https://github.com/siderolabs/talos/releases/download/" + tools.Pin("TALOS_VERSION") + "/talosctl-linux-amd64", tools.Pin("TALOSCTL_SHA256"),
		"https://dl.k8s.io/release/" + tools.Pin("KUBERNETES_VERSION") + "/bin/linux/amd64/kubectl", tools.Pin("KUBECTL_SHA256")}
	for _, control := range controls {
		args = append(args, control.name+"="+control.address)
	}
	remote := "bash -c '" + strings.ReplaceAll(practiceScript, "'", `'\''`) + "' practice '" + strings.Join(args, "' '") + "'"
	dir := stateDir(in.label)
	cmd := stoppable(ctx, "ssh", append(sshOptions(filepath.Join(dir, "access_ed25519"), filepath.Join(dir, "known_hosts")),
		"-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=4", "root@"+host, remote)...)
	var answer, stderr bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(files), &answer, io.MultiWriter(os.Stderr, &stderr)
	say("running the practice's %s through %s", in.recoveryPractice, host)
	if err := cmd.Run(); err != nil {
		err = fmt.Errorf("the practice's %s: %w: %s", in.recoveryPractice, err, bytes.TrimSpace(stderr.Bytes()))
		if ended := cmd.ProcessState.ExitCode(); ended == sshLost || ended == killedBySignal {
			err = fmt.Errorf("%w: its script may still run on %s, with admin keys and both copies in /dev/shm/recovery-practice- until it ends", err, host)
		}
		return nil, err
	}
	return answer.Bytes(), nil
}

// keepPractice writes the marks last, since they say that the preparation is whole.
func keepPractice(dir string, answer []byte, marks practiceMarks) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	archive := tar.NewReader(bytes.NewReader(answer))
	for _, name := range []string{"etcd.snapshot", "openbao.snapshot"} {
		header, err := archive.Next()
		if err != nil || header.Name != name {
			return fmt.Errorf("the jump host sent no %s: %w", name, errors.Join(err, io.ErrUnexpectedEOF))
		}
		content, err := io.ReadAll(archive)
		if err != nil {
			return fmt.Errorf("receiving %s: %w", name, err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			return err
		}
	}
	if err := writeJSON(filepath.Join(dir, practiceMarksFile), marks); err != nil {
		return err
	}
	say("both stores are marked, and their copies are in %s", dir)
	return nil
}

// judgePractice reports every member that is wrong, not the first alone.
func judgePractice(answer []byte, marks practiceMarks, controls []practiceControl) error {
	read := map[string]string{}
	for line := range strings.Lines(string(answer)) {
		if field := strings.Fields(line); len(field) == 4 {
			read[strings.Join(field[:3], " ")] = field[3]
		}
	}
	var wrong []error
	judge := func(member, key string) {
		first, later := read[key+" before"], read[key+" after"]
		switch {
		case first == "" || first == practiceUnread || later == "" || later == practiceUnread:
			wrong = append(wrong, fmt.Errorf("%s could not be read", member))
			return
		case first != marks.First:
			wrong = append(wrong, fmt.Errorf("%s lost the first mark", member))
		}
		if later == marks.Later {
			wrong = append(wrong, fmt.Errorf("%s holds the mark written after the copy", member))
		}
	}
	for _, control := range controls {
		judge(fmt.Sprintf("etcd through %s (%s)", control.name, control.address), "etcd "+control.address)
	}
	for member := range practiceControls {
		name := fmt.Sprintf("openbao-%d", member)
		judge("OpenBao through "+name, "OpenBao "+name)
	}
	if len(wrong) > 0 {
		return errors.Join(wrong...)
	}
	say("every member of both stores holds the first mark and lost the one written after the copy")
	return nil
}
