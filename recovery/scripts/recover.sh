#!/usr/bin/env bash
# Brings etcd and OpenBao back on three new control servers from one snapshot of
# each. It runs on the cluster's helper server, refuses while an old control
# server may be alive, prints each step's time, stops at the first failed check,
# and on every exit deletes the keys and the snapshots it received.
# Usage: recover.sh --dir <new folder in memory> --control <name>=<address> (three times)
#          [--keep <worker>]... [--old <address>]... --api <address>:<port>
#          --talosctl <url> <sha256> --kubectl <url> <sha256>
#   Stdin carries each file as a line "<name> <bytes>" and its content, then the
#   line "end", and stays open. Its end stops the recovery.
#   RECOVERY_WAIT_SECONDS bounds each wait for the cluster, 600 by default.
#   It exits with 3 when both stores are back but it could not delete a folder.
# It exists because a cluster that lost every control server cannot repair
# itself, and typed commands would leave the order and the refusals to memory.
set -euo pipefail
export LC_ALL=C

readonly TALOS_PORT=50000 ETCD_PEER_PORT=2380 MEMBERS=3
readonly LONGEST_KEY_SECONDS=$((8 * 3600)) LONGEST_KEY_HOURS=8
# A wait follows the nodes' heartbeats through watches of at most WATCH_SECONDS each.
readonly WAIT_SECONDS=${RECOVERY_WAIT_SECONDS:-600} WATCH_SECONDS=60
readonly CALL_SECONDS=30 FETCH_SECONDS=300 BOOTSTRAP_SECONDS=1200 OPENBAO_SECONDS=300
readonly NOT_DELETED=3

dir="" api="" names=() addresses=() workers=() olds=()
talosctl_url="" talosctl_sum="" kubectl_url="" kubectl_sum=""
tools="" lifeline="" running="" step="" began=0

parse_args() {
  while [ "$#" -gt 0 ]; do
    case $1 in
      --dir) dir=${2:?}; shift 2 ;;
      --control) names+=("${2%%=*}"); addresses+=("${2#*=}"); shift 2 ;;
      --keep) workers+=("${2:?}"); shift 2 ;;
      --old) olds+=("${2:?}"); shift 2 ;;
      --api) api=${2:?}; shift 2 ;;
      --talosctl) talosctl_url=${2:?} talosctl_sum=${3:?}; shift 3 ;;
      --kubectl) kubectl_url=${2:?} kubectl_sum=${3:?}; shift 3 ;;
      *) fail "it takes the arguments its header names, not $1" ;;
    esac
  done
}

say() { echo "recovery: $*"; }

fail() {
  say "$*"
  exit 1
}

end_step() {
  [ -z "$step" ] || say "$step: $((SECONDS - began)) s"
  step=""
}

start_step() {
  end_step
  step=$1 began=$SECONDS
}

# clean_up deletes first, since the connection that carries its words may be gone, and ends a failure with 1, so that no
# command's own exit code reads as NOT_DELETED or as ssh's 255.
clean_up() {
  local status=$?
  trap '' INT TERM HUP PIPE
  [ -z "$running" ] || { kill "$running" && wait "$running"; } 2> /dev/null || true
  [ -z "$lifeline" ] || kill "$lifeline" 2> /dev/null || true
  rm -rf -- "$dir" ${tools:+"$tools"} || true
  if [ "$status" -ne 0 ]; then
    status=1
    [ -z "$step" ] || say "stopped at \"$step\" after $((SECONDS - began)) s" || true
  fi
  if [ -e "$dir" ]; then
    say "could not delete $dir and this recovery's keys and copies in it" || true
    [ "$status" -ne 0 ] || status=$NOT_DELETED
  fi
  if [ -n "$tools" ] && [ -e "$tools" ]; then
    say "could not delete $tools and the tools in it, which are no secret" || true
    [ "$status" -ne 0 ] || status=$NOT_DELETED
  fi
  exit "$status"
}

# patiently runs a long command so that a signal is answered at once, not when the command ends.
patiently() {
  local seconds=$1 status=0
  shift
  timeout --kill-after=10 "$seconds" "$@" < /dev/null &
  running=$!
  wait "$running" || status=$?
  running=""
  return "$status"
}

# holds_at_a_heartbeat runs a check each time a node's kubelet renews its lease, which each does every ten seconds, and
# returns 1 once the watch ends.
holds_at_a_heartbeat() {
  local until=$((SECONDS + WATCH_SECONDS)) status=1
  exec 5< <(exec timeout "$WATCH_SECONDS" "$tools/kubectl" --kubeconfig "$dir/kubeconfig" -n kube-node-lease get leases --watch-only -o name)
  running=$!
  while [ "$SECONDS" -lt "$until" ] && read -r _ <&5; do
    if "$@"; then
      status=0
      break
    fi
  done
  kill "$running" 2> /dev/null || true
  running=""
  exec 5<&-
  return "$status"
}

# wait_for_api waits a while for the API to report itself ready, since a watch ends when the API restarts.
wait_for_api() {
  patiently "$WATCH_SECONDS" curl --fail --silent --output /dev/null --cacert "$dir/kubernetes-ca.crt" --cert "$dir/kubernetes-admin.crt" --key "$dir/kubernetes-admin.key" \
    --max-time 10 --retry 10 --retry-delay 5 --retry-all-errors "https://$api/readyz" || true
}

wait_until() {
  local until=$((SECONDS + WAIT_SECONDS))
  while ! "$@" && ! holds_at_a_heartbeat "$@"; do
    [ "$SECONDS" -lt "$until" ] || return 1
    wait_for_api
  done
}

receive_files() {
  local name size arrived
  while read -r name size <&3; do
    [ "$name" != end ] || return 0
    head -c "$size" <&3 > "$dir/$name"
    arrived=$(stat -c %s "$dir/$name")
    [ "$arrived" = "$size" ] || fail "only $arrived of $size bytes arrived of $name"
  done
  fail "the connection closed before every file's bytes arrived"
}

# watch_lifeline stops the recovery once stdin ends, which is how the caller interrupts it and how a lost connection shows.
watch_lifeline() {
  { read -r <&3 || true; kill -TERM $$; } > /dev/null 2>&1 &
  lifeline=$!
}

fetch_tool() {
  local name=$1 url=$2 sum=$3
  patiently "$FETCH_SECONDS" curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --connect-timeout 10 --retry 3 --output "$tools/$name" "$url" || fail "could not fetch $name from $url"
  sha256sum --check --status <<< "$sum  $tools/$name" || fail "the $name at $url is not the one this release pins"
  chmod 0700 "$tools/$name"
}

fetch_tools() {
  tools=$(mktemp -d)
  fetch_tool talosctl "$talosctl_url" "$talosctl_sum"
  fetch_tool kubectl "$kubectl_url" "$kubectl_sum"
}

talos() {
  local address=$1
  shift
  timeout "$CALL_SECONDS" "$tools/talosctl" --talosconfig "$dir/talosconfig" -e "$address" -n "$address" "$@"
}

kube() {
  timeout "$CALL_SECONDS" "$tools/kubectl" --kubeconfig "$dir/kubeconfig" "$@"
}

# config_field prints what a talosconfig or a kubeconfig holds as base64.
config_field() { sed -n "s/^ *$2: *//p" "$dir/$1" | base64 -d; }

check_admin_key() {
  local file=$1 certificate
  certificate=$(config_field "$file" "$2") || fail "the admin key in $file cannot be read"
  openssl x509 -noout <<< "$certificate" 2> /dev/null || fail "the admin key in $file cannot be read"
  if openssl x509 -noout -checkend "$LONGEST_KEY_SECONDS" <<< "$certificate" > /dev/null; then
    fail "the admin key in $file stays valid for longer than $LONGEST_KEY_HOURS hours by this server's clock"
  fi
}

# connects speaks plain HTTP, over which curl tells of an open but silent connection as it does not over TLS, and counts
# only a refused (7) or never opened one (28) as none, so that a check that fails hides no old server.
connects() {
  local opened status=0
  opened=$(curl --silent --output /dev/null --write-out '%{time_connect}' --connect-timeout 5 --max-time 10 "http://$1") || status=$?
  case $status in
    7 | 28) [[ $opened == *[1-9]* ]] ;;
    *) [[ $opened == *[1-9]* ]] || say "the check of $1 ended with curl's exit code $status, which counts as an answer" ;;
  esac
}

# api_answers leaves out a connection that closes or stays silent, since a load balancer with no server behind it may
# take one, but counts a certificate it cannot check.
api_answers() {
  local status=0
  curl --silent --output /dev/null --connect-timeout 5 --max-time 20 --cacert "$dir/kubernetes-ca.crt" "https://$api/version" || status=$?
  case $status in
    0) ;;
    7 | 28 | 35 | 52 | 56) return 1 ;;
    *) say "the check of the API at $api ended with curl's exit code $status, which counts as an answer" ;;
  esac
}

# check_new_server reads the server's own answers, since a new server may carry an old one's name and address.
check_new_server() {
  local name=$1 address=$2 server="$1 ($2)" answer
  connects "$address:$TALOS_PORT" || fail "port $TALOS_PORT of $server did not answer from the helper server"
  talos "$address" version > /dev/null || fail "$server gave the cluster's admin key no answer on port $TALOS_PORT (exit code $?)"
  answer=$(talos "$address" get machinetype -o 'jsonpath={.spec}') || answer=""
  [ -n "$answer" ] || fail "could not read the machine type of $server"
  [ "$answer" = controlplane ] || fail "$server is a $answer, not a control server"
  answer=$(talos "$address" get nodename -o 'jsonpath={.spec.nodename}') || fail "could not read the node name of $server"
  [ "$answer" = "$name" ] || fail "the server at $address is $answer, not $name"
  # Nothing answers at a mistyped address either, so api_answers alone would take a live cluster for a lost one.
  answer=$(talos "$address" get apiserverconfig kube-apiserver -o 'jsonpath={.spec.controlPlaneEndpoint}') || answer=""
  [ -n "$answer" ] || fail "could not read the address of the cluster's API on $server"
  [ "$answer" = "https://$api" ] || fail "$server names the cluster's API at $answer, not at the $api you gave"
  answer=$(talos "$address" service etcd | sed -n 's/^STATE *//p') || fail "could not read the state of etcd on $server, which may still be starting, so run the command again in a few minutes"
  case $answer in
    Preparing | Waiting) ;;
    *) fail "etcd on $server is $answer and not waiting to be started, so this is no new server" ;;
  esac
  # A whole listing names the folder itself, as a dot.
  answer=$(talos "$address" ls /var/lib/etcd) || answer=""
  grep -qxF . <<< "$answer" || fail "could not list the etcd data of $server"
  [[ $answer != *member* ]] || fail "$server holds etcd data already, so this is no new server"
}

# check_old_address lets a worker pass, since a worker may hold an address an old control server had.
check_old_address() {
  local address=$1 answer
  connects "$address:$TALOS_PORT" || return 0
  answer=$(talos "$address" get machinetype -o 'jsonpath={.spec}') || answer=""
  [ "$answer" = worker ] || fail "an old control server's address, $address, still answers: ${answer:-it takes a connection and says nothing to the admin key}"
}

find_no_old_server() {
  local i address
  config_field kubeconfig certificate-authority-data > "$dir/kubernetes-ca.crt"
  config_field kubeconfig client-certificate-data > "$dir/kubernetes-admin.crt"
  config_field kubeconfig client-key-data > "$dir/kubernetes-admin.key"
  ! api_answers || fail "the cluster's API at $api answers, so a control server is alive"
  say "no API answers at $api"
  for i in "${!names[@]}"; do
    check_new_server "${names[$i]}" "${addresses[$i]}"
  done
  for address in "${olds[@]}"; do
    check_old_address "$address"
  done
}

restore_etcd() {
  local keep=() name
  for name in "${names[@]}" "${workers[@]}"; do
    keep+=(--keep "$name")
  done
  # The bootstrap script deletes the talosconfig it is given.
  cp "$dir/talosconfig" "$dir/bootstrap-talosconfig"
  patiently "$BOOTSTRAP_SECONDS" env TMPDIR="$dir" PATH="$tools:$PATH" bash "$dir/bootstrap.sh" --node "${addresses[0]}" \
    --talosconfig "$dir/bootstrap-talosconfig" --kubeconfig "$dir/kubeconfig" --recover-from "$dir/etcd.snapshot" "${keep[@]}" ||
    fail "the restore of etcd on ${names[0]} failed, brought no API to $api, left an old Node in place or took longer than $BOOTSTRAP_SECONDS seconds"
}

# full_members also asks each server, since the list keeps a member whose etcd stopped.
full_members() {
  local listed address
  listed=$(talos "${addresses[0]}" etcd members) || { missing="the list of etcd members"; return 1; }
  for address in "${addresses[@]}"; do
    grep -qE "https://${address//./\\.}:$ETCD_PEER_PORT .*false *$" <<< "$listed" || { missing="etcd on $address"; return 1; }
    [ "$(talos "$address" service etcd | sed -n 's/^HEALTH *//p')" = OK ] || { missing="etcd on $address"; return 1; }
  done
}

beat_of() { sed -n "s/^$1 //p"; }

# nodes_ready takes a node for ready only once its heartbeat has moved from the first one read, since the restored copy
# still says how each node was when it was taken.
nodes_ready() {
  local ready heard name beat
  missing="the list of nodes"
  ready=$(kube get nodes -o 'jsonpath={range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}') || return 1
  heard=$(kube -n kube-node-lease get leases -o 'jsonpath={range .items[*]}{.metadata.name} {.spec.renewTime}{"\n"}{end}') || return 1
  if [ -z "$first_heard" ]; then
    first_heard=$heard
    return 1
  fi
  for name in "${names[@]}" "${workers[@]}"; do
    missing="the node $name"
    grep -qxF "$name True" <<< "$ready" || return 1
    beat=$(beat_of "$name" <<< "$heard")
    [ -n "$beat" ] && [ "$beat" != "$(beat_of "$name" <<< "$first_heard")" ] || return 1
  done
}

wait_for_cluster() {
  local missing="" first_heard=""
  wait_until full_members || fail "$missing is no healthy, full member of etcd after $((SECONDS - began)) seconds"
  wait_until nodes_ready || fail "$missing is not ready after $((SECONDS - began)) seconds"
}

# bao runs one bao command in a member's pod, which trusts its own certificate through its environment.
bao() {
  local member=$1
  shift
  kube -n openbao exec "openbao-$member" -c openbao -- bao "$@"
}

# status_of prints a member's status, which bao reports with exit code 2 while the member is sealed.
status_of() { bao "$1" status -format=json 2> "$dir/status-error" || [ "$?" -eq 2 ]; }

why_unread() { tail -n 1 "$dir/status-error"; }

field() { sed -n "s/^ *\"$1\": \"\{0,1\}\([^\",]*\)\"\{0,1\},\{0,1\}$/\1/p"; }

# members_answer sets initialised to what each member with a pod says, and lets a later member have none yet, since
# Kubernetes makes it only once the earlier ones are ready.
members_answer() {
  local pods member
  initialised=()
  pods=$(kube -n openbao get pods -o name) || { missing="the list of OpenBao's pods"; return 1; }
  for ((member = 0; member < MEMBERS; member++)); do
    if grep -qxF "pod/openbao-$member" <<< "$pods"; then
      initialised[member]=$(status_of "$member" | field initialized) || true
      [ -n "${initialised[$member]}" ] || { missing="openbao-$member ($(why_unread))"; return 1; }
    elif [ "$member" -eq 0 ]; then
      missing=openbao-0
      return 1
    fi
  done
}

# members_serve sets active to the member that leads, once all three are unsealed and name the same leader.
members_serve() {
  local member status leader="" named leaders=0
  for ((member = 0; member < MEMBERS; member++)); do
    missing="openbao-$member"
    status=$(status_of "$member") || { missing+=" ($(why_unread))"; return 1; }
    named=$(field leader_address <<< "$status")
    [ "$(field initialized <<< "$status")" = true ] && [ "$(field sealed <<< "$status")" = false ] && [ -n "$named" ] || return 1
    [ "$member" -gt 0 ] || leader=$named
    [ "$named" = "$leader" ] || return 1
    if [ "$(field is_self <<< "$status")" = true ]; then
      active=$member leaders=$((leaders + 1))
    fi
  done
  missing="one leader of OpenBao"
  [ "$leaders" -eq 1 ]
}

wait_for_openbao() {
  local missing=""
  wait_until members_serve || fail "$missing does not serve after $((SECONDS - began)) seconds"
}

# start_empty_openbao sets token to the root token of the empty store, which the restore replaces with the old store's.
start_empty_openbao() {
  local member missing="" initialised=() answer pattern='"root_token": *"([^"]+)"'
  wait_until members_answer || fail "$missing does not answer after $((SECONDS - began)) seconds"
  for ((member = 0; member < MEMBERS; member++)); do
    [ "${initialised[$member]:-false}" = false ] || fail "openbao-$member is initialised already, so it may hold data"
  done
  answer=$(bao 0 operator init -recovery-shares=1 -recovery-threshold=1 -format=json) || fail "openbao-0 did not confirm that it started an empty store, so it may hold one"
  [[ $answer =~ $pattern ]] || fail "OpenBao started without naming its throwaway token"
  token=${BASH_REMATCH[1]}
  wait_for_openbao
}

# load_openbao sends the token and the copy on stdin, so neither is a process's argument or a file in the pod.
load_openbao() {
  local status=0
  { printf '%s\n' "$token"; cat "$dir/openbao.snapshot"; } |
    timeout --kill-after=10 "$OPENBAO_SECONDS" "$tools/kubectl" --kubeconfig "$dir/kubeconfig" -n openbao exec -i "openbao-$active" -c openbao -- \
      sh -c 'read -r BAO_TOKEN; export BAO_TOKEN; exec bao operator raft snapshot restore -force /dev/stdin' &
  running=$!
  wait "$running" || status=$?
  running=""
  [ "$status" -eq 0 ] || fail "openbao-$active did not take the copy"
}

# copy_is_loaded asks OpenBao for the throwaway token, which only the empty store knows, and drops the answer's output,
# which holds the token.
copy_is_loaded() {
  local answer
  missing="which store OpenBao holds"
  if answer=$(printf '%s\n' "$token" | kube -n openbao exec -i "openbao-$active" -c openbao -- \
    sh -c 'read -r BAO_TOKEN; export BAO_TOKEN; exec bao token lookup' 2>&1 > /dev/null); then
    fail "OpenBao still holds the empty store and not the copy"
  fi
  [[ $answer == *"Code: 403"* ]] || { missing+=" ($(tail -n 1 <<< "$answer"))"; return 1; }
}

# restart_openbao goes up from openbao-0, since Kubernetes makes a deleted member again only while the earlier ones are ready.
restart_openbao() {
  local member missing=""
  wait_for_openbao
  for ((member = 0; member < MEMBERS; member++)); do
    patiently "$OPENBAO_SECONDS" "$tools/kubectl" --kubeconfig "$dir/kubeconfig" -n openbao delete pod "openbao-$member" ||
      fail "openbao-$member did not stop"
    wait_for_openbao
  done
  wait_until copy_is_loaded || fail "could not learn $missing after $((SECONDS - began)) seconds"
  say "all three OpenBao members are unsealed, openbao-$active leads them, and they hold the copy"
}

main() {
  local token="" active=0 tool
  parse_args "$@"
  [ -n "$dir" ] && [ "${#names[@]}" -eq "$MEMBERS" ] && [ -n "$api" ] && [ -n "$kubectl_sum" ] && [ -n "$talosctl_sum" ] ||
    fail "it takes the arguments its header names"
  umask 077
  exec 3<&0 < /dev/null
  trap clean_up EXIT
  trap 'exit 130' INT TERM HUP PIPE

  start_step "receive the keys and the copies"
  mkdir -- "$dir"
  # A second login reads it to stop a recovery whose connection was lost.
  echo "$$" > "$dir/pid"
  receive_files
  watch_lifeline
  start_step "fetch the tools"
  for tool in curl openssl sha256sum timeout base64; do
    command -v "$tool" > /dev/null || fail "the helper server has no $tool"
  done
  fetch_tools
  start_step "check the admin keys"
  check_admin_key talosconfig crt
  check_admin_key kubeconfig client-certificate-data
  start_step "look for an old control server"
  find_no_old_server
  start_step "restore etcd"
  restore_etcd
  start_step "wait for every etcd member and node"
  wait_for_cluster
  start_step "start an empty OpenBao"
  start_empty_openbao
  start_step "load the OpenBao copy"
  load_openbao
  start_step "restart the OpenBao members"
  restart_openbao
  end_step
}

main "$@"
