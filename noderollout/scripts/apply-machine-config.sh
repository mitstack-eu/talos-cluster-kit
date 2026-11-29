#!/usr/bin/env bash
# Gives each node of one zone the machine configuration this release renders for it, without a reboot, then the Talos
# release the kit pins, through the installer its platform takes, one node at a time and the control-plane nodes first.
# Usage: RELEASE=<the release's digest> ZONE=<zone> TALOS_VERSION=<vX.Y.Z> INSTALLERS="<platform>=<image> ..." \
#        [NODE_WAIT_SECONDS=300] [UPGRADE_WAIT_SECONDS=900] apply-machine-config.sh
# It exists because a node keeps the configuration and the Talos it was installed with until something changes them,
# and a release that changes a setting a node takes only at reboot, or a node no installer is pinned for, must stop the
# zone before any node changes.
set -euo pipefail
shopt -s inherit_errexit

annotation=mitstack.dev/machine-config
zone_label=topology.kubernetes.io/zone
node_wait=${NODE_WAIT_SECONDS:-300}
upgrade_wait=${UPGRADE_WAIT_SECONDS:-900}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
  echo "apply-machine-config: $*" >&2
  exit 1
}

# refuse exits with the code the Job's pod failure policy fails the Job on, since a retry renders the same refusal.
refuse() {
  echo "apply-machine-config: $*" >&2
  exit 3
}

# pending prints "<name> <address> <control|worker> <config> <talos>" for each node of the zone not at the release or
# not at the Talos release, the control-plane nodes first, where config and talos read "behind" or "current", with "-"
# for a node that lists no address, since read would take an empty field from the next one.
pending() {
  timeout "$node_wait" kubectl get nodes -o json >"$work/nodes.json" ||
    fail "listing the nodes failed or did not answer within ${node_wait}s"
  jq -e --arg zone_label "$zone_label" --arg zone "$ZONE" \
    'any(.items[]; (.metadata.labels[$zone_label] // "") == $zone)' "$work/nodes.json" >/dev/null || fail "no node carries $zone_label=$ZONE, so no node of the zone is given $RELEASE"
  jq -r --arg annotation "$annotation" --arg release "$RELEASE" --arg zone_label "$zone_label" --arg zone "$ZONE" \
    --arg os "Talos ($TALOS_VERSION)" '
    [.items[] | select((.metadata.labels[$zone_label] // "") == $zone) | {
      name: .metadata.name,
      address: ([.status.addresses[]? | select(.type == "InternalIP") | .address | select(. != "")] | first // "-"),
      role: (if .metadata.labels | has("node-role.kubernetes.io/control-plane") then "control" else "worker" end),
      config: (if (.metadata.annotations[$annotation] // "") == $release then "current" else "behind" end),
      talos: (if (.status.nodeInfo.osImage // "") == $os then "current" else "behind" end)
    }] | sort_by(.role != "control", .name)[] | select(.config == "behind" or .talos == "behind")
    | "\(.name) \(.address) \(.role) \(.config) \(.talos)"
  ' "$work/nodes.json"
}

# control_plane_addresses prints the address of every control-plane node, comma-separated as talosctl takes them, and
# fails on a node that lists none, since etcd read without its member would read healthy.
control_plane_addresses() {
  jq -r '[.items | sort_by(.metadata.name)[] | select(.metadata.labels | has("node-role.kubernetes.io/control-plane"))
    | ([.status.addresses[]? | select(.type == "InternalIP") | .address | select(. != "")] | first) as $address
    | $address // error("the control-plane node \(.metadata.name) lists no internal address to read etcd at")]
    | join(",")' "$work/nodes.json"
}

render() {
  local name=$1 address=$2 status=0
  timeout "$node_wait" talosctl -n "$address" get machineconfig v1alpha1 -o 'jsonpath={.spec}' >"$work/$name.running" ||
    fail "reading the configuration $name runs failed or did not answer within ${node_wait}s"
  machine-config --release "$RELEASE" <"$work/$name.running" >"$work/$name.yaml" 2>"$work/$name.err" || status=$?
  case $status in
    0) ;;
    3) refuse "$name at $address: $(cat "$work/$name.err"), so no node changes" ;;
    *) fail "rendering the configuration of $name failed: $(cat "$work/$name.err")" ;;
  esac
  rm -f "$work/$name.running"
}

# choose_installer leaves the node's installer in a file for upgrade_talos, since every node's platform is judged before
# any node of the zone changes.
choose_installer() {
  local name=$1 address=$2 platform pair
  platform=$(timeout "$node_wait" talosctl -n "$address" get platformmetadata -o 'jsonpath={.spec.platform}') ||
    fail "reading the platform of $name failed or did not answer within ${node_wait}s"
  for pair in $INSTALLERS; do
    if [ "${pair%%=*}" = "$platform" ]; then
      printf '%s\n' "${pair#*=}" >"$work/$name.installer"
      return
    fi
  done
  refuse "$name at $address runs on the platform \"$platform\", for which the kit pins no installer, so no node changes"
}

# etcd_healthy counts each control-plane node unhealthy until Talos's watch, which prints each field of an event on a
# line of its own, reads its etcd healthy, so a node the watch never names stops the Job after NODE_WAIT_SECONDS.
etcd_healthy() {
  local fd pid node event healthy left
  local -A unhealthy=()
  for node in ${1//,/ }; do unhealthy[$node]=1; done
  exec {fd}< <(exec talosctl -n "$1" get service etcd --watch -o 'jsonpath={.node}{.event}{.spec.healthy}')
  pid=$!
  local deadline=$((SECONDS + node_wait))
  while [ "${#unhealthy[@]}" -gt 0 ] && left=$((deadline - SECONDS)) && [ "$left" -gt 0 ] &&
    read -r -t "$left" -u "$fd" node && read -r -t "$left" -u "$fd" event && read -r -t "$left" -u "$fd" healthy; do
    if [ "$event" != destroyed ] && [ "$healthy" = true ]; then unset "unhealthy[$node]"; else unhealthy[$node]=1; fi
  done
  kill "$pid" 2>/dev/null || true
  exec {fd}<&-
  printf '%s\n' "${!unhealthy[@]}" >"$work/unhealthy.txt"
  [ "${#unhealthy[@]}" -eq 0 ]
}

apply_config() {
  local name=$1 address=$2
  timeout "$node_wait" talosctl -n "$address" apply-config --mode no-reboot --file "$work/$name.yaml" ||
    fail "applying the configuration to $name failed or did not answer within ${node_wait}s"
  rm -f "$work/$name.yaml"
  kubectl wait --for="jsonpath={.metadata.annotations.mitstack\.dev/machine-config}=$RELEASE" --timeout="${node_wait}s" \
    "node/$name" >/dev/null || fail "$name does not name $RELEASE within ${node_wait}s of taking the configuration"
}

# upgrade_talos waits for the node to serve first, since a Job a reboot restarted finds its node mid-upgrade, and leaves
# a node that then reads the Talos release as it is.
upgrade_talos() {
  local name=$1 address=$2 os="Talos ($TALOS_VERSION)" installer running
  installer=$(cat "$work/$name.installer")
  kubectl wait --for=condition=Ready --timeout="${upgrade_wait}s" "node/$name" >/dev/null ||
    fail "$name does not read Ready within ${upgrade_wait}s, so its Talos stays as it is"
  running=$(timeout "$node_wait" kubectl get "node/$name" -o 'jsonpath={.status.nodeInfo.osImage}') ||
    fail "reading the Talos release of $name failed or did not answer within ${node_wait}s, so its Talos stays as it is"
  [ "$running" != "$os" ] || return 0
  timeout "$node_wait" talosctl -n "$address" upgrade --image "$installer" --wait=false >/dev/null ||
    fail "upgrading the Talos of $name to $installer failed or did not answer within ${node_wait}s, so it keeps its running release"
  kubectl wait --for="jsonpath={.status.nodeInfo.osImage}=$os" --timeout="${upgrade_wait}s" "node/$name" >/dev/null ||
    fail "$name does not run $TALOS_VERSION within ${upgrade_wait}s of its upgrade"
}

main() {
  : "${RELEASE:?names the release each node takes}"
  : "${ZONE:?names the zone whose nodes change}"
  : "${TALOS_VERSION:?names the Talos release each node takes}"
  : "${INSTALLERS:?names the installer of each platform}"
  local nodes name address role config talos control_planes
  nodes=$(pending)
  if [ -z "$nodes" ]; then
    echo "apply-machine-config: every node of $ZONE runs $RELEASE on Talos $TALOS_VERSION"
    return
  fi
  control_planes=$(control_plane_addresses) || fail "no node changes"
  [ -n "$control_planes" ] || fail "the cluster lists no control-plane node to read etcd from"
  while read -r -u 3 name address role config talos; do
    [ "$address" != - ] || fail "$name lists no internal address to reach its Talos API at"
    [ "$config" = current ] || render "$name" "$address"
    [ "$talos" = current ] || choose_installer "$name" "$address"
  done 3<<<"$nodes"
  while read -r -u 3 name address role config talos; do
    etcd_healthy "$control_planes" ||
      fail "etcd does not read healthy on $(sort "$work/unhealthy.txt" | paste -sd,), so $name keeps its configuration and its Talos"
    [ "$config" = current ] || apply_config "$name" "$address"
    [ "$talos" = current ] || upgrade_talos "$name" "$address"
    kubectl wait --for=condition=Ready --timeout="${node_wait}s" "node/$name" >/dev/null ||
      fail "$name does not read Ready within ${node_wait}s of naming $RELEASE on Talos $TALOS_VERSION"
    echo "apply-machine-config: the $role node $name runs $RELEASE on Talos $TALOS_VERSION"
  done 3<<<"$nodes"
}

main "$@"
