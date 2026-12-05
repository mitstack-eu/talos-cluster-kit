#!/usr/bin/env bash
# Retires, one at a time, each Cloud worker the autoscaler does not keep: one booted from an image other than
# WORKER_IMAGE, or one outside the groups NODE_GROUPS lists. It cordons the worker, waits until no job runs there,
# drains it, deletes its server with HCLOUD_TOKEN and then its Node object. It also deletes the Node object of a group's
# worker whose server is gone once that node reads not Ready. It runs again on every node event, and a failed read,
# drain or deletion ends the run, so the Deployment starts it again and the next run picks up where this one stopped.
# Usage: HCLOUD_TOKEN=<token> WORKER_IMAGE=<snapshot ID, or empty> SERVER_SELECTOR=<label>=<value>,... \
#   NODE_GROUPS="<group>=<zone>=<steady|burst> ..." DRAIN_TIMEOUT=<duration> retire-workers.sh
# It exists because an Update that brings a new worker image would otherwise wait on every old worker's jobs, which
# can outlast the time the platform gives a subscription to settle; here the replacement runs on after it settles.
set -euo pipefail

: "${HCLOUD_TOKEN:?is the token the autoscaler orders servers with}" "${WORKER_IMAGE?names the current worker image, empty while none stands}" \
  "${SERVER_SELECTOR:?selects every Cloud worker of the cluster}" "${NODE_GROUPS:?names each group the autoscaler keeps}" \
  "${DRAIN_TIMEOUT:?bounds a drain}"

readonly api=https://api.hetzner.cloud/v1 group_label=hcloud/node-group

fail() {
  echo "retire-workers: $*" >&2
  exit 1
}

# hetzner <curl arguments> calls Hetzner with the token in a config, so no process listing shows it.
hetzner() {
  curl -sS --proto =https --config <(printf 'header = "Authorization: Bearer %s"\n' "$HCLOUD_TOKEN") "$@"
}

groups_json() {
  local entry
  for entry in $NODE_GROUPS; do printf '%s\n' "${entry%%=*}"; done | jq -R . | jq -sc .
}

# busy prints each pod on node that runs a job, so a drain would cut it short: an unfinished pod outside kube-system
# that a Job or a runner owns, or that nothing owns.
busy() {
  kubectl get pods --all-namespaces --field-selector "spec.nodeName=$1" --output json |
    jq -r '.items[] | select(.metadata.namespace != "kube-system" and .status.phase != "Succeeded" and .status.phase != "Failed")
      | select(([.metadata.ownerReferences[]? | select(.controller) | .kind] | first) as $k | $k == null or $k == "Job" or $k == "EphemeralRunner")
      | .metadata.namespace + "/" + .metadata.name'
}

# wait_idle waits until no job runs on node, woken by the node's pod events rather than a clock.
wait_idle() {
  local node=$1 jobs events
  jobs=$(busy "$node") || fail "cannot read the pods on $node"
  [ -n "$jobs" ] || return 0
  echo "retire-workers: $node waits on $(tr '\n' ' ' <<<"$jobs")"
  exec {events}< <(kubectl get pods --all-namespaces --field-selector "spec.nodeName=$node" --watch-only --output name)
  while :; do
    jobs=$(busy "$node") || fail "cannot read the pods on $node"
    [ -n "$jobs" ] || { exec {events}<&-; return 0; }
    read -r -u "$events" _ || fail "the pod watch on $node ended while it ran a job"
  done
}

retire() {
  local id=$1 node=$2 status
  echo "retire-workers: retiring $node"
  kubectl cordon "$node" >/dev/null || fail "cannot cordon $node"
  wait_idle "$node"
  kubectl drain "$node" --ignore-daemonsets --delete-emptydir-data --force --timeout="$DRAIN_TIMEOUT" >/dev/null ||
    fail "cannot drain $node, so its server stays until the next start"
  status=$(hetzner --output /dev/null --write-out '%{http_code}' --request DELETE "$api/servers/$id") ||
    fail "cannot reach Hetzner to delete the server $id of $node"
  case "$status" in
    2??|404) ;;
    *) fail "Hetzner answered $status to the deletion of the server $id of $node" ;;
  esac
  kubectl delete node "$node" --ignore-not-found >/dev/null || fail "cannot delete the Node object of $node"
  echo "retire-workers: retired $node"
}

# pass deletes the Node object of each group's worker whose server is gone, then retires the first worker by name the
# autoscaler does not keep, and fails when none is left to retire.
pass() {
  local selector servers next nodes groups stale node pick
  selector=$(jq -rn --arg s "$SERVER_SELECTOR" '$s | @uri') || fail "cannot encode the server selector $SERVER_SELECTOR"
  servers=$(hetzner --fail "$api/servers?label_selector=$selector&per_page=50") ||
    fail "cannot read the cluster's Cloud workers from Hetzner"
  next=$(jq -r '.meta.pagination.next_page // empty' <<<"$servers") || fail "cannot read the Cloud workers Hetzner listed"
  [ -z "$next" ] || fail "Hetzner lists more than 50 Cloud workers on one page, more than any pool holds"
  nodes=$(kubectl get nodes --output json) || fail "cannot read the cluster's nodes"
  groups=$(groups_json) || fail "cannot read the groups NODE_GROUPS lists"
  stale=$(jq -r --argjson servers "$servers" --argjson groups "$groups" '
      ([$servers.servers[].name]) as $named
      | .items[]
      | .metadata.name as $n
      | select(any($groups[]; . as $g | $n | startswith($g + "-") and (ltrimstr($g + "-") | test("^[0-9a-f]+$"))))
      | select(($named | index($n)) == null)
      | select(any(.status.conditions[]?; .type == "Ready" and .status == "True") | not)
      | $n' <<<"$nodes") || fail "cannot read the cluster's nodes"
  for node in $stale; do
    kubectl delete node "$node" --ignore-not-found >/dev/null || fail "cannot delete the Node object of $node"
    echo "retire-workers: deleted the Node object of $node, whose server is gone"
  done
  [ -n "$WORKER_IMAGE" ] || return 1
  pick=$(jq -r --argjson image "$WORKER_IMAGE" --argjson groups "$groups" --arg key "$group_label" '
      [.servers[] | select((.image.id // 0) != $image or ((.labels[$key] // "") as $g | $groups | index($g)) == null)]
      | sort_by(.name) | first // empty | "\(.id) \(.name)"' <<<"$servers") || fail "cannot read the Cloud workers Hetzner listed"
  [ -n "$pick" ] || return 1
  retire "${pick%% *}" "${pick#* }"
}

exec {node_events}< <(kubectl get nodes --watch-only --output name)
while :; do
  while pass; do :; done
  read -r -u "$node_events" _ || fail "the node watch ended"
done
