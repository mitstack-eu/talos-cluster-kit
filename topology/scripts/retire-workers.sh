#!/usr/bin/env bash
# Retires, one at a time once WORKER_IMAGE names a worker image, each Cloud worker the autoscaler does not keep: one
# booted from another image, or one outside the groups NODE_GROUPS lists. It cordons the worker, waits until no job runs
# there, drains it, deletes its server with HCLOUD_TOKEN and then its Node object. A worker without the burst label
# first releases its anchor in ANCHOR_NAMESPACE, relabelling ANCHOR_LABEL so the anchor's Deployment orders a
# replacement worker, and is cordoned and drained only while STEADY_MIN other Cloud workers without the burst label are
# Ready, schedulable and untainted; otherwise it stays, uncordoned, until a node event shows more. Each run deletes the
# released anchors on every worker but the one it retires. Before any of that, it removes each group's worker that is
# not Ready: the Node object at once when its server is gone, and otherwise its server and then its Node object once it
# has not been Ready for READY_WITHIN_SECONDS, with no cordon or drain, since no kubelet runs its pods. It runs again on
# every node event and when such a worker reaches that bound, and a failed read, drain or deletion ends the run, so the
# Deployment starts it again and the next run picks up where this one stopped.
# Usage: HCLOUD_TOKEN=<token> WORKER_IMAGE=<snapshot ID, or empty> SERVER_SELECTOR=<label>=<value>,... \
#   NODE_GROUPS="<group>=<zone>=<steady|burst>=<server type> ..." DRAIN_TIMEOUT=<duration> STEADY_MIN=<count> \
#   READY_WITHIN_SECONDS=<seconds> ANCHOR_NAMESPACE=<namespace> ANCHOR_LABEL=<label key> retire-workers.sh
# It exists because an Update that brings a new worker image would otherwise wait on every old worker's jobs, which
# can outlast the time the platform gives a subscription to settle, and because a pool runs no cloud controller that
# would remove a lost worker, whose Node object would otherwise hold its pods and halt the autoscaler.
set -euo pipefail

: "${HCLOUD_TOKEN:?is the token the autoscaler orders servers with}" "${WORKER_IMAGE?names the current worker image, empty while none stands}" \
  "${SERVER_SELECTOR:?selects every Cloud worker of the cluster}" "${NODE_GROUPS:?names each group the autoscaler keeps}" \
  "${DRAIN_TIMEOUT:?bounds a drain}" "${STEADY_MIN:?counts the steady workers the pool keeps}" \
  "${READY_WITHIN_SECONDS:?bounds how long a worker may go without being Ready}" \
  "${ANCHOR_NAMESPACE:?holds the anchors}" "${ANCHOR_LABEL:?marks each anchor}"

readonly api=https://api.hetzner.cloud/v1 group_label=hcloud/node-group burst_label=mitstack.dev/burst released=released
removed_server=false wake=""

fail() {
  echo "retire-workers: $*" >&2
  exit 1
}

# hetzner <curl arguments> calls Hetzner with the token in a config, so no process listing shows it.
hetzner() {
  curl -sS --proto =https --config <(printf 'header = "Authorization: Bearer %s"\n' "$HCLOUD_TOKEN") "$@"
}

# list_servers prints the cluster's Cloud workers as Hetzner lists them on one page, and fails past one page, since no
# pool holds that many.
list_servers() {
  local selector servers next
  selector=$(jq -rn --arg s "$SERVER_SELECTOR" '$s | @uri') || fail "cannot encode the server selector $SERVER_SELECTOR"
  servers=$(hetzner --fail "$api/servers?label_selector=$selector&per_page=50") ||
    fail "cannot read the cluster's Cloud workers from Hetzner"
  next=$(jq -r '.meta.pagination.next_page // empty' <<<"$servers") || fail "cannot read the Cloud workers Hetzner listed"
  [ -z "$next" ] || fail "Hetzner lists more than 50 Cloud workers on one page, more than any pool holds"
  printf '%s' "$servers"
}

groups_json() {
  local entry
  for entry in $NODE_GROUPS; do printf '%s\n' "${entry%%=*}"; done | jq -R . | jq -sc .
}

# busy prints each pod on node that runs a job, so a drain would cut it short: an unfinished pod outside kube-system
# that a Job or a runner owns, or that nothing owns but an anchor, which a release leaves with no owner.
busy() {
  kubectl get pods --all-namespaces --field-selector "spec.nodeName=$1" --output json |
    jq -r --arg anchors "$ANCHOR_NAMESPACE" --arg anchor "$ANCHOR_LABEL" '.items[] | select(.metadata.namespace != "kube-system" and .status.phase != "Succeeded" and .status.phase != "Failed")
      | select(.metadata.namespace != $anchors or .metadata.labels[$anchor] == null)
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

# burst_member <nodes> <servers> <node> succeeds when node or its server, as nodes and servers list them, carries the
# burst label, so its retirement leaves every steady worker standing; the server's label holds before the node's is set.
burst_member() {
  local value
  value=$(jq -r --argjson servers "$2" --arg n "$3" --arg key "$burst_label" '
      [(.items[] | select(.metadata.name == $n) | .metadata.labels[$key]), ($servers.servers[] | select(.name == $n) | .labels[$key])]
      | any(. == "true")' <<<"$1") || fail "cannot read the labels of $3"
  [ "$value" = true ]
}

# covered <nodes> <servers> <node> succeeds when STEADY_MIN Cloud workers but node, as nodes lists them, are Ready,
# schedulable, free of a NoSchedule or NoExecute taint and without the burst label.
covered() {
  local count
  count=$(jq -r --argjson servers "$2" --arg pick "$3" --arg key "$burst_label" '
      ([$servers.servers[].name]) as $named
      | [.items[]
        | .metadata.name as $n
        | select($n != $pick and ($named | index($n)) != null)
        | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))
        | select((.spec.unschedulable // false) | not)
        | select(all(.spec.taints[]?; .effect != "NoSchedule" and .effect != "NoExecute"))
        | select((.metadata.labels[$key] // "") != "true")]
      | length' <<<"$1") || fail "cannot count the steady workers beside $3"
  [ "$count" -ge "$STEADY_MIN" ]
}

# release <node> relabels the anchor on node, so its Deployment starts a replacement, which only a steady worker no
# other anchor holds takes, and the autoscaler orders one for it.
release() {
  kubectl label pods --namespace "$ANCHOR_NAMESPACE" --selector "$ANCHOR_LABEL,$ANCHOR_LABEL!=$released" \
    --field-selector "spec.nodeName=$1" --overwrite "$ANCHOR_LABEL=$released" >/dev/null || fail "cannot release the anchor on $1"
}

# settle <node, or empty> deletes the released anchors on every worker but node, whose retirement no longer holds them,
# so none keeps a worker the autoscaler would remove.
settle() {
  local scope=()
  [ -z "$1" ] || scope=(--field-selector "spec.nodeName!=$1")
  kubectl delete pods --namespace "$ANCHOR_NAMESPACE" --selector "$ANCHOR_LABEL=$released" --wait=false "${scope[@]}" >/dev/null ||
    fail "cannot delete the released anchors"
}

# hold <nodes> <node> leaves node schedulable, uncordoning it when an earlier run cordoned it, until a node event shows
# more steady workers beside it.
hold() {
  local cordoned
  cordoned=$(jq -r --arg n "$2" '[.items[] | select(.metadata.name == $n) | .spec.unschedulable // false] | any' <<<"$1") ||
    fail "cannot read whether $2 is cordoned"
  if [ "$cordoned" = true ]; then
    kubectl uncordon "$2" >/dev/null || fail "cannot uncordon $2"
  fi
  echo "retire-workers: $2 stays until $STEADY_MIN other steady workers are Ready and schedulable"
}

# retire <id> <node> <nodes> <servers> empties and deletes node, never leaving fewer than STEADY_MIN steady workers
# Ready and schedulable, and fails when node stays.
retire() {
  local id=$1 node=$2 nodes=$3 servers=$4 steady=true status
  echo "retire-workers: retiring $node"
  burst_member "$nodes" "$servers" "$node" && steady=false
  if [ "$steady" = true ]; then
    release "$node"
    covered "$nodes" "$servers" "$node" || { hold "$nodes" "$node"; return 1; }
  fi
  kubectl cordon "$node" >/dev/null || fail "cannot cordon $node"
  wait_idle "$node"
  if [ "$steady" = true ]; then
    servers=$(list_servers) || exit 1
    nodes=$(kubectl get nodes --output json) || fail "cannot read the cluster's nodes"
    covered "$nodes" "$servers" "$node" || { hold "$nodes" "$node"; return 1; }
  fi
  kubectl drain "$node" --ignore-daemonsets --delete-emptydir-data --force --timeout="$DRAIN_TIMEOUT" >/dev/null ||
    fail "cannot drain $node, so its server stays until the next start"
  remove "$id" "$node"
  echo "retire-workers: retired $node"
}

# remove <id> <node> deletes node's server, which Hetzner may already have let go, and then its Node object.
remove() {
  local status
  status=$(hetzner --output /dev/null --write-out '%{http_code}' --request DELETE "$api/servers/$1") ||
    fail "cannot reach Hetzner to delete the server $1 of $2"
  case "$status" in
    2??|404) ;;
    *) fail "Hetzner answered $status to the deletion of the server $1 of $2" ;;
  esac
  kubectl delete node "$2" --ignore-not-found >/dev/null || fail "cannot delete the Node object of $2"
}

# lost <nodes> <servers> <groups> <now> prints a line for each group's worker that is not Ready: "gone <node>" when its
# server is gone, "dead <node> <id>" once it has not been Ready for READY_WITHIN_SECONDS, from its Ready condition's
# last change or, with none, its registration, and "wait <node> <seconds>" for the time it has left until then.
lost() {
  jq -r --argjson servers "$2" --argjson groups "$3" --argjson now "$4" --argjson within "$READY_WITHIN_SECONDS" '
      ([$servers.servers[] | {key: .name, value: .id}] | from_entries) as $ids
      | .items[]
      | .metadata.name as $n
      | select(any($groups[]; . as $g | $n | startswith($g + "-") and (ltrimstr($g + "-") | test("^[0-9a-f]+$"))))
      | ([.status.conditions[]? | select(.type == "Ready")] | first) as $ready
      | select(($ready.status // "") != "True")
      | if $ids[$n] == null then "gone \($n)"
        else (($ready.lastTransitionTime // .metadata.creationTimestamp) | fromdateiso8601) as $since
        | if $now - $since >= $within then "dead \($n) \($ids[$n])" else "wait \($n) \($since + $within - $now)" end
        end' <<<"$1"
}

# remove_lost <nodes> <servers> <groups> removes each worker lost lists as gone or dead, sets removed_server when it
# deleted a server, and sets wake to the seconds until the next waiting worker turns dead, or empty when none waits.
remove_lost() {
  local now lines kind node rest
  removed_server=false wake=""
  now=$(date +%s) || fail "cannot read the clock"
  lines=$(lost "$1" "$2" "$3" "$now") || fail "cannot read which workers are not Ready"
  while read -r kind node rest; do
    case "$kind" in
      gone)
        kubectl delete node "$node" --ignore-not-found >/dev/null || fail "cannot delete the Node object of $node"
        echo "retire-workers: deleted the Node object of $node, whose server is gone" ;;
      dead)
        remove "$rest" "$node"
        removed_server=true
        echo "retire-workers: removed $node, not Ready for ${READY_WITHIN_SECONDS} seconds" ;;
      wait)
        if [ -z "$wake" ] || [ "$rest" -lt "$wake" ]; then wake=$rest; fi ;;
    esac
  done <<<"$lines"
}

# pass removes the lost workers, then retires the first worker by name the autoscaler does not keep, and fails when
# none is left to retire or the first must stay; a pass that deleted a lost worker's server ends there, so the next
# reads the cluster afresh.
pass() {
  local servers nodes groups pick=""
  servers=$(list_servers) || exit 1
  nodes=$(kubectl get nodes --output json) || fail "cannot read the cluster's nodes"
  groups=$(groups_json) || fail "cannot read the groups NODE_GROUPS lists"
  remove_lost "$nodes" "$servers" "$groups"
  [ "$removed_server" = false ] || return 0
  if [ -n "$WORKER_IMAGE" ]; then
    pick=$(jq -r --argjson image "$WORKER_IMAGE" --argjson groups "$groups" --arg key "$group_label" '
        [.servers[] | select((.image.id // 0) != $image or ((.labels[$key] // "") as $g | $groups | index($g)) == null)]
        | sort_by(.name) | first // empty | "\(.id) \(.name)"' <<<"$servers") || fail "cannot read the Cloud workers Hetzner listed"
  fi
  settle "${pick#* }"
  [ -n "$pick" ] || return 1
  retire "${pick%% *}" "${pick#* }" "$nodes" "$servers"
}

# await waits for the next node event, or until the next waiting worker turns dead, since a lost kubelet sends none.
await() {
  local timeout=() status=0
  [ -z "$wake" ] || timeout=(-t "$wake")
  read -r "${timeout[@]}" -u "$node_events" _ || status=$?
  # read exits above 128 when its timeout passes, and 1 when the watch ends.
  [ "$status" -eq 0 ] || [ "$status" -gt 128 ] || fail "the node watch ended"
}

exec {node_events}< <(kubectl get nodes --watch-only --output name)
while :; do
  while pass; do :; done
  await
done
