#!/usr/bin/env bash
# Once every node TOPOLOGY_NODES names has joined, labels each with its zone and TOPOLOGY_REGION under the field manager
# TOPOLOGY_FIELD_MANAGER, labels each of TOPOLOGY_BURST_NODES a burst node and takes the label off every other, then
# lifts STARTUP_TAINT from each node it names and from each other node carrying a zone the kit's labellers did not set,
# and names each node that keeps the taint for want of a zone. While a named node has not joined, it labels and lifts
# nothing and fails on a last line naming that node. Once every node is labelled, it evicts from each burst node every
# pod whose placement refuses a burst node. An eviction a disruption budget holds is retried by the next run, which
# this one fails for on a last line naming the first such pod, its burst node and the budget; a pod already gone counts
# as moved; any other failure ends the run.
# Usage: TOPOLOGY_NODES="<node>=<zone> ..." TOPOLOGY_REGION=<region> TOPOLOGY_FIELD_MANAGER=<manager> \
#   STARTUP_TAINT=<key> SERVICE_ACCOUNT_DIR=<the pod's token> [TOPOLOGY_BURST_NODES="<node> ..."] label-nodes.sh
# It exists because every Cloud node boots one shared Talos configuration, which cannot name each node's own zone or
# whether the Cloud pool counts it among its minimum, and a pod that spreads by zone placed while some node has no zone
# counts too few zones and can never be spread again.
set -euo pipefail

: "${TOPOLOGY_NODES:?names each node and its zone}" "${TOPOLOGY_REGION:?names the region}" \
  "${TOPOLOGY_FIELD_MANAGER:?names the field manager}" "${STARTUP_TAINT:?names the taint a node joins with}"

readonly burst_label=mitstack.dev/burst
held=""

is_burst() {
  case " ${TOPOLOGY_BURST_NODES:-} " in *" $1 "*) return 0 ;; esac
  return 1
}

# refusing_pods prints the namespace and name of each pod in the pod list on stdin that runs on, and every required
# node affinity term of which keeps it off, a burst node.
refusing_pods() {
  jq -r --arg key "$burst_label" '.items[]
    | select(.metadata.deletionTimestamp == null and (.status.phase | IN("Succeeded", "Failed") | not))
    | select((.spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms // []) as $terms
      | ($terms | length) > 0 and all($terms[]; any(.matchExpressions[]?; .key == $key and .operator == "DoesNotExist")))
    | "\(.metadata.namespace) \(.metadata.name)"'
}

# budget_of <namespace> <pod> prints the cause the API gives for refusing a dry-run eviction of the pod, since kubectl's
# refusal names no budget, nothing when it allows the eviction or the pod is gone, and fails on any other answer.
budget_of() {
  local answer verdict
  answer=$(curl -sS --connect-timeout 5 --max-time 30 --cacert "$SERVICE_ACCOUNT_DIR/ca.crt" \
    -H "Authorization: Bearer $(cat "$SERVICE_ACCOUNT_DIR/token")" -H 'Content-Type: application/json' -X POST \
    --data "{\"apiVersion\":\"policy/v1\",\"kind\":\"Eviction\",\"metadata\":{\"name\":\"$2\",\"namespace\":\"$1\"}}" \
    "https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT/api/v1/namespaces/$1/pods/$2/eviction?dryRun=All") ||
    { echo "label-nodes: the dry-run eviction of pod $1/$2 got no answer" >&2; exit 1; }
  verdict=$(jq -r --arg pod "$1/$2" 'if .code == 429 then [.details.causes[]? | select(.reason == "DisruptionBudget") | .message] | first // empty
    elif .status == "Success" or .code == 404 then empty
    else error("the dry-run eviction of pod \($pod) was answered \(.code // "with no code"): \(.message // "")") end' <<<"$answer" 2>&1) ||
    { echo "label-nodes: ${verdict#jq: error (at <stdin>:*): }" >&2; exit 1; }
  printf '%s\n' "$verdict"
}

evict() {
  local node=$1 namespace=$2 name=$3 body err cause
  body=$(jq -n --arg namespace "$namespace" --arg name "$name" \
    '{apiVersion: "policy/v1", kind: "Eviction", metadata: {name: $name, namespace: $namespace}}')
  if err=$(kubectl create --raw "/api/v1/namespaces/$namespace/pods/$name/eviction" -f - <<<"$body" 2>&1 >/dev/null); then
    echo "label-nodes: evicted $namespace/$name from burst node $node"
    return
  fi
  case $err in
    *"(NotFound): pods \"$name\" not found"*)
      echo "label-nodes: $namespace/$name left burst node $node before its eviction" ;;
    *TooManyRequests*)
      echo "label-nodes: $namespace/$name stays on burst node $node until its disruption budget allows: $err" >&2
      cause=$(budget_of "$namespace" "$name")
      [ -n "$held" ] || held="pod $namespace/$name stays on burst node $node until a later run evicts it: ${cause:-$err}" ;;
    *)
      echo "label-nodes: cannot evict $namespace/$name from burst node $node: $err" >&2
      exit 1 ;;
  esac
}

evict_refusing() {
  local node=$1 pods namespace name
  if ! pods=$(kubectl get pods -A --field-selector "spec.nodeName=$node" -o json); then
    echo "label-nodes: cannot read the pods on burst node $node" >&2
    exit 1
  fi
  pods=$(refusing_pods <<<"$pods")
  while read -r namespace name; do
    if [ -n "$namespace" ]; then
      evict "$node" "$namespace" "$name"
    fi
  done <<<"$pods"
}

# lift <node> <index> removes STARTUP_TAINT at index of the node's taints, only while it is still there, through the API
# rather than kubectl patch, which reads the node first, and this labeller may read only the nodes it names.
lift() {
  local answer refusal
  answer=$(curl -sS --connect-timeout 5 --max-time 30 --cacert "$SERVICE_ACCOUNT_DIR/ca.crt" \
    -H "Authorization: Bearer $(cat "$SERVICE_ACCOUNT_DIR/token")" -H 'Content-Type: application/json-patch+json' -X PATCH \
    --data "[{\"op\":\"test\",\"path\":\"/spec/taints/$2/key\",\"value\":\"$STARTUP_TAINT\"},{\"op\":\"remove\",\"path\":\"/spec/taints/$2\"}]" \
    "https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT/api/v1/nodes/$1") ||
    { echo "label-nodes: the lift of the taint $STARTUP_TAINT from $1 got no answer" >&2; exit 1; }
  if ! jq -e '.kind == "Node"' <<<"$answer" >/dev/null 2>&1; then
    refusal=$(jq -r '"\(.code // "no code") \(.message // "" | .[:120])"' <<<"$answer" 2>/dev/null) || refusal="an answer that is no JSON"
    echo "label-nodes: cannot lift the taint $STARTUP_TAINT from $1: ${refusal:-an empty answer}" >&2
    exit 1
  fi
  echo "label-nodes: lifted the taint $STARTUP_TAINT from $1"
}

# tainted prints, for each node in the node list on stdin that carries STARTUP_TAINT, "lift <node> <index of the taint>"
# when its zone is known and no labeller of the kit set it, which leaves a node the autoscaler's labeller is lifting to
# that labeller, or "unzoned <node>" when the node has no zone.
tainted() {
  jq -r --arg key "$STARTUP_TAINT" --arg manager "$TOPOLOGY_FIELD_MANAGER" --arg named "$TOPOLOGY_NODES" '
    ($named | [splits(" ") | select(. != "") | split("=")[0]]) as $named
    | .items[]
    | .metadata.name as $node
    | ((.spec.taints // []) | to_entries | map(select(.value.key == $key)) | first | .key) as $at
    | select($at != null)
    | if any($named[]; . == $node) then "lift \($node) \($at)"
      elif any(.metadata.managedFields[]?; .manager == $manager
        and .fieldsV1."f:metadata"."f:labels"."f:topology.kubernetes.io/zone" != null) then empty
      elif .metadata.labels["topology.kubernetes.io/zone"] then "lift \($node) \($at)"
      else "unzoned \($node)" end'
}

if ! nodes=$(kubectl get nodes --show-managed-fields -o json); then
  echo "label-nodes: cannot list the nodes" >&2
  exit 1
fi
missing=$(jq -r --arg named "$TOPOLOGY_NODES" \
  '[$named | splits(" ") | select(. != "") | split("=")[0]] - [.items[].metadata.name] | first // empty' <<<"$nodes")
if [ -n "$missing" ]; then
  echo "label-nodes: $missing has not joined, so no node is labelled and each keeps the taint $STARTUP_TAINT" >&2
  exit 1
fi

joined_burst=()
for pair in $TOPOLOGY_NODES; do
  node=${pair%%=*}
  zone=${pair#*=}
  burst="$burst_label-"
  is_burst "$node" && burst="$burst_label=true"
  kubectl label node "$node" --overwrite --field-manager="$TOPOLOGY_FIELD_MANAGER" \
    "topology.kubernetes.io/zone=$zone" "topology.kubernetes.io/region=$TOPOLOGY_REGION" "$burst"
  if is_burst "$node"; then
    joined_burst+=("$node")
  fi
done

lifts=$(tainted <<<"$nodes")
while read -r verdict node at; do
  case $verdict in
    lift) lift "$node" "$at" ;;
    unzoned)
      echo "label-nodes: $node carries the taint $STARTUP_TAINT and no zone, so it keeps the taint" ;;
  esac
done <<<"$lifts"

for node in "${joined_burst[@]}"; do
  evict_refusing "$node"
done

if [ -n "$held" ]; then
  echo "label-nodes: $held" >&2
  exit 1
fi
