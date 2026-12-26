#!/usr/bin/env bash
# Takes the Cloud worker NODE out of the cluster for its replacement or removal, one STEP at a time. "drain" evicts
# every pod but a DaemonSet's under the pods' disruption budgets and ends naming the budget that holds one; with
# IDLE_ONLY=true it first cordons NODE and, while a pod that is not the cluster's own runs there, uncordons it and fails
# naming that pod. "remove-node" releases each claim on a local volume of NODE, whose data goes with its server, then
# deletes the Node object, and leaves both alone when a kubelet wrote to the object after LISTED_AT.
# Usage: STEP=drain|remove-node NODE=<worker> NODE_NAME=<this pod's node> JOB=<this Job> JOB_NAMESPACE=<its namespace>
#   ATTEMPTS=<the Job's attempts> DRAIN_TIMEOUT=<one attempt's drain> SERVICE_ACCOUNT_DIR=<the pod's token>
#   [IDLE_ONLY=true] [LISTED_AT=<when NODE's server was listed off or gone, for remove-node>] worker-job.sh
# It exists because a replacement must not strand a pod: a released claim lets its workload make a new one on another
# node and fill it from its own copies, where a claim left bound would hold its pod to a volume that is gone.
set -euo pipefail

fail() {
  echo "$STEP: $*" >&2
  exit 1
}

# budget_of <namespace> <pod> prints the cause the API gives for refusing a dry-run eviction of the pod, nothing when
# it allows the eviction or the pod is gone, and fails on any other answer, so no refusal reads as a budget's absence.
budget_of() {
  local answer verdict
  answer=$(curl -sS --connect-timeout 5 --max-time 30 --cacert "$SERVICE_ACCOUNT_DIR/ca.crt" \
    -H "Authorization: Bearer $(cat "$SERVICE_ACCOUNT_DIR/token")" -H 'Content-Type: application/json' -X POST \
    --data "{\"apiVersion\":\"policy/v1\",\"kind\":\"Eviction\",\"metadata\":{\"name\":\"$2\",\"namespace\":\"$1\"}}" \
    "https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT/api/v1/namespaces/$1/pods/$2/eviction?dryRun=All") ||
    fail "the dry-run eviction of pod $1/$2 got no answer"
  verdict=$(jq -r --arg pod "$1/$2" 'if .code == 429 then [.details.causes[]? | select(.reason == "DisruptionBudget") | .message] | first // empty
    elif .status == "Success" or .code == 404 then empty
    else error("the dry-run eviction of pod \($pod) was answered \(.code // "with no code"): \(.message // "")") end' <<<"$answer" 2>&1) ||
    fail "${verdict#jq: error (at <stdin>:*): }"
  printf '%s\n' "$verdict"
}

drain() {
  if kubectl drain "$NODE" --ignore-daemonsets --delete-emptydir-data --force --timeout="$DRAIN_TIMEOUT"; then
    return 0
  fi
  local failed pods pod cause named=""
  # An attempt that cannot read its Job's count takes itself for the last, since a cordon left on would outlive the Job.
  failed=$(kubectl get job "$JOB" -n "$JOB_NAMESPACE" -o jsonpath='{.status.failed}') || failed=$((ATTEMPTS - 1))
  if [ $((${failed:-0} + 1)) -ge "$ATTEMPTS" ]; then
    kubectl uncordon "$NODE" >/dev/null
  fi
  pods=$(kubectl get pods -A --field-selector "spec.nodeName=$NODE" -o json |
    jq -r '.items[] | select(all(.metadata.ownerReferences[]?; .kind != "DaemonSet")) | "\(.metadata.namespace)/\(.metadata.name)"')
  for pod in $pods; do
    cause=$(budget_of "${pod%%/*}" "${pod#*/}")
    if [ -n "$cause" ]; then
      echo "drain: pod $pod waits on a disruption budget in namespace ${pod%%/*}: $cause" >&2
      named=yes
    fi
  done
  [ -n "$named" ] || fail "kubectl drain of $NODE failed, and no disruption budget refuses a pod left on it"
  exit 1
}

# keep_busy runs before any eviction, and the cordon comes before the read, so no pod can land between the two. A pod is
# the cluster's own by its namespace and its controller's kind, as the kit's report reader judges it, so the drain and
# the scaling agree.
keep_busy() {
  local busy
  kubectl cordon "$NODE" >/dev/null
  if ! busy=$(kubectl get pods -A --field-selector "spec.nodeName=$NODE" -o json |
    jq -r '.items[] | select(.status.phase != "Succeeded" and .status.phase != "Failed")
      | select(.metadata.namespace != "kube-system")
      | select([.metadata.ownerReferences[]? | select(.controller == true) | .kind] | .[0] | . != "DaemonSet" and . != "Node")
      | "\(.metadata.namespace)/\(.metadata.name)"' | paste -sd, -); then
    kubectl uncordon "$NODE" >/dev/null
    fail "could not read the pods on $NODE, so it was given back undrained"
  fi
  if [ -n "$busy" ]; then
    kubectl uncordon "$NODE" >/dev/null
    fail "kept $NODE, which runs $busy, a pod that is not the cluster's own"
  fi
}

# claims_on_local_volumes prints the namespace, name and uid of each claim on a local volume of NODE.
claims_on_local_volumes() {
  kubectl get pv -o json | jq -r --arg node "$NODE" '.items[]
    | select(.spec.claimRef != null and (.spec.local != null or .spec.hostPath != null))
    | select([.spec.nodeAffinity.required.nodeSelectorTerms[]?.matchExpressions[]?
        | select(.key == "kubernetes.io/hostname") | .values[]] == [$node])
    | "\(.spec.claimRef.namespace) \(.spec.claimRef.name) \(.spec.claimRef.uid)"'
}

# release_claims <claims> deletes each claim claims_on_local_volumes printed, and the pods on NODE that mount it.
release_claims() {
  local namespace claim uid current pods pod
  while read -r namespace claim uid; do
    [ -n "$namespace" ] || continue
    current=$(kubectl get pvc "$claim" -n "$namespace" -o jsonpath='{.metadata.uid}' --ignore-not-found)
    # A claim made anew under the same name belongs to the workload's new copy, which this step leaves alone.
    [ -z "$current" ] || [ "$current" = "$uid" ] || continue
    [ -z "$current" ] || kubectl delete pvc "$claim" -n "$namespace" --wait=false
    pods=$(kubectl get pods -n "$namespace" -o json | jq -r --arg claim "$claim" --arg node "$NODE" '.items[]
      | select((.spec.nodeName // $node) == $node and any(.spec.volumes[]?; .persistentVolumeClaim.claimName == $claim))
      | .metadata.name')
    for pod in $pods; do
      kubectl delete pod "$pod" -n "$namespace" --wait=false
    done
  done <<<"$1"
}

# remove_node lists the claims before it judges the Node object, so none of them is a successor's. The kubelet writes a
# heartbeat as it registers or takes over an object of its name, and one with none yet is judged by its creation.
remove_node() {
  local claims found uid created heard
  claims=$(claims_on_local_volumes)
  found=$(kubectl get node "$NODE" --ignore-not-found \
    -o jsonpath='{.metadata.uid} {.metadata.creationTimestamp} {.status.conditions[?(@.type=="Ready")].lastHeartbeatTime}')
  read -r uid created heard <<<"$found"
  if [[ "$heard" > "$LISTED_AT" || "$created" > "$LISTED_AT" ]]; then
    echo "remove-node: left $NODE alone, whose kubelet wrote to its Node object after $LISTED_AT, when its server was listed off or gone"
    return
  fi
  release_claims "$claims"
  [ -n "$uid" ] || return 0
  printf '{"apiVersion":"v1","kind":"DeleteOptions","preconditions":{"uid":"%s"}}' "$uid" | kubectl delete --raw "/api/v1/nodes/$NODE" -f -
}

[ "$NODE" != "$NODE_NAME" ] || fail "refused, since this pod runs on $NODE, the node it acts on"
case "$STEP" in
  drain)
    [ "${IDLE_ONLY:-}" != true ] || keep_busy
    drain
    ;;
  remove-node) remove_node ;;
  *) fail "no such step" ;;
esac
