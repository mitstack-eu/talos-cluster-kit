#!/usr/bin/env bash
# Removes the etcd member a lost control-plane node held, then deletes that
# node's Node object, in that order and only once the removal succeeded. It
# leaves both alone once a successor of the same name holds either.
# Usage: MEMBER_HOSTNAME=<lost node> MEMBER_ID=<its etcd member id, empty when the node report lists none> \
#        REPORTED_AT=<when that node report was read, RFC 3339 in UTC> HOST_IP=<this pod's node> \
#        NODE_NAME=<this pod's node name> remove-member.sh
# It exists because a replacement or a restore stalls while a dead node's
# Node object stays, and the etcd member must go first so the cluster never
# counts a member whose node is already forgotten.
set -euo pipefail

fail() {
  echo "remove-member: $*" >&2
  exit 1
}

# member_id <hostname> prints the etcd member id that hostname holds, or nothing.
member_id() {
  talosctl -n "$HOST_IP" etcd members | awk -v host="$1" 'NR > 1 && $3 == host { print $2 }'
}

main() {
  : "${MEMBER_HOSTNAME:?names the lost node}" "${HOST_IP:?names the node this pod runs on}" "${NODE_NAME:?names the node this pod runs on}"
  [ "$MEMBER_HOSTNAME" != "$NODE_NAME" ] || fail "refusing to remove $MEMBER_HOSTNAME, the node this Job runs on"
  : "${MEMBER_ID?names the etcd member the lost node held}" "${REPORTED_AT:?names when the node report was read}"

  local id found uid created heard
  id=$(member_id "$MEMBER_HOSTNAME")
  found=$(kubectl get node "$MEMBER_HOSTNAME" --ignore-not-found \
    -o jsonpath='{.metadata.uid} {.metadata.creationTimestamp} {.status.conditions[?(@.type=="Ready")].lastHeartbeatTime}')
  read -r uid created heard <<<"$found"
  if [ -n "$id" ] && [ "$id" != "$MEMBER_ID" ]; then
    echo "remove-member: left $MEMBER_HOSTNAME alone, which holds etcd member $id and not the lost node's \"$MEMBER_ID\""
    return
  fi
  # A kubelet that has written no heartbeat yet is judged by the creation of its Node object.
  if [[ "$heard" > "$REPORTED_AT" || "$created" > "$REPORTED_AT" ]]; then
    echo "remove-member: left $MEMBER_HOSTNAME alone, whose kubelet wrote to its Node object after $REPORTED_AT, when the lost node was read off"
    return
  fi

  if [ -z "$id" ]; then
    echo "remove-member: no etcd member is named $MEMBER_HOSTNAME"
  else
    talosctl -n "$HOST_IP" etcd remove-member "$id"
    echo "remove-member: removed etcd member $id of $MEMBER_HOSTNAME"
  fi
  if [ -z "$uid" ]; then
    echo "remove-member: no Node object is named $MEMBER_HOSTNAME"
    return
  fi
  printf '{"apiVersion":"v1","kind":"DeleteOptions","preconditions":{"uid":"%s"}}' "$uid" |
    kubectl delete --raw "/api/v1/nodes/$MEMBER_HOSTNAME" -f -
  echo "remove-member: deleted the Node $MEMBER_HOSTNAME"
}

main "$@"
