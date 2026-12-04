#!/usr/bin/env bash
# Watches the cluster's nodes and labels each that joins with STARTUP_TAINT with the zone, TOPOLOGY_REGION and the kind
# of the autoscaler group its name starts with, under the field manager TOPOLOGY_FIELD_MANAGER, then lifts the taint.
# A node of no group keeps its taint and is named. A failed label ends the run with the taint kept, and so does the end
# of the watch, so the Deployment starts the labeller again and the new watch lists every node first.
# Usage: STARTUP_TAINT=<key> TOPOLOGY_REGION=<region> TOPOLOGY_FIELD_MANAGER=<manager> \
#   NODE_GROUPS="<group>=<zone>=<steady|burst> ..." label-joined.sh
# It exists because every server the autoscaler orders boots one shared worker image, which cannot name the zone or
# the kind of the group it was ordered for.
set -euo pipefail

: "${STARTUP_TAINT:?names the taint a worker joins with}" "${TOPOLOGY_REGION:?names the region}" \
  "${TOPOLOGY_FIELD_MANAGER:?names the field manager}" "${NODE_GROUPS:?names each group, its zone and its kind}"

readonly burst_label=mitstack.dev/burst

# group_of <node> prints the zone and the kind of the group the provider named node after, its name, a hyphen and
# hexadecimal digits, and fails for a node of no group.
group_of() {
  local entry group rest
  for entry in $NODE_GROUPS; do
    group=${entry%%=*}
    rest=${1#"$group"-}
    if [ "$rest" != "$1" ] && [[ $rest =~ ^[0-9a-f]+$ ]]; then
      printf '%s\n' "${entry#*=}"
      return 0
    fi
  done
  return 1
}

label_joined() {
  local node taints found kind zone burst
  while read -r node taints; do
    [ -n "$node" ] || continue
    case " $taints " in *" $STARTUP_TAINT "*) ;; *) continue ;; esac
    if ! found=$(group_of "$node"); then
      echo "label-joined: $node belongs to none of the autoscaler's groups, so it keeps the taint $STARTUP_TAINT" >&2
      continue
    fi
    zone=${found%%=*} kind=${found#*=}
    burst="$burst_label-"
    [ "$kind" = burst ] && burst="$burst_label=true"
    kubectl label node "$node" --overwrite --field-manager="$TOPOLOGY_FIELD_MANAGER" \
      "topology.kubernetes.io/zone=$zone" "topology.kubernetes.io/region=$TOPOLOGY_REGION" "$burst" >/dev/null ||
      { echo "label-joined: cannot label $node, so it keeps the taint $STARTUP_TAINT until the next start" >&2; exit 1; }
    kubectl taint node "$node" "$STARTUP_TAINT:NoSchedule-" >/dev/null ||
      { echo "label-joined: cannot lift the taint $STARTUP_TAINT from $node" >&2; exit 1; }
    echo "label-joined: labelled $node $kind in $zone and lifted its taint"
  done
}

while :; do
  label_joined < <(kubectl get nodes --watch --output 'jsonpath={.metadata.name}{" "}{.spec.taints[*].key}{"\n"}')
  wait "$!" || { echo "label-joined: the node watch ended with status $?" >&2; exit 1; }
done
