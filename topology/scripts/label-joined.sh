#!/usr/bin/env bash
# Watches the cluster's nodes and, for each that joins with STARTUP_TAINT, sets the provider ID and the created time
# of the Hetzner server of its autoscaler group named after it, labels it with the zone, TOPOLOGY_REGION and the
# group's kind under the field manager TOPOLOGY_FIELD_MANAGER, a steady worker with its server type as the steady label
# and a burst worker with the burst label, then lifts the taint. It reads the node's taints again
# first, since an event read before the lift still shows the taint. A node of no group, or with no single server of
# its group named after it, keeps its taint and is named. A failed read, lookup, provider ID or label ends the run with
# the taint kept, and so does the end of the watch, so the Deployment starts the labeller again and the new watch
# lists every node first.
# Usage: HCLOUD_TOKEN=<token> STARTUP_TAINT=<key> TOPOLOGY_REGION=<region> TOPOLOGY_FIELD_MANAGER=<manager> \
#   NODE_GROUPS="<group>=<zone>=<steady|burst>=<server type> ..." label-joined.sh
# It exists because every server the autoscaler orders boots one shared worker image, which cannot name the zone or
# the kind of the group it was ordered for, nor give the kubelet the server's ID the autoscaler matches a node by.
set -euo pipefail

: "${HCLOUD_TOKEN:?is the token the autoscaler orders servers with}" "${STARTUP_TAINT:?names the taint a worker joins with}" \
  "${TOPOLOGY_REGION:?names the region}" "${TOPOLOGY_FIELD_MANAGER:?names the field manager}" \
  "${NODE_GROUPS:?names each group, its zone, its kind and its server type}"

readonly burst_label=mitstack.dev/burst steady_label=mitstack.dev/steady group_label=hcloud/node-group \
  created_annotation=mitstack.dev/server-created

# group_of <node> prints the group the provider named node after, its name, a hyphen and hexadecimal digits, with its
# zone and kind, as NODE_GROUPS lists it, and fails for a node of no group.
group_of() {
  local entry group rest
  for entry in $NODE_GROUPS; do
    group=${entry%%=*}
    rest=${1#"$group"-}
    if [ "$rest" != "$1" ] && [[ $rest =~ ^[0-9a-f]+$ ]]; then
      printf '%s\n' "$entry"
      return 0
    fi
  done
  return 1
}

# patch_of <node> <group> prints the patch that gives node the ID of group's one server named node and, as the
# annotation created_annotation, the time Hetzner created it, and nothing unless Hetzner holds exactly one such server;
# the token goes to curl in a config, so no process listing shows it.
patch_of() {
  local found
  found=$(curl -fsS --proto =https --config <(printf 'header = "Authorization: Bearer %s"\n' "$HCLOUD_TOKEN") \
    "https://api.hetzner.cloud/v1/servers?name=$1") || return 1
  jq -c --arg node "$1" --arg group "$2" --arg key "$group_label" --arg created "$created_annotation" \
    '[.servers[] | select(.name == $node and .labels[$key] == $group and (.id | type) == "number")]
      | if length == 1 then {metadata: {annotations: {($created): .[0].created}}, spec: {providerID: "hcloud://\(.[0].id)"}}
        else empty end' <<<"$found"
}

label_joined() {
  local node provider taints held found group zone kind server_type patch kind_labels
  while IFS='|' read -r node provider taints; do
    [ -n "$node" ] || continue
    case " $taints " in *" $STARTUP_TAINT "*) ;; *) continue ;; esac
    if ! found=$(group_of "$node"); then
      echo "label-joined: $node belongs to none of the autoscaler's groups, so it keeps the taint $STARTUP_TAINT" >&2
      continue
    fi
    IFS='=' read -r group zone kind server_type <<<"$found"
    held=$(kubectl get node "$node" --ignore-not-found --output 'jsonpath={.spec.taints[*].key}') ||
      { echo "label-joined: cannot read the taints of $node, so it keeps the taint $STARTUP_TAINT until the next start" >&2; exit 1; }
    case " $held " in *" $STARTUP_TAINT "*) ;; *) continue ;; esac
    if [ -z "$provider" ]; then
      patch=$(patch_of "$node" "$group") ||
        { echo "label-joined: cannot read the server named $node from Hetzner, so it keeps the taint $STARTUP_TAINT until the next start" >&2; exit 1; }
      if [ -z "$patch" ]; then
        echo "label-joined: no server of the group $group is named $node, so it keeps the taint $STARTUP_TAINT" >&2
        continue
      fi
      kubectl patch node "$node" --type=merge --field-manager="$TOPOLOGY_FIELD_MANAGER" --patch "$patch" >/dev/null ||
        { echo "label-joined: cannot set the provider ID of $node, so it keeps the taint $STARTUP_TAINT until the next start" >&2; exit 1; }
    fi
    kind_labels=("$burst_label-" "$steady_label=$server_type")
    [ "$kind" = burst ] && kind_labels=("$burst_label=true" "$steady_label-")
    kubectl label node "$node" --overwrite --field-manager="$TOPOLOGY_FIELD_MANAGER" \
      "topology.kubernetes.io/zone=$zone" "topology.kubernetes.io/region=$TOPOLOGY_REGION" "${kind_labels[@]}" >/dev/null ||
      { echo "label-joined: cannot label $node, so it keeps the taint $STARTUP_TAINT until the next start" >&2; exit 1; }
    kubectl taint node "$node" "$STARTUP_TAINT:NoSchedule-" >/dev/null ||
      { echo "label-joined: cannot lift the taint $STARTUP_TAINT from $node" >&2; exit 1; }
    echo "label-joined: labelled $node $kind in $zone and lifted its taint"
  done
}

while :; do
  label_joined < <(kubectl get nodes --watch --output 'jsonpath={.metadata.name}{"|"}{.spec.providerID}{"|"}{.spec.taints[*].key}{"\n"}')
  wait "$!" || { echo "label-joined: the node watch ended with status $?" >&2; exit 1; }
done
