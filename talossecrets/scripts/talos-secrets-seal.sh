#!/usr/bin/env bash
# Derives the cluster's Talos secrets bundle from this control-plane node's configuration, encrypts it to the recipient
# key, and writes only the PGP message to the ConfigMap the push CronJob commits it from.
# Usage: talos-secrets-seal.sh, with the variables main names set as the CronJob mitstack-talos-secrets-seal sets them.
# It exists so the bundle leaves the cluster only as a PGP message, made by a pod that never holds the write key, with
# the configuration and the bundle kept in the pod's memory.
set -euo pipefail

work=""

say() {
  echo "talos-secrets-seal: $*" >&2
}

fail() {
  say "$*"
  exit 1
}

remove_work() {
  if [ -n "$work" ]; then
    rm -rf "$work"
  fi
}

read_configuration() {
  local node=$MITSTACK_NODE_ADDRESS
  talosctl --talosconfig "$TALOSCONFIG" -e "$node" -n "$node" get machineconfig v1alpha1 -o 'jsonpath={.spec}' \
    > "$work/controlplane.yaml" 2> "$work/talosctl.log" ||
    fail "reading the configuration of $node through the Talos API failed: $(tail -n 3 "$work/talosctl.log")"
}

# seal pipes the bundle straight into gpg, so it never reaches a file, and prints none of talosctl's output, which may
# quote the configuration.
seal() {
  local statuses
  set +e
  talosctl gen secrets --from-controlplane-config "$work/controlplane.yaml" -o - 2> /dev/null |
    gpg --batch --quiet --armor --recipient-file "$MITSTACK_RECIPIENT_FILE" --encrypt > "$work/message" 2> "$work/gpg.log"
  statuses=("${PIPESTATUS[@]}")
  set -e
  rm -f "$work/controlplane.yaml"
  if [ "${statuses[1]}" -ne 0 ]; then
    fail "gpg cannot encrypt to the recipient key, so nothing was written: $(tail -n 3 "$work/gpg.log")"
  fi
  if [ "${statuses[0]}" -ne 0 ]; then
    fail "deriving the secrets bundle from the configuration of $MITSTACK_NODE_ADDRESS failed with exit ${statuses[0]}, so nothing was written"
  fi
}

write_message() {
  jq -n --rawfile message "$work/message" --arg item "$MITSTACK_FILE" '{data: {($item): $message}}' > "$work/patch.json"
  kubectl patch configmap "$MITSTACK_CONFIGMAP" --namespace "$MITSTACK_NAMESPACE" --type merge --patch-file "$work/patch.json" \
    > /dev/null 2> "$work/kubectl.log" ||
    fail "writing the message to the ConfigMap $MITSTACK_CONFIGMAP failed: $(tail -n 3 "$work/kubectl.log")"
}

main() {
  if [ -s "$MITSTACK_SEALED_FILE" ]; then
    say "the ConfigMap $MITSTACK_CONFIGMAP holds the sealed bundle already, so this Job changes nothing"
    return 0
  fi
  umask 077
  mkdir -p "$GNUPGHOME"
  work=$(mktemp -d)
  trap remove_work EXIT
  read_configuration
  seal
  write_message
  say "wrote the Talos secrets bundle, a PGP message to the recipient key, to the ConfigMap $MITSTACK_CONFIGMAP"
}

main "$@"
