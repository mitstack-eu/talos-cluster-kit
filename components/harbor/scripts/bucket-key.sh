#!/usr/bin/env bash
# Hands the bucket key the lease wrote to Harbor's registry, then restarts the registry so it signs with that key.
# Usage: MITSTACK_BUCKET_KEY_DIR=<dir holding accessKey and secretKey> MITSTACK_HARBOR_NAMESPACE=<namespace>
#   MITSTACK_HARBOR_KEY_SECRET=<Secret the registry reads> MITSTACK_HARBOR_REGISTRY=<Deployment> bucket-key.sh
# It exists so Harbor stores its layers with a key that lives twelve hours, replaced every six.
set -euo pipefail
shopt -s inherit_errexit

# The last line of the log is the failed pod's message, which the node report carries.
fail() {
  printf 'harbor bucket key: %s\n' "$*" >&2
  exit 1
}

for name in MITSTACK_BUCKET_KEY_DIR MITSTACK_HARBOR_NAMESPACE MITSTACK_HARBOR_KEY_SECRET MITSTACK_HARBOR_REGISTRY; do
  [ -n "${!name:-}" ] || fail "$name is not set"
done

# The patch reaches kubectl on its standard input, so the key never shows in a process list.
patch=$(jq -cn --rawfile access "$MITSTACK_BUCKET_KEY_DIR/accessKey" --rawfile secret "$MITSTACK_BUCKET_KEY_DIR/secretKey" \
  '{data: {REGISTRY_STORAGE_S3_ACCESSKEY: ($access | @base64), REGISTRY_STORAGE_S3_SECRETKEY: ($secret | @base64)}}') ||
  fail "the leased key cannot be read"
kubectl -n "$MITSTACK_HARBOR_NAMESPACE" patch secret "$MITSTACK_HARBOR_KEY_SECRET" --type merge --patch-file /dev/stdin <<<"$patch" ||
  fail "the Secret $MITSTACK_HARBOR_KEY_SECRET cannot take the key"
kubectl -n "$MITSTACK_HARBOR_NAMESPACE" rollout restart "deployment/$MITSTACK_HARBOR_REGISTRY" ||
  fail "the registry cannot be restarted onto the key"
echo "harbor bucket key: the registry restarts onto the newly leased key"
