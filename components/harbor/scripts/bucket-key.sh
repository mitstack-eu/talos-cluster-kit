#!/usr/bin/env bash
# Hands the bucket key the lease wrote to Harbor's registry with its expiry, then restarts the registry, once it is
# deployed, so it signs with that key.
# Usage: MITSTACK_BUCKET_KEY_DIR=<dir holding accessKey, secretKey and expiresAt> MITSTACK_HARBOR_NAMESPACE=<namespace>
#   MITSTACK_HARBOR_KEY_SECRET=<Secret the registry reads> MITSTACK_HARBOR_REGISTRY=<Deployment> bucket-key.sh
# It exists so Harbor stores its layers with a leased key that the key CronJob replaces before it lapses.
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

# A lease that found the registry's key lasting writes none.
if [ ! -s "$MITSTACK_BUCKET_KEY_DIR/accessKey" ]; then
  echo "harbor bucket key: the lease wrote no key, so the registry keeps the key it has"
  exit 0
fi

# The patch reaches kubectl on its standard input, so the key never shows in a process list.
patch=$(jq -cn --rawfile access "$MITSTACK_BUCKET_KEY_DIR/accessKey" --rawfile secret "$MITSTACK_BUCKET_KEY_DIR/secretKey" \
  --rawfile expires "$MITSTACK_BUCKET_KEY_DIR/expiresAt" '{metadata: {annotations: {"mitstack.dev/lease-expires-at": $expires}},
    data: {REGISTRY_STORAGE_S3_ACCESSKEY: ($access | @base64), REGISTRY_STORAGE_S3_SECRETKEY: ($secret | @base64)}}') ||
  fail "the leased key cannot be read"
kubectl -n "$MITSTACK_HARBOR_NAMESPACE" patch secret "$MITSTACK_HARBOR_KEY_SECRET" --type merge --patch-file /dev/stdin <<<"$patch" ||
  fail "the Secret $MITSTACK_HARBOR_KEY_SECRET cannot take the key"
registry=$(kubectl -n "$MITSTACK_HARBOR_NAMESPACE" get deployment "$MITSTACK_HARBOR_REGISTRY" --ignore-not-found -o name) ||
  fail "the registry's Deployment cannot be read"
if [ -z "$registry" ]; then
  echo "harbor bucket key: the registry starts on the newly leased key"
  exit 0
fi
kubectl -n "$MITSTACK_HARBOR_NAMESPACE" rollout restart "deployment/$MITSTACK_HARBOR_REGISTRY" ||
  fail "the registry cannot be restarted onto the key"
echo "harbor bucket key: the registry restarts onto the newly leased key"
