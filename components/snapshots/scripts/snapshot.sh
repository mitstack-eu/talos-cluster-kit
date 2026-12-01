#!/usr/bin/env bash
# Saves one etcd or OpenBao snapshot to the cluster's backup bucket under the Job's prefix, then deletes the Job's
# snapshots older than the days it keeps, which the bucket's versioning keeps as hidden versions.
# Usage: MITSTACK_SNAPSHOT_OF=etcd|openbao MITSTACK_SNAPSHOT_PREFIX=<prefix> MITSTACK_SNAPSHOT_KEEP_DAYS=<days>
#   MITSTACK_BUCKET=<name> MITSTACK_BUCKET_REGION=<region> MITSTACK_BUCKET_ENDPOINT=<https URL>
#   MITSTACK_BUCKET_KEY_DIR=<dir holding accessKey and secretKey> snapshot.sh
# It exists so a lost cluster's etcd and OpenBao can be restored from a copy no older than an hour.
set -euo pipefail

say() { printf '%s\n' "$*"; }

# The last line of the log is the failed pod's message, which the node report carries.
fail() {
  say "snapshot: $*" >&2
  exit 1
}

for name in MITSTACK_SNAPSHOT_OF MITSTACK_SNAPSHOT_PREFIX MITSTACK_SNAPSHOT_KEEP_DAYS MITSTACK_BUCKET \
  MITSTACK_BUCKET_REGION MITSTACK_BUCKET_ENDPOINT MITSTACK_BUCKET_KEY_DIR; do
  [ -n "${!name:-}" ] || fail "$name is not set"
done
[[ $MITSTACK_SNAPSHOT_KEEP_DAYS =~ ^[1-9][0-9]*$ ]] || fail "MITSTACK_SNAPSHOT_KEEP_DAYS is $MITSTACK_SNAPSHOT_KEEP_DAYS, not a number of days"

# credentials prints the curl config line holding the bucket's key, which curl reads on its standard input so the key
# never shows in a process list.
credentials() {
  local access secret
  access=$(<"$MITSTACK_BUCKET_KEY_DIR/accessKey") || fail "the bucket's access key cannot be read"
  secret=$(<"$MITSTACK_BUCKET_KEY_DIR/secretKey") || fail "the bucket's secret key cannot be read"
  [[ $access$secret =~ ^[A-Za-z0-9._~+/=-]+$ ]] || fail "the bucket's key holds a character a curl config line cannot carry"
  printf 'user = "%s:%s"\n' "$access" "$secret"
}

uri() { jq -rn --arg v "$1" '$v | @uri'; }

# s3 sends method to path in the bucket, signed with the bucket's key, and prints the answer's body, failing with the
# bucket's status and error code on any answer but a success.
s3() {
  local method=$1 path=$2 answer code body reason
  shift 2
  answer=$(credentials | curl -sS --proto '=https' --tlsv1.2 --connect-timeout 10 --max-time 900 -K - \
    --aws-sigv4 "aws:amz:$MITSTACK_BUCKET_REGION:s3" -X "$method" -w '\n%{http_code}' "$@" \
    "${MITSTACK_BUCKET_ENDPOINT%/}/$MITSTACK_BUCKET/$path") || fail "the bucket did not answer $method $path"
  code=${answer##*$'\n'}
  body=${answer%$'\n'*}
  if [[ $code != 2[0-9][0-9] ]]; then
    reason=$(sed -n 's:.*<Code>\([^<]*\)</Code>.*:\1:p' <<<"$body" | head -n 1)
    fail "the bucket answered $code to $method $path: ${reason:-no error code}"
  fi
  printf '%s' "$body"
}

take_etcd() {
  [ -n "${HOST_IP:-}" ] || fail "HOST_IP is not set"
  talosctl -n "$HOST_IP" etcd snapshot "$1" > /dev/null || fail "Talos took no etcd snapshot on $HOST_IP"
}

take_openbao() {
  local login token code
  for name in MITSTACK_OPENBAO_ADDR MITSTACK_OPENBAO_ROLE MITSTACK_OPENBAO_CA MITSTACK_OPENBAO_JWT_FILE; do
    [ -n "${!name:-}" ] || fail "$name is not set"
  done
  login=$(jq -cn --arg role "$MITSTACK_OPENBAO_ROLE" --rawfile jwt "$MITSTACK_OPENBAO_JWT_FILE" \
    '{role: $role, jwt: ($jwt | rtrimstr("\n"))}' |
    curl -sS --proto '=https' --tlsv1.2 --cacert "$MITSTACK_OPENBAO_CA" --connect-timeout 10 --max-time 60 \
      -w '\n%{http_code}' -X POST --data-binary @- "$MITSTACK_OPENBAO_ADDR/v1/auth/kubernetes/login") ||
    fail "OpenBao did not answer the login of the role $MITSTACK_OPENBAO_ROLE"
  code=${login##*$'\n'}
  [ "$code" = 200 ] || fail "OpenBao answered $code to the login of the role $MITSTACK_OPENBAO_ROLE"
  token=$(jq -er '.auth.client_token' <<<"${login%$'\n'*}") || fail "OpenBao's login answer holds no token"
  code=$(printf 'X-Vault-Token: %s\n' "$token" |
    curl -sS --proto '=https' --tlsv1.2 --cacert "$MITSTACK_OPENBAO_CA" --connect-timeout 10 --max-time 900 \
      -H @- -o "$1" -w '%{http_code}' "$MITSTACK_OPENBAO_ADDR/v1/sys/storage/raft/snapshot") ||
    fail "OpenBao did not answer the snapshot request"
  [ "$code" = 200 ] || fail "OpenBao answered $code to the snapshot request"
}

# prune deletes each snapshot under the prefix named for a time older than the kept days, leaving any object the Job
# did not name.
prune() {
  local cutoff query token page key name
  cutoff=$(date -u -d "@$(($(date -u +%s) - MITSTACK_SNAPSHOT_KEEP_DAYS * 86400))" +%Y%m%dT%H%M%SZ)
  local -a expired=()
  token=
  while :; do
    query="list-type=2&prefix=$(uri "$MITSTACK_SNAPSHOT_PREFIX")"
    [ -z "$token" ] || query+="&continuation-token=$(uri "$token")"
    page=$(s3 GET "?$query")
    while IFS= read -r key; do
      name=${key#"$MITSTACK_SNAPSHOT_PREFIX"}
      if [[ $name =~ ^[0-9]{8}T[0-9]{6}Z\.snapshot$ && ${name%.snapshot} < "$cutoff" ]]; then
        expired+=("$key")
      fi
    done < <(grep -o '<Key>[^<]*</Key>' <<<"$page" | sed 's:</\?Key>::g')
    [[ $page == *'<IsTruncated>true</IsTruncated>'* ]] || break
    token=$(sed -n 's:.*<NextContinuationToken>\([^<]*\)</NextContinuationToken>.*:\1:p' <<<"$page")
    [ -n "$token" ] || fail "the bucket's listing of $MITSTACK_SNAPSHOT_PREFIX is cut short and names no continuation token"
  done
  for key in "${expired[@]}"; do
    s3 DELETE "$key" > /dev/null
    say "deleted $key, older than $MITSTACK_SNAPSHOT_KEEP_DAYS days"
  done
}

main() {
  local key
  # Global, since the trap runs after main returns.
  file=$(mktemp "${TMPDIR:-/tmp}/snapshot.XXXXXX")
  trap 'rm -f "$file"' EXIT
  case $MITSTACK_SNAPSHOT_OF in
    etcd) take_etcd "$file" ;;
    openbao) take_openbao "$file" ;;
    *) fail "MITSTACK_SNAPSHOT_OF is $MITSTACK_SNAPSHOT_OF, and a snapshot is of etcd or openbao" ;;
  esac
  [ -s "$file" ] || fail "the $MITSTACK_SNAPSHOT_OF snapshot is empty"
  key="$MITSTACK_SNAPSHOT_PREFIX$(date -u +%Y%m%dT%H%M%SZ).snapshot"
  s3 PUT "$key" -T "$file" > /dev/null
  say "saved $key, $(stat -c %s "$file") bytes"
  prune
}

main
