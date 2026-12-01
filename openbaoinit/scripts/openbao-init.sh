#!/usr/bin/env bash
# Initialises a hosting cluster's OpenBao once, commits its root token and recovery key to the cluster repository
# as openbao-init.asc, each a PGP message to the recipient key, then sets up kv, Kubernetes auth and every declared
# policy and role.
# Usage: openbao-init.sh after openbao-lib.sh, with the variables main names set as the Job mitstack-openbao-init sets them.
# It exists so the root token stays in this process's memory. OpenBao's keys leave the cluster only as PGP messages
# through Git, as ADR 0135 requires.
set -euo pipefail

# shellcheck disable=SC2034 # openbao-lib.sh, rendered in front of this script, reads it
WHO=openbao-init
WAIT=${MITSTACK_RETRY_SECONDS:-10}
recovery_lost=""

# forever keeps a step waiting whatever it returns, since this pod may hold the one copy of the root token.
forever() {
  return 0
}

unless_final() {
  [ "$1" -ne "$FINAL" ] && [ "$1" -ne "$DENIED" ] && [ "$1" -ne "$MISSING" ]
}

retry() {
  local can_change=$1 what=$2
  shift 2
  until "$@"; do
    "$can_change" "$?" || fail "$what met an answer that waiting cannot change, so this Job ends"
    say "$what failed; retrying in ${WAIT}s"
    sleep "$WAIT"
  done
}

# step waits out a failed request, since a later Job has no root token to finish what this one leaves undone.
step() {
  retry unless_final "$@"
}

init_file_state() {
  fetch || return 1
  if [ -e "$work/repository/$INIT_FILE" ]; then
    echo committed
  else
    echo absent
  fi
}

init_state() {
  local answer
  answer=$(bao GET sys/init) || return
  printf '%s' "$answer" | jq -er '.initialized | tostring' || return 1
}

# initialise sets token and messages; it stops if a failed init left OpenBao initialised, since that root token is lost.
initialise() {
  local recipient request answer refused initialised token_message recovery_message
  recipient=$(gpg --batch --quiet --dearmor < "$MITSTACK_RECIPIENT_FILE" | openssl base64 -A) ||
    fail "gpg cannot read the recipient key, so OpenBao was left uninitialised"
  request=$(jq -cn --arg key "$recipient" '{recovery_shares: 1, recovery_threshold: 1, recovery_pgp_keys: [$key]}')
  until answer=$(bao PUT sys/init "$request"); do
    refused=$?
    initialised=$(retry unless_final "reading OpenBao's init state" init_state) || exit 1
    if [ "$initialised" = true ]; then
      fail "OpenBao is initialised, and the answer to its init was lost, so its root token and recovery key are lost"
    fi
    unless_final "$refused" || fail "the init met an answer that waiting cannot change, so OpenBao was left uninitialised"
    say "retrying the init in ${WAIT}s"
    sleep "$WAIT"
  done
  token=$(printf '%s' "$answer" | jq -er .root_token) ||
    fail "the answer to the init holds no root token, so the root token and recovery key are lost"
  token_message=$(retry forever "encrypting the root token" seal_root)
  messages="OpenBao root token:"$'\n'"$token_message"$'\n'
  if recovery_message=$(printf '%s' "$answer" | recovery_message); then
    messages+="OpenBao recovery key:"$'\n'"$recovery_message"$'\n'
  else
    recovery_lost=true
    messages+="OpenBao recovery key: lost, since the answer to the init held none that could be read"$'\n'
    say "the answer to the init holds no readable recovery key; committing the root token alone"
  fi
}

# recovery_message fails unless the answer holds one base64 PGP message, whose first octet has its top bit set (RFC 9580).
recovery_message() {
  local key
  key=$(jq -er '.recovery_keys_base64 | if type == "array" and length == 1 then .[0] else empty end
    | strings | select(test("^[A-Za-z0-9+/]+={0,2}$"))') || return 1
  [ "$(printf '%s' "$key" | openssl base64 -d -A | od -An -N1 -tu1 | tr -d ' ')" -ge 128 ] 2> /dev/null || return 1
  printf '%s' "$key" | openssl base64 -d -A | armor
}

seal_root() {
  printf '%s' "$token" | encrypt
}

# push_init_file stops at its first failing step, since bash ignores set -e in a function a loop tests.
push_init_file() {
  local messages=$1 repository=$2
  printf '%s' "$messages" > "$repository/$INIT_FILE" &&
    git -C "$repository" add "$INIT_FILE" &&
    git -C "$repository" -c user.name="mitstack OpenBao init" -c user.email=openbao-init@mitstack.dev commit --quiet \
      -m "Record OpenBao's root token and recovery key, each a PGP message to the cluster's recipient key" &&
    git -C "$repository" push --quiet origin HEAD
}

# commit pushes openbao-init.asc holding messages, and succeeds too when a lost answer hid that an earlier push landed.
commit() {
  local messages=$1 repository=$work/repository
  fetch || return 1
  if [ -e "$repository/$INIT_FILE" ]; then
    init_file_holds "$messages" && return 0
    say "the cluster repository holds another $INIT_FILE, which this Job does not replace"
    return 1
  fi
  if ! push_init_file "$messages" "$repository" 2> "$work/git.log"; then
    say "committing and pushing $INIT_FILE failed: $(tail -n 3 "$work/git.log")"
    return 1
  fi
}

# enable skips a path sys/<kind> lists, and reads it again after a failed write, since an earlier lost write may land late.
enable() {
  local kind=$1 path=$2 request=$3 listed failed
  listed=$(bao GET "sys/$kind") || return
  lists "$listed" "$path" && return 0
  bao POST "sys/$kind/$path" "$request" > /dev/null && return 0
  failed=$?
  listed=$(bao GET "sys/$kind") || return
  lists "$listed" "$path" || return "$failed"
}

lists() {
  printf '%s' "$1" | jq -e --arg path "$2/" '(.data // .) | has($path)' > /dev/null
}

set_up() {
  local host=$KUBERNETES_SERVICE_HOST accessor
  case $host in *:*) host="[$host]" ;; esac
  retry unless_final "enabling kv" enable mounts kv '{"type":"kv","options":{"version":"2"}}'
  retry unless_final "enabling Kubernetes auth" enable auth kubernetes '{"type":"kubernetes"}'
  retry unless_final "configuring Kubernetes auth" bao POST auth/kubernetes/config \
    "$(jq -cn --arg host "https://$host:${KUBERNETES_SERVICE_PORT:-443}" '{kubernetes_host: $host}')" > /dev/null
  accessor=$(retry unless_final "reading the Kubernetes auth accessor" kubernetes_accessor) || exit 1
  write_declared "$accessor"
}

main() {
  local name initialised file
  for name in MITSTACK_OPENBAO_ADDR MITSTACK_OPENBAO_CA MITSTACK_REPOSITORY_URL MITSTACK_RECIPIENT_FILE \
    MITSTACK_KNOWN_HOSTS_FILE MITSTACK_DEPLOY_KEY_FILE GNUPGHOME KUBERNETES_SERVICE_HOST; do
    [ -n "${!name:-}" ] || fail "$name is not set"
  done
  check_declaration
  mkdir -p "$GNUPGHOME"
  chmod 0700 "$GNUPGHOME"
  printf probe | encrypt > /dev/null || fail "gpg cannot encrypt to the recipient key, so OpenBao was left uninitialised"
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  use_deploy_key

  initialised=$(retry unless_final "reading OpenBao's init state" init_state) || exit 1
  file=$(retry forever "reading $INIT_FILE" init_file_state)
  if [ "$initialised" = true ]; then
    [ "$file" = committed ] ||
      fail "OpenBao is initialised, and the cluster repository holds no $INIT_FILE, so its root token and recovery key are lost"
    say "OpenBao is initialised, and the cluster repository holds $INIT_FILE, and this Job no longer holds the root token, so it changes nothing"
    return 0
  fi
  [ "$file" = absent ] ||
    fail "OpenBao is uninitialised, and the cluster repository already holds $INIT_FILE, so OpenBao was left uninitialised rather than lose the store that file opens"

  initialise
  retry forever "committing $INIT_FILE" commit "$messages"
  say "committed $INIT_FILE to the cluster repository"
  set_up
  say "enabled kv and Kubernetes auth, and wrote every declared policy and role"
  [ -z "$recovery_lost" ] ||
    fail "the answer to the init holds no readable recovery key, so $INIT_FILE holds the root token alone and the recovery key is lost"
}

main "$@"
