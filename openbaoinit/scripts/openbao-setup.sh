#!/usr/bin/env bash
# Keeps a hosting cluster's OpenBao at the declared policies and roles, logged in through its own role, and once
# adopts a root token its owner sealed into the cluster repository: it writes that role with it, commits a fresh root
# token in its place, then revokes it.
# Usage: openbao-setup.sh after openbao-lib.sh, with the variables main names set as the CronJob mitstack-openbao-setup sets them.
# It exists so a kit release changes OpenBao's policies and roles on a running cluster, as ADR 0135 records.
set -euo pipefail

# shellcheck disable=SC2034 # openbao-lib.sh, rendered in front of this script, reads it
WHO=openbao-setup
# A push a concurrent commit refused succeeds from a fresh clone, so a push is tried again at once.
readonly PUSH_TRIES=3

# step makes one try, since the CronJob's next run is this Job's retry.
step() {
  local what=$1
  shift
  "$@" || fail "$what failed, so this run ends and the next one tries again"
}

# is_root succeeds when the answer to a token's lookup lists the root policy.
is_root() {
  printf '%s' "$1" | jq -e '.data.policies | index("root") != null' > /dev/null
}

# is_lasting_root succeeds when the lookup lists the root policy on a token with no parent and no expiry, which the
# revocation of the token that minted it leaves valid.
is_lasting_root() {
  printf '%s' "$1" | jq -e '.data | (.policies | index("root") != null) and .orphan == true and (.ttl // 0) == 0 and .expire_time == null' > /dev/null
}

# sealed_to_this_cluster succeeds when the sealed file names the SHA-256 of the repository's Sealed Secrets certificate.
sealed_to_this_cluster() {
  local named have
  named=$(grep -F "$MITSTACK_SEALED_TO_ANNOTATION:" "$work/repository/$MITSTACK_ROOT_TOKEN_PATH" | grep -oE '[0-9a-f]{64}') || named=""
  have=$(openssl x509 -in "$work/repository/$MITSTACK_CERTIFICATE_PATH" -outform DER 2> /dev/null | sha256sum) || return 1
  [ -n "$named" ] && [ "$named" = "${have%% *}" ]
}

# write_setup_access writes the setup Job's own policy and role with the root token held, the one write that needs it.
write_setup_access() {
  local policy role
  policy=$(declared .policies | jq -c --arg name "$MITSTACK_OPENBAO_SETUP_ROLE" 'select(.name == $name)')
  role=$(declared .roles | jq -c --arg name "$MITSTACK_OPENBAO_SETUP_ROLE" 'select(.name == $name) | .role')
  [ -n "$policy" ] && [ -n "$role" ] ||
    fail "the declaration holds no policy and role $MITSTACK_OPENBAO_SETUP_ROLE, so this Job wrote nothing"
  # The setup policy names no accessor, and the declared run that follows the login writes it again with one.
  step "writing the policy $MITSTACK_OPENBAO_SETUP_ROLE" bao POST "sys/policies/acl/$MITSTACK_OPENBAO_SETUP_ROLE" \
    "$(policy_request "$policy" "")" > /dev/null
  step "writing the role $MITSTACK_OPENBAO_SETUP_ROLE" bao POST "auth/kubernetes/role/$MITSTACK_OPENBAO_SETUP_ROLE" "$role" > /dev/null
}

mint_root() {
  local answer
  answer=$(bao POST auth/token/create-orphan '{"policies":["root"]}') || return
  printf '%s' "$answer" | jq -er '.auth.client_token | select(test("^[A-Za-z0-9._-]+$"))'
}

# new_init_file prints the init file that opens the token held, with the recovery part of earlier copied byte for byte.
new_init_file() {
  local message
  message=$(printf '%s' "$token" | encrypt) || return 1
  printf 'OpenBao root token:\n%s\n' "$message"
  printf '%s\n' "$1" | sed -n '/^OpenBao recovery key:/,$p'
}

# push_root_part commits replacement over the init file this run read, and refuses to replace any other.
push_root_part() {
  local earlier=$1 replacement=$2 repository=$work/repository
  fetch || return 1
  init_file_holds "$replacement" && return 0
  if ! init_file_holds "$earlier"; then
    say "the cluster repository holds another $INIT_FILE than this Job read"
    return "$FINAL"
  fi
  if ! { printf '%s\n' "$replacement" > "$repository/$INIT_FILE" && git -C "$repository" add "$INIT_FILE" &&
    push "$repository" "Replace the root token in $INIT_FILE with one only the recipient key opens"; } 2> "$work/git.log"; then
    say "committing and pushing $INIT_FILE failed: $(tail -n 3 "$work/git.log")"
    return 1
  fi
}

# replace_root_part commits an init file opening the token held, and otherwise revokes that token, which nothing else
# records, unless this Job cannot read what the repository holds.
replace_root_part() {
  local earlier=$1 replacement try refused
  replacement=$(new_init_file "$earlier") || fail "encrypting the new root token failed"
  for ((try = 1; try <= PUSH_TRIES; try++)); do
    refused=0
    push_root_part "$earlier" "$replacement" || refused=$?
    [ "$refused" -ne 0 ] || return 0
    [ "$refused" -ne "$FINAL" ] || break
  done
  fetch || fail "this Job cannot read the cluster repository to tell which root token $INIT_FILE opens, so it revoked neither"
  ! init_file_holds "$replacement" || return 0
  bao POST auth/token/revoke-self > /dev/null || say "revoking the new root token failed too"
  fail "$INIT_FILE does not open the new root token, so this Job revoked it, and the sealed root token, which $INIT_FILE opens, stays valid"
}

remove_sealed() {
  local repository=$work/repository
  fetch || return 1
  [ -e "$repository/$MITSTACK_ROOT_TOKEN_PATH" ] || return 0
  if ! { git -C "$repository" rm --quiet "$MITSTACK_ROOT_TOKEN_PATH" &&
    push "$repository" "Remove the sealed root token, which OpenBao no longer accepts"; } 2> "$work/git.log"; then
    say "committing the removal of $MITSTACK_ROOT_TOKEN_PATH failed: $(tail -n 3 "$work/git.log")"
    return 1
  fi
}

remove_sealed_file() {
  local try
  for ((try = 1; try <= PUSH_TRIES; try++)); do
    remove_sealed && return 0
  done
  fail "removing $MITSTACK_ROOT_TOKEN_PATH failed, and the next run removes it"
}

# adopt checks the sealed root token, writes the setup role with it, commits a fresh root token in its place before it
# revokes it, and removes the sealed file, so a failure at any step leaves the init file opening a valid root token.
adopt() {
  local answer refused=0 earlier revoke
  sealed_to_this_cluster ||
    fail "$MITSTACK_ROOT_TOKEN_PATH is sealed to another certificate than the repository's $MITSTACK_CERTIFICATE_PATH, so Sealed Secrets cannot open it and this Job wrote nothing; seal the root token again to $MITSTACK_CERTIFICATE_PATH"
  [ -s "$MITSTACK_ROOT_TOKEN_FILE" ] ||
    fail "Sealed Secrets has not opened $MITSTACK_ROOT_TOKEN_PATH into this Job's Secret yet, so this Job wrote nothing, and its next run tries again"
  token=$(cat "$MITSTACK_ROOT_TOKEN_FILE")
  answer=$(bao GET auth/token/lookup-self) || refused=$?
  if [ "$refused" -eq "$DENIED" ]; then
    say "OpenBao refuses the root token in $MITSTACK_ROOT_TOKEN_PATH, which a run revoked once it committed the one replacing it"
    token=""
    remove_sealed_file
    return 0
  fi
  [ "$refused" -eq 0 ] || fail "checking the root token in $MITSTACK_ROOT_TOKEN_PATH failed, so this Job wrote nothing"
  is_root "$answer" || fail "the token in $MITSTACK_ROOT_TOKEN_PATH is no root token, so this Job wrote nothing"
  grep -q '^OpenBao recovery key:' "$work/repository/$INIT_FILE" 2> /dev/null ||
    fail "the cluster repository holds no $INIT_FILE with a recovery key, so this Job keeps the root token in $MITSTACK_ROOT_TOKEN_PATH"
  earlier=$(cat "$work/repository/$INIT_FILE")
  printf probe | encrypt > /dev/null || fail "gpg cannot encrypt to the recipient key, so this Job wrote nothing"

  write_setup_access
  token=$(mint_root) || fail "minting a root token to replace the one in $MITSTACK_ROOT_TOKEN_PATH failed, so $INIT_FILE still opens that one"
  if ! answer=$(bao GET auth/token/lookup-self) || ! is_lasting_root "$answer"; then
    bao POST auth/token/revoke-self > /dev/null || say "revoking the new root token failed too"
    fail "the root token OpenBao minted is not a lasting root token with no parent, so this Job revoked it and $INIT_FILE still opens the one in $MITSTACK_ROOT_TOKEN_PATH"
  fi
  replace_root_part "$earlier"
  say "committed $INIT_FILE opening a new root token"

  revoke=$(jq -cn --rawfile sealed "$MITSTACK_ROOT_TOKEN_FILE" '{token: ($sealed | rtrimstr("\n"))}')
  step "revoking the root token in $MITSTACK_ROOT_TOKEN_PATH" bao POST auth/token/revoke-orphan "$revoke" > /dev/null
  if ! answer=$(bao GET auth/token/lookup-self) || ! is_root "$answer"; then
    fail "the root token $INIT_FILE opens stopped working once the one it replaced was revoked, so a new root token takes the recovery key"
  fi
  token=""
  remove_sealed_file
  say "revoked the root token in $MITSTACK_ROOT_TOKEN_PATH and removed it"
}

log_in() {
  local request answer
  request=$(jq -cn --arg role "$MITSTACK_OPENBAO_SETUP_ROLE" --rawfile jwt "$MITSTACK_OPENBAO_JWT_FILE" '{role: $role, jwt: ($jwt | rtrimstr("\n"))}') ||
    fail "reading the service account token at $MITSTACK_OPENBAO_JWT_FILE failed"
  answer=$(bao POST auth/kubernetes/login "$request") ||
    fail "OpenBao refused this Job's login through the role $MITSTACK_OPENBAO_SETUP_ROLE, so it wrote nothing. A store an earlier kit release initialised holds no such role until its owner seals its root token with openbao-seal-root and commits it as $MITSTACK_ROOT_TOKEN_PATH, as the kit's README sets out"
  token=$(printf '%s' "$answer" | jq -er '.auth.client_token | select(test("^[A-Za-z0-9._-]+$"))') ||
    fail "OpenBao's answer to the login holds no token, so this Job wrote nothing"
}

main() {
  local name accessor
  for name in MITSTACK_OPENBAO_ADDR MITSTACK_OPENBAO_CA MITSTACK_OPENBAO_JWT_FILE MITSTACK_OPENBAO_SETUP_ROLE \
    MITSTACK_REPOSITORY_URL MITSTACK_RECIPIENT_FILE MITSTACK_KNOWN_HOSTS_FILE MITSTACK_DEPLOY_KEY_FILE \
    MITSTACK_ROOT_TOKEN_PATH MITSTACK_ROOT_TOKEN_FILE MITSTACK_CERTIFICATE_PATH MITSTACK_SEALED_TO_ANNOTATION GNUPGHOME; do
    [ -n "${!name:-}" ] || fail "$name is not set"
  done
  check_declaration
  mkdir -p "$GNUPGHOME"
  chmod 0700 "$GNUPGHOME"
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  use_deploy_key

  step "cloning the cluster repository" fetch
  if [ -e "$work/repository/$MITSTACK_ROOT_TOKEN_PATH" ]; then
    adopt
  fi
  log_in
  accessor=$(step "reading the Kubernetes auth accessor" kubernetes_accessor) || exit 1
  write_declared "$accessor"
  delete_retired
  say "wrote every declared policy and role, and deleted every retired one"
}

main "$@"
