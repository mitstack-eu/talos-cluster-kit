#!/usr/bin/env bash
# Holds the login and the Harbor engine steps that OpenBao's setup Job and the two Jobs around its rollout share.
# Usage: none of its own; it follows openbao-lib.sh and stands before openbao-setup.sh or openbao-engine-rollout.sh in
# one bash -c, with the variables those scripts check.
# It exists so each Job that registers the engine or reads its mount does it the same way.
set -euo pipefail

# step makes one try, since the Job's next run is its retry.
step() {
  local what=$1
  shift
  "$@" || fail "$what failed, so this run ends and the next one tries again"
}

# log_in <hint> logs in through the setup role, and says hint, when there is one, once OpenBao refuses the login.
log_in() {
  local hint=${1-} request answer
  request=$(jq -cn --arg role "$MITSTACK_OPENBAO_SETUP_ROLE" --rawfile jwt "$MITSTACK_OPENBAO_JWT_FILE" '{role: $role, jwt: ($jwt | rtrimstr("\n"))}') ||
    fail "reading the service account token at $MITSTACK_OPENBAO_JWT_FILE failed"
  answer=$(bao POST auth/kubernetes/login "$request") ||
    fail "OpenBao refused this Job's login through the role $MITSTACK_OPENBAO_SETUP_ROLE, so it wrote nothing${hint:+. $hint}"
  # shellcheck disable=SC2034 # openbao-lib.sh, rendered in front of this script, sends it
  token=$(printf '%s' "$answer" | jq -er '.auth.client_token | select(test("^[A-Za-z0-9._-]+$"))') ||
    fail "OpenBao's answer to the login holds no token, so this Job wrote nothing"
}

# mounted_engine prints the version the Harbor engine is mounted at, unversioned for a mount OpenBao lists with an
# empty or no plugin_version, and nothing when the engine is not mounted.
mounted_engine() {
  local mounts
  mounts=$(bao GET sys/mounts) || return
  printf '%s' "$mounts" | jq -r '(.data // .)["harbor/"] | if . == null then "" elif (.plugin_version // "") == "" then "unversioned" else .plugin_version end'
}

# engine_hash prints the hash of the engine in this Job's own image, the one each member copies the engine from.
engine_hash() {
  sha256sum "$MITSTACK_HARBOR_ENGINE_FILE" | cut -d' ' -f1
}

# register_engine <version> leaves a running engine running, since OpenBao compares the hash only when it starts the
# engine.
register_engine() {
  local version=$1 hash
  hash=$(step "reading the hash of $MITSTACK_HARBOR_ENGINE_FILE" engine_hash) || exit 1
  step "registering the Harbor engine $version" bao POST "sys/plugins/catalog/secret/$MITSTACK_HARBOR_ENGINE" \
    "$(jq -cn --arg sha256 "$hash" --arg command "$MITSTACK_HARBOR_ENGINE" --arg version "$version" \
      '{sha256: $sha256, command: $command, version: $version}')" > /dev/null
}

# on_member <address> <command> runs command with that member in place of the active one.
on_member() {
  # shellcheck disable=SC2034 # openbao-lib.sh, rendered in front of this script, calls the address it holds
  local MITSTACK_OPENBAO_ADDR=$1
  shift
  "$@"
}

# running_hash prints the hash of the engine last started, which OpenBao keeps for one that has stopped since.
running_hash() {
  local mounts
  mounts=$(bao GET sys/mounts) || return
  printf '%s' "$mounts" | jq -er '(.data // .)["harbor/"].running_sha256'
}

# ask_members sets silent to the members whose engine does not answer, and stopped to those that answer it is stopped,
# by the engine's help page, which OpenBao serves any valid token only while the engine runs there.
ask_members() {
  local member refused
  silent="" stopped=""
  for member in $MITSTACK_OPENBAO_MEMBERS; do
    refused=0
    on_member "$member" bao GET 'harbor/config?help=1' > /dev/null || refused=$?
    [ "$refused" -eq 0 ] || silent+=" $member"
    [ "$refused" -ne "$MISSING" ] || stopped+=" $member"
  done
}

# reload_engine starts the engine anew on every member, since no scope but global reaches the standbys.
reload_engine() {
  bao POST sys/plugins/reload/backend '{"mounts":["harbor/"],"scope":"global"}' > /dev/null
}

# move_engine <version> moves the mount from that version to this release's. It deletes the earlier catalog entry first,
# which OpenBao allows, so a run that ends partway leaves the mount the next run reads that version from.
move_engine() {
  local from=$1
  if [ "$from" != unversioned ]; then
    step "deleting the Harbor engine $from from the catalog" delete_absent "sys/plugins/catalog/secret/$MITSTACK_HARBOR_ENGINE?version=$from"
  fi
  step "moving the Harbor engine to $MITSTACK_HARBOR_ENGINE_VERSION" bao POST sys/mounts/harbor/tune \
    "$(jq -cn --arg version "$MITSTACK_HARBOR_ENGINE_VERSION" '{plugin_version: $version}')" > /dev/null
  step "reloading the Harbor engine" reload_engine
  say "moved the Harbor engine from $from to $MITSTACK_HARBOR_ENGINE_VERSION"
}
