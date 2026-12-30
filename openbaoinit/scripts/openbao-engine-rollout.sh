#!/usr/bin/env bash
# Registers the hash of this release's Harbor engine before OpenBao's members roll, and once they rolled moves the mount
# to its version and has every member answer with that engine, reloading it on all of them when it is stopped on one.
# Usage: openbao-engine-rollout.sh after openbao-lib.sh and openbao-engine.sh, with MITSTACK_ENGINE_STEP set to register
# or settle and the other variables main names set as the Jobs mitstack-openbao-engine-register and -settle set them.
# It exists because OpenBao starts an engine only while its file has the hash the catalog holds, so a rebuilt engine
# registered after its file arrived stays stopped on each member that restarted.
set -euo pipefail

# shellcheck disable=SC2034 # openbao-lib.sh, rendered in front of this script, reads it
WHO=openbao-engine

# on_member <address> <command> runs command with that member in place of the active one.
on_member() {
  # shellcheck disable=SC2034 # openbao-lib.sh, rendered in front of this script, calls the address it holds
  local MITSTACK_OPENBAO_ADDR=$1
  shift
  "$@"
}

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

# settle fails this try on a member still silent after the reload, which OpenBao may accept before the standbys started,
# and the Job's next one asks it again.
settle() {
  local silent stopped member hash built
  ask_members
  if [ -n "$stopped" ]; then
    say "reloading the Harbor engine on every member, since it is stopped on$stopped"
    reload_engine || say "OpenBao did not take that reload"
    ask_members
  fi
  [ -z "$silent" ] || fail "the Harbor engine does not answer on$silent"
  built=$(step "reading the hash of $MITSTACK_HARBOR_ENGINE_FILE" engine_hash) || exit 1
  for member in $MITSTACK_OPENBAO_MEMBERS; do
    hash=$(step "reading the engine $member runs" on_member "$member" running_hash) || exit 1
    [ "$hash" = "$built" ] || fail "$member runs the Harbor engine of SHA-256 $hash, not this release's $built"
    say "$member runs the Harbor engine of SHA-256 $hash"
  done
}

main() {
  local name running
  for name in MITSTACK_ENGINE_STEP MITSTACK_OPENBAO_ADDR MITSTACK_OPENBAO_MEMBERS MITSTACK_OPENBAO_CA \
    MITSTACK_OPENBAO_JWT_FILE MITSTACK_OPENBAO_SETUP_ROLE MITSTACK_HARBOR_ENGINE MITSTACK_HARBOR_ENGINE_FILE MITSTACK_HARBOR_ENGINE_VERSION; do
    [ -n "${!name:-}" ] || fail "$name is not set"
  done
  log_in
  running=$(step "reading the Harbor engine's mount from OpenBao's secrets engines" mounted_engine) || exit 1
  if [ -z "$running" ]; then
    # Only the setup Job mounts the engine, after GitHub's login, by which a run with an emptied list finds both to remove.
    say "OpenBao mounts no Harbor engine, so this Job leaves mounting it to the setup Job"
    return
  fi
  case $MITSTACK_ENGINE_STEP in
    register)
      register_engine "$MITSTACK_HARBOR_ENGINE_VERSION"
      if [ "$running" != unversioned ] && [ "$running" != "$MITSTACK_HARBOR_ENGINE_VERSION" ]; then
        # The mount keeps its earlier version until the settle Job, so a member that rolls starts the new file at it.
        register_engine "$running"
      fi
      say "registered this release's Harbor engine, $MITSTACK_HARBOR_ENGINE_VERSION, for a mount at $running"
      ;;
    settle)
      # Registering again undoes an earlier hash the setup Job of an earlier release wrote while the members rolled.
      register_engine "$MITSTACK_HARBOR_ENGINE_VERSION"
      [ "$running" = "$MITSTACK_HARBOR_ENGINE_VERSION" ] || move_engine "$running"
      settle
      ;;
    *) fail "MITSTACK_ENGINE_STEP is $MITSTACK_ENGINE_STEP, want register or settle" ;;
  esac
}

main "$@"
