#!/usr/bin/env bash
# Registers the Harbor engine's pinned hash before OpenBao's members roll, and once they rolled has every member answer
# with that engine, reloading it on all of them only when it is stopped on one.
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

# settle reloads at a global scope, since no other reaches the standbys. OpenBao may accept that reload before they
# started, so a member still silent afterwards fails this try and the Job's next one asks it again.
settle() {
  local silent stopped member hash
  ask_members
  if [ -n "$stopped" ]; then
    say "reloading the Harbor engine on every member, since it is stopped on$stopped"
    bao POST sys/plugins/reload/backend '{"mounts":["harbor/"],"scope":"global"}' > /dev/null || say "OpenBao did not take that reload"
    ask_members
  fi
  [ -z "$silent" ] || fail "the Harbor engine does not answer on$silent"
  for member in $MITSTACK_OPENBAO_MEMBERS; do
    hash=$(step "reading the engine $member runs" on_member "$member" running_hash) || exit 1
    [ "$hash" = "$MITSTACK_HARBOR_ENGINE_SHA256" ] || fail "$member runs the Harbor engine of SHA-256 $hash, not the pinned $MITSTACK_HARBOR_ENGINE_SHA256"
    say "$member runs the Harbor engine of SHA-256 $hash"
  done
}

main() {
  local name running
  for name in MITSTACK_ENGINE_STEP MITSTACK_OPENBAO_ADDR MITSTACK_OPENBAO_MEMBERS MITSTACK_OPENBAO_CA \
    MITSTACK_OPENBAO_JWT_FILE MITSTACK_OPENBAO_SETUP_ROLE MITSTACK_HARBOR_ENGINE MITSTACK_HARBOR_ENGINE_SHA256 MITSTACK_HARBOR_ENGINE_VERSION; do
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
      register_engine
      say "registered the Harbor engine $MITSTACK_HARBOR_ENGINE_VERSION with SHA-256 $MITSTACK_HARBOR_ENGINE_SHA256"
      ;;
    settle)
      # Registering again undoes an earlier hash the setup Job of an earlier release wrote while the members rolled.
      keep_engine
      settle
      ;;
    *) fail "MITSTACK_ENGINE_STEP is $MITSTACK_ENGINE_STEP, want register or settle" ;;
  esac
}

main "$@"
