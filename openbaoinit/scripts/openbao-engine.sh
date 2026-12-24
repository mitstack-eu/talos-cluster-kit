#!/usr/bin/env bash
# Holds the login and the Harbor engine steps that OpenBao's setup Job and the two Jobs around its rollout share.
# Usage: none of its own; it follows openbao-lib.sh and stands before openbao-setup.sh or openbao-engine-rollout.sh in
# one bash -c, with the variables those scripts check.
# It exists so the Jobs that register the engine or move its mount do it the same way.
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

# register_engine leaves a running engine running, since OpenBao compares the hash only when it starts the engine.
register_engine() {
  step "registering the Harbor engine $MITSTACK_HARBOR_ENGINE_VERSION" bao POST "sys/plugins/catalog/secret/$MITSTACK_HARBOR_ENGINE" \
    "$(jq -cn --arg sha256 "$MITSTACK_HARBOR_ENGINE_SHA256" --arg command "$MITSTACK_HARBOR_ENGINE" --arg version "$MITSTACK_HARBOR_ENGINE_VERSION" \
      '{sha256: $sha256, command: $command, version: $version}')" > /dev/null
}

keep_engine() {
  local running
  register_engine
  running=$(step "reading the Harbor engine's mount from OpenBao's secrets engines" mounted_engine) || exit 1
  if [ -z "$running" ]; then
    step "mounting the Harbor engine" bao POST sys/mounts/harbor "$(jq -cn --arg type "$MITSTACK_HARBOR_ENGINE" \
      --arg version "$MITSTACK_HARBOR_ENGINE_VERSION" '{type: $type, plugin_version: $version}')" > /dev/null
  elif [ "$running" != "$MITSTACK_HARBOR_ENGINE_VERSION" ]; then
    step "moving the Harbor engine to $MITSTACK_HARBOR_ENGINE_VERSION" bao POST sys/mounts/harbor/tune \
      "$(jq -cn --arg version "$MITSTACK_HARBOR_ENGINE_VERSION" '{plugin_version: $version}')" > /dev/null
    step "reloading the Harbor engine" bao POST sys/plugins/reload/backend '{"mounts":["harbor/"]}' > /dev/null
    if [ "$running" != unversioned ]; then
      step "deleting the Harbor engine $running from the catalog" delete_absent "sys/plugins/catalog/secret/$MITSTACK_HARBOR_ENGINE?version=$running"
    fi
    say "moved the Harbor engine from $running to $MITSTACK_HARBOR_ENGINE_VERSION"
  fi
}
