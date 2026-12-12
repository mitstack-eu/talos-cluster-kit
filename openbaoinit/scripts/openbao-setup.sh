#!/usr/bin/env bash
# Keeps a hosting cluster's OpenBao at the declared policies and roles, logged in through its own role, and once
# adopts a root token its owner sealed into the cluster repository: it writes that role with it, commits a fresh root
# token in its place, then revokes it. It writes the known value the node report reads when OpenBao holds none, and last
# it deletes the secrets of each app removed from the cluster.
# Usage: openbao-setup.sh after openbao-lib.sh, with the variables main names set as the CronJob mitstack-openbao-setup sets them.
# It exists so a kit release changes OpenBao's policies and roles on a running cluster, as ADR 0135 records, and so a
# removed app leaves no secret behind, which no app's own policy may delete.
set -euo pipefail

# shellcheck disable=SC2034 # openbao-lib.sh, rendered in front of this script, reads it
WHO=openbao-setup
# A push a concurrent commit refused succeeds from a fresh clone, so a push is tried again at once.
readonly PUSH_TRIES=3
readonly APP_SECRETS=kv/metadata/apps
# A day leaves time to revert a removal, or to add an app under its old name, before its secrets go for good.
readonly REMOVED_FOR=86400
# fresh_pending is set while the token held is a root token this run minted that no commit is known to record, and
# replacement is the init file that would record it once this run has built it.
fresh_pending=""
replacement=""

# step makes one try, since the CronJob's next run is this Job's retry.
step() {
  local what=$1
  shift
  "$@" || fail "$what failed, so this run ends and the next one tries again"
}

is_root() {
  printf '%s' "$1" | jq -e '.data.policies | index("root") != null' > /dev/null
}

# is_lasting_root succeeds when the lookup lists the root policy on a token with no parent and no expiry.
is_lasting_root() {
  printf '%s' "$1" | jq -e '.data | (.policies | index("root") != null) and .orphan == true and (.ttl // 0) == 0 and .expire_time == null' > /dev/null
}

sealed_to() {
  local named
  named=$(grep -F "$MITSTACK_SEALED_TO_ANNOTATION:" "$work/repository/$MITSTACK_ROOT_TOKEN_PATH" | grep -oE '[0-9a-f]{64}') || named=""
  [ -n "$named" ] && [ "$named" = "$1" ]
}

# replaced_since_sealed succeeds when a setup run's commit after the sealed file's last one changed the init file, as a
# run does once it committed the sealed root token's successor; a person's commit there leaves that token unreplaced.
replaced_since_sealed() {
  local repository=$work/repository sealed_at changed
  sealed_at=$(git -C "$repository" log -1 --format=%H -- "$MITSTACK_ROOT_TOKEN_PATH") && [ -n "$sealed_at" ] || return 1
  changed=$(git -C "$repository" log -F --author="<$WHO@mitstack.dev>" --format=%H "$sealed_at..HEAD" -- "$INIT_FILE") || return 1
  [ -n "$changed" ]
}

# write_setup_access writes the setup Job's own policy and role with the root token held, the one write that needs it.
write_setup_access() {
  local policy role request
  policy=$(declared .policies | jq -c --arg name "$MITSTACK_OPENBAO_SETUP_ROLE" 'select(.name == $name)') ||
    fail "reading the declared policy $MITSTACK_OPENBAO_SETUP_ROLE failed, so this Job wrote nothing"
  role=$(declared .roles | jq -c --arg name "$MITSTACK_OPENBAO_SETUP_ROLE" 'select(.name == $name) | .role') ||
    fail "reading the declared role $MITSTACK_OPENBAO_SETUP_ROLE failed, so this Job wrote nothing"
  [ -n "$policy" ] && [ -n "$role" ] ||
    fail "the declaration holds no policy and role $MITSTACK_OPENBAO_SETUP_ROLE, so this Job wrote nothing"
  # The setup policy names no accessor, and the declared run that follows the login writes it again with one.
  request=$(policy_request "$policy" "") || fail "building the policy $MITSTACK_OPENBAO_SETUP_ROLE failed, so this Job wrote nothing"
  step "writing the policy $MITSTACK_OPENBAO_SETUP_ROLE" bao POST "sys/policies/acl/$MITSTACK_OPENBAO_SETUP_ROLE" "$request" > /dev/null
  step "writing the role $MITSTACK_OPENBAO_SETUP_ROLE" bao POST "auth/kubernetes/role/$MITSTACK_OPENBAO_SETUP_ROLE" "$role" > /dev/null
}

mint_root() {
  local answer
  answer=$(bao POST auth/token/create-orphan '{"policies":["root"]}') || return
  printf '%s' "$answer" | jq -er '.auth.client_token | select(test("^[A-Za-z0-9._-]+$"))'
}

# new_init_file copies the recovery part of earlier byte for byte, since only the owner's key could encrypt it again.
new_init_file() {
  local message
  message=$(printf '%s' "$token" | encrypt) || return 1
  printf 'OpenBao root token:\n%s\n' "$message"
  printf '%s\n' "$1" | sed -n '/^OpenBao recovery key:/,$p'
}

# push_root_part refuses to replace an init file other than the one this run read, which may open another root token.
push_root_part() {
  local earlier=$1 repository=$work/repository
  fetch "$INIT_FILE" || return 1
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

replace_root_part() {
  local earlier=$1 built try refused
  built=$(new_init_file "$earlier") || fail "encrypting the new root token failed, so $INIT_FILE still opens the one in $MITSTACK_ROOT_TOKEN_PATH"
  replacement=$built
  for ((try = 1; try <= PUSH_TRIES; try++)); do
    refused=0
    push_root_part "$earlier" || refused=$?
    if [ "$refused" -eq 0 ]; then
      fresh_pending=""
      return 0
    fi
    [ "$refused" -ne "$FINAL" ] || break
  done
  fail "committing $INIT_FILE with the new root token failed, so the root token in $MITSTACK_ROOT_TOKEN_PATH stays valid"
}

# settle_fresh revokes a root token this run minted that no committed init file opens, and keeps one when this run
# cannot read back whether its commit landed, since revoking a recorded token would leave the init file opening none.
settle_fresh() {
  [ -n "$fresh_pending" ] || return 0
  fresh_pending=""
  if [ -n "$replacement" ]; then
    if ! fetch "$INIT_FILE"; then
      say "this Job cannot read the cluster repository to tell which root token $INIT_FILE opens, so it revoked neither"
      return 0
    fi
    ! init_file_holds "$replacement" || return 0
  fi
  if bao POST auth/token/revoke-self > /dev/null; then
    say "revoked the new root token, which $INIT_FILE does not open"
  else
    say "revoking the new root token, which $INIT_FILE does not open, failed too"
  fi
}

revoke_sealed() {
  local revoke
  revoke=$(jq -cn --rawfile sealed "$MITSTACK_ROOT_TOKEN_FILE" '{token: ($sealed | rtrimstr("\n"))}') ||
    fail "reading the root token in $MITSTACK_ROOT_TOKEN_PATH failed"
  step "revoking the root token in $MITSTACK_ROOT_TOKEN_PATH" bao POST auth/token/revoke-orphan "$revoke" > /dev/null
}

remove_sealed() {
  local repository=$work/repository
  fetch "$MITSTACK_ROOT_TOKEN_PATH" || return 1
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

# adopt commits a fresh root token in the init file before it revokes the sealed one, so a failure before that
# revocation leaves the init file opening a root token OpenBao accepted.
adopt() {
  local answer refused=0 earlier certificate
  certificate=$(openssl x509 -in "$work/repository/$MITSTACK_CERTIFICATE_PATH" -outform DER 2> /dev/null | sha256sum) ||
    fail "this Job cannot read the repository's $MITSTACK_CERTIFICATE_PATH as a certificate, so it cannot tell whether Sealed Secrets opens $MITSTACK_ROOT_TOKEN_PATH, and it wrote nothing"
  sealed_to "${certificate%% *}" ||
    fail "$MITSTACK_ROOT_TOKEN_PATH is sealed to another certificate than the repository's $MITSTACK_CERTIFICATE_PATH, so Sealed Secrets cannot open it and this Job wrote nothing; seal the root token again to $MITSTACK_CERTIFICATE_PATH"
  [ -s "$MITSTACK_ROOT_TOKEN_FILE" ] ||
    fail "Sealed Secrets has not opened $MITSTACK_ROOT_TOKEN_PATH into this Job's Secret yet, so this Job wrote nothing, and its next run tries again"
  token=$(cat "$MITSTACK_ROOT_TOKEN_FILE")
  answer=$(bao GET auth/token/lookup-self) || refused=$?
  if [ "$refused" -eq "$DENIED" ]; then
    token=""
    replaced_since_sealed ||
      fail "OpenBao refuses the root token in $MITSTACK_ROOT_TOKEN_PATH, and no commit replaced $INIT_FILE since it, so this Job keeps it and wrote nothing; seal a root token OpenBao accepts"
    say "OpenBao refuses the root token in $MITSTACK_ROOT_TOKEN_PATH, and $INIT_FILE was replaced after it was committed"
    remove_sealed_file
    return 0
  fi
  [ "$refused" -eq 0 ] || fail "checking the root token in $MITSTACK_ROOT_TOKEN_PATH failed, so this Job wrote nothing"
  is_root "$answer" || fail "the token in $MITSTACK_ROOT_TOKEN_PATH is no root token, so this Job wrote nothing"
  if replaced_since_sealed; then
    say "$INIT_FILE was replaced after $MITSTACK_ROOT_TOKEN_PATH was committed, so this Job revokes that root token without minting another"
    revoke_sealed
    token=""
    remove_sealed_file
    say "revoked the root token in $MITSTACK_ROOT_TOKEN_PATH and removed it"
    return 0
  fi
  grep -q '^OpenBao recovery key:' "$work/repository/$INIT_FILE" 2> /dev/null ||
    fail "the cluster repository holds no $INIT_FILE with a recovery key, so this Job keeps the root token in $MITSTACK_ROOT_TOKEN_PATH"
  earlier=$(cat "$work/repository/$INIT_FILE")
  printf probe | encrypt > /dev/null || fail "gpg cannot encrypt to the recipient key, so this Job wrote nothing"

  write_setup_access
  token=$(mint_root) || fail "minting a root token to replace the one in $MITSTACK_ROOT_TOKEN_PATH failed, so $INIT_FILE still opens that one"
  fresh_pending=1
  if ! answer=$(bao GET auth/token/lookup-self) || ! is_lasting_root "$answer"; then
    fail "the root token OpenBao minted is not a lasting root token with no parent, so $INIT_FILE still opens the one in $MITSTACK_ROOT_TOKEN_PATH"
  fi
  replace_root_part "$earlier"
  say "committed $INIT_FILE opening a new root token"

  revoke_sealed
  refused=0
  answer=$(bao GET auth/token/lookup-self) || refused=$?
  if [ "$refused" -eq "$DENIED" ] || { [ "$refused" -eq 0 ] && ! is_root "$answer"; }; then
    fail "the root token $INIT_FILE opens stopped working once the one it replaced was revoked, so a new root token takes the recovery key"
  fi
  token=""
  remove_sealed_file
  [ "$refused" -eq 0 ] ||
    fail "checking the new root token once the one in $MITSTACK_ROOT_TOKEN_PATH was revoked failed, so whether $INIT_FILE opens a working root token is unknown"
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

# keep_known_value has OpenBao refuse the write once a version exists, so no run replaces the value.
keep_known_value() {
  local refused=0
  bao GET "kv/metadata/$MITSTACK_KNOWN_VALUE_PATH" > /dev/null || refused=$?
  [ "$refused" -ne 0 ] || return 0
  [ "$refused" -eq "$MISSING" ] || return "$refused"
  bao POST "kv/data/$MITSTACK_KNOWN_VALUE_PATH" \
    "$(jq -cn --arg value "$MITSTACK_KNOWN_VALUE" '{data: {value: $value}, options: {cas: 0}}')" > /dev/null
}

# policy_named builds the request of a policy granting capabilities on path, in the form write_declared writes.
policy_named() {
  local entry
  entry=$(jq -cn --arg path "$1" --argjson capabilities "$2" '{paths: [{path: $path, capabilities: $capabilities}]}') || return
  policy_request "$entry" ""
}

check_pushers() {
  printf '%s' "$MITSTACK_HARBOR_PUSHERS" | jq -e 'type == "array"
    and all(.[]; (.repository | type == "string" and test("^[1-9][0-9]{0,19}$"))
      and (.project | type == "string" and test("^[a-z0-9]+([._-][a-z0-9]+)*$")))
    and (map(.repository) | length == (unique | length))' > /dev/null ||
    fail "MITSTACK_HARBOR_PUSHERS is no list of GitHub repository ids and Harbor projects, so this Job wrote no GitHub login"
}

# mounted_engine prints the version the Harbor engine is mounted at, unversioned for a mount OpenBao lists with an
# empty or no plugin_version, and nothing when the engine is not mounted.
mounted_engine() {
  local mounts
  mounts=$(bao GET sys/mounts) || return
  printf '%s' "$mounts" | jq -r '(.data // .)["harbor/"] | if . == null then "" elif (.plugin_version // "") == "" then "unversioned" else .plugin_version end'
}

keep_engine() {
  local catalog=sys/plugins/catalog/secret/$MITSTACK_HARBOR_ENGINE running
  step "registering the Harbor engine $MITSTACK_HARBOR_ENGINE_VERSION" bao POST "$catalog" "$(jq -cn --arg sha256 "$MITSTACK_HARBOR_ENGINE_SHA256" \
    --arg command "$MITSTACK_HARBOR_ENGINE" --arg version "$MITSTACK_HARBOR_ENGINE_VERSION" '{sha256: $sha256, command: $command, version: $version}')" > /dev/null
  running=$(step "reading the Harbor engine's mount from OpenBao's secrets engines" mounted_engine) || exit 1
  if [ -z "$running" ]; then
    step "mounting the Harbor engine" bao POST sys/mounts/harbor "$(jq -cn --arg type "$MITSTACK_HARBOR_ENGINE" \
      --arg version "$MITSTACK_HARBOR_ENGINE_VERSION" '{type: $type, plugin_version: $version}')" > /dev/null
  elif [ "$running" != "$MITSTACK_HARBOR_ENGINE_VERSION" ]; then
    step "moving the Harbor engine to $MITSTACK_HARBOR_ENGINE_VERSION" bao POST sys/mounts/harbor/tune \
      "$(jq -cn --arg version "$MITSTACK_HARBOR_ENGINE_VERSION" '{plugin_version: $version}')" > /dev/null
    step "reloading the Harbor engine" bao POST sys/plugins/reload/backend '{"mounts":["harbor/"]}' > /dev/null
    if [ "$running" != unversioned ]; then
      step "deleting the Harbor engine $running from the catalog" delete_absent "$catalog?version=$running"
    fi
    say "moved the Harbor engine from $running to $MITSTACK_HARBOR_ENGINE_VERSION"
  fi
}

keep_github_login() {
  local auths=$1 request
  if ! printf '%s' "$auths" | jq -e '(.data // .) | has("jwt/")' > /dev/null; then
    step "enabling GitHub's login" bao POST sys/auth/jwt '{"type":"jwt"}' > /dev/null
  fi
  step "writing GitHub's issuer" bao POST auth/jwt/config "$(jq -cn --arg issuer "$MITSTACK_HARBOR_ISSUER" \
    '{oidc_discovery_url: $issuer, bound_issuer: $issuer}')" > /dev/null
  request=$(policy_named harbor/config '["create", "update", "read"]') || fail "building the policy $MITSTACK_HARBOR_ENGINE_ROLE failed"
  step "writing the policy $MITSTACK_HARBOR_ENGINE_ROLE" bao POST "sys/policies/acl/$MITSTACK_HARBOR_ENGINE_ROLE" "$request" > /dev/null
  step "writing the role $MITSTACK_HARBOR_ENGINE_ROLE" bao POST "auth/kubernetes/role/$MITSTACK_HARBOR_ENGINE_ROLE" "$(jq -cn \
    --arg account "$MITSTACK_HARBOR_ENGINE_ACCOUNT" --arg namespace "$MITSTACK_HARBOR_NAMESPACE" --arg role "$MITSTACK_HARBOR_ENGINE_ROLE" \
    '{bound_service_account_names: [$account], bound_service_account_namespaces: [$namespace], token_policies: [$role], token_ttl: "5m"}')" > /dev/null
}

write_pusher() {
  local id=$1 project=$2 request
  request=$(policy_named "harbor/creds/github-$id" '["read"]') || fail "building the policy harbor-push-$id failed"
  step "writing the policy harbor-push-$id" bao POST "sys/policies/acl/harbor-push-$id" "$request" > /dev/null
  step "writing the Harbor role github-$id" bao POST "harbor/roles/github-$id" "$(jq -cn --arg project "$project" \
    '{project: $project, push: true, ttl: "10m", max_ttl: "10m"}')" > /dev/null
  step "writing the GitHub login role github-$id" bao POST "auth/jwt/role/github-$id" "$(jq -cn --arg id "$id" --arg audience "$MITSTACK_HARBOR_AUDIENCE" \
    '{role_type: "jwt", user_claim: "repository", bound_audiences: [$audience], bound_claims: {repository_id: $id, ref: "refs/heads/main", event_name: "push"},
      token_policies: ["harbor-push-\($id)"], token_ttl: "15m", token_max_ttl: "15m"}')" > /dev/null
}

# children prints each name OpenBao lists under the path, and nothing for a path it holds nothing under.
children() {
  local listed refused=0
  listed=$(bao LIST "$1") || refused=$?
  [ "$refused" -ne "$MISSING" ] || return 0
  [ "$refused" -eq 0 ] || return "$refused"
  printf '%s' "$listed" | jq -r '.data.keys[]'
}

login_roles() {
  local names
  names=$(children auth/jwt/role/) || return
  printf '%s' "$names" | jq -Rr 'select(test("^github-[0-9]+$")) | ltrimstr("github-")'
}

# drop_pusher deletes the repository's policy first and its login role last, so a run that ends between them leaves the
# role the next run lists and finishes it from.
drop_pusher() {
  local id=$1 harbor_mounted=$2
  step "deleting the policy harbor-push-$id" delete_absent "sys/policies/acl/harbor-push-$id"
  if [ "$harbor_mounted" = true ]; then
    step "deleting the Harbor role github-$id" delete_absent "harbor/roles/github-$id"
  fi
  step "deleting the GitHub login role github-$id" delete_absent "auth/jwt/role/github-$id"
  say "removed the GitHub login of repository $id"
}

# drop_engine deletes the catalog entries of the version the engine runs and of the pinned one before it unmounts the
# engine, which OpenBao allows, so a run that ends between them leaves the mount the next run reads that version from.
drop_engine() {
  local catalog=sys/plugins/catalog/secret/$MITSTACK_HARBOR_ENGINE running
  running=$(step "reading the Harbor engine's mount from OpenBao's secrets engines" mounted_engine) || exit 1
  if [ -n "$running" ] && [ "$running" != unversioned ] && [ "$running" != "$MITSTACK_HARBOR_ENGINE_VERSION" ]; then
    step "deleting the Harbor engine $running from the catalog" delete_absent "$catalog?version=$running"
  fi
  step "deleting the Harbor engine $MITSTACK_HARBOR_ENGINE_VERSION from the catalog" delete_absent "$catalog?version=$MITSTACK_HARBOR_ENGINE_VERSION"
  step "unmounting the Harbor engine" delete_absent sys/mounts/harbor
}

# keep_harbor_logins keeps a GitHub login and a Harbor robot role for each listed repository, dropping a repository no
# longer listed. Once none is listed it removes the login and the engine, disabling the login last, so a run that ends
# before then leaves the login the next run finds and finishes the removal from.
keep_harbor_logins() {
  local auths=$1 listed roles id project
  check_pushers
  listed=$(printf '%s' "$MITSTACK_HARBOR_PUSHERS" | jq -r '.[] | "\(.repository) \(.project)"') || fail "reading MITSTACK_HARBOR_PUSHERS failed"
  if [ -z "$listed" ]; then
    printf '%s' "$auths" | jq -e '(.data // .) | has("jwt/")' > /dev/null || return 0
    roles=$(step "listing the GitHub login roles" login_roles) || exit 1
    for id in $roles; do
      drop_pusher "$id" false
    done
    drop_engine
    step "deleting the role $MITSTACK_HARBOR_ENGINE_ROLE" delete_absent "auth/kubernetes/role/$MITSTACK_HARBOR_ENGINE_ROLE"
    step "deleting the policy $MITSTACK_HARBOR_ENGINE_ROLE" delete_absent "sys/policies/acl/$MITSTACK_HARBOR_ENGINE_ROLE"
    step "disabling GitHub's login" delete_absent sys/auth/jwt
    say "removed GitHub's login and the Harbor engine, since no repository pushes to Harbor"
    return
  fi
  [ -n "$MITSTACK_HARBOR_AUDIENCE" ] || fail "MITSTACK_HARBOR_AUDIENCE is not set, so this Job wrote no GitHub login"
  # The login comes first, since only an enabled login has a run with an emptied list remove the engine.
  keep_github_login "$auths"
  keep_engine
  while read -r id project; do
    write_pusher "$id" "$project"
  done <<< "$listed"
  roles=$(step "listing the GitHub login roles" login_roles) || exit 1
  for id in $roles; do
    printf '%s\n' "$listed" | grep -qx "$id .*" || drop_pusher "$id" true
  done
  say "kept the GitHub login of each repository that pushes to Harbor"
}

# files_of prints each file of the app the default branch holds. A file named for app-shop-api is none of app-shop's while
# the branch declares app-shop-api's namespace.
files_of() {
  local repository=$work/repository longer name others=()
  longer=$(git -C "$repository" ls-files -- ":(glob)**/$1-*-namespace.*") || return
  while IFS= read -r name; do
    name=${name##*/}
    [ -z "$name" ] || others+=(":(exclude,glob)**/${name%-namespace.*}-*")
  done <<< "$longer"
  git -C "$repository" ls-files -- ":(glob)**/$1/**" ":(glob)**/$1[.-]*" "${others[@]}"
}

# removed_at prints when the default branch took the commit that dropped the app's namespace, or nothing when it never
# held the namespace, as a repository made anew never did.
removed_at() {
  git -C "$work/repository" log -1 --first-parent --diff-merges=first-parent --no-patch --no-renames --diff-filter=D \
    --format=%ct HEAD -- "cluster/$1-namespace.json"
}

# drop_secrets deletes the metadata of each secret the app holds, which removes every version of the secret. It returns 1
# and deletes none when the app holds a path below a secret, which the Job's policy cannot reach.
drop_secrets() {
  local app=$1 secrets secret
  secrets=$(step "listing the secrets of the removed app $app" children "$APP_SECRETS/$app/") || exit 1
  [ -n "$secrets" ] || return 0
  while IFS= read -r secret; do
    if [[ ! $secret =~ ^\.?[A-Za-z0-9_-][A-Za-z0-9._-]*$ ]]; then
      say "the removed app $app holds a path that is no secret's name, so this Job deleted none of its secrets"
      return 1
    fi
  done <<< "$secrets"
  while IFS= read -r secret; do
    step "deleting a secret of the removed app $app" delete_absent "$APP_SECRETS/$app/$secret"
  done <<< "$secrets"
  say "deleted every secret of the removed app $app"
}

# drop_removed_apps reads the namespaces after the apps, and the repository afresh before it judges each missing app, so
# an app added while the Job runs shows in a later read.
drop_removed_apps() {
  local apps app namespaces files removed now kept=''
  apps=$(step "listing the apps that hold secrets" children "$APP_SECRETS/") || exit 1
  [ -n "$apps" ] || return 0
  namespaces=$(step "reading the cluster's namespaces" kubectl get namespaces --output name) || exit 1
  namespaces=$'\n'$namespaces$'\n'
  # Every cluster has kube-system, so a list without it tells nothing about an app.
  [[ $namespaces == *$'\nnamespace/kube-system\n'* ]] ||
    fail "the cluster's list of namespaces lacks kube-system, so this Job deleted no app's secrets"
  now=$(date +%s)
  while IFS= read -r app; do
    app=${app%/}
    # OpenBao's roles take a login from an app- namespace alone, so another name is no app's.
    [[ $app =~ ^app-[a-z0-9-]+$ ]] || continue
    [[ $namespaces != *$'\n'"namespace/$app"$'\n'* ]] || continue
    step "cloning the cluster repository again" fetch "$INIT_FILE"
    files=$(step "reading which files of $app the cluster repository holds" files_of "$app") || exit 1
    if [ -n "$files" ]; then
      say "kept the secrets of $app, whose namespace is missing, since the cluster repository still holds ${files%%$'\n'*}"
      continue
    fi
    removed=$(step "reading from the cluster repository whether $app was removed" removed_at "$app") || exit 1
    if [ -z "$removed" ] || [ "$((now - removed))" -lt "$REMOVED_FOR" ]; then
      say "kept the secrets of $app, whose namespace is missing, since the cluster repository did not drop the app more than a day ago"
      continue
    fi
    drop_secrets "$app" || kept+=" $app"
  done <<< "$apps"
  [ -z "$kept" ] || fail "a person has to delete the secrets of these removed apps:$kept"
}

main() {
  local name auths accessor
  for name in MITSTACK_OPENBAO_ADDR MITSTACK_OPENBAO_CA MITSTACK_OPENBAO_JWT_FILE MITSTACK_OPENBAO_SETUP_ROLE \
    MITSTACK_REPOSITORY_URL MITSTACK_RECIPIENT_FILE MITSTACK_KNOWN_HOSTS_FILE MITSTACK_DEPLOY_KEY_FILE \
    MITSTACK_ROOT_TOKEN_PATH MITSTACK_ROOT_TOKEN_FILE MITSTACK_CERTIFICATE_PATH MITSTACK_SEALED_TO_ANNOTATION GNUPGHOME \
    MITSTACK_KNOWN_VALUE_PATH MITSTACK_KNOWN_VALUE MITSTACK_HARBOR_PUSHERS MITSTACK_HARBOR_ISSUER MITSTACK_HARBOR_ENGINE MITSTACK_HARBOR_ENGINE_SHA256 \
    MITSTACK_HARBOR_ENGINE_VERSION MITSTACK_HARBOR_ENGINE_ACCOUNT MITSTACK_HARBOR_ENGINE_ROLE MITSTACK_HARBOR_NAMESPACE; do
    [ -n "${!name:-}" ] || fail "$name is not set"
  done
  check_declaration
  mkdir -p "$GNUPGHOME"
  chmod 0700 "$GNUPGHOME"
  work=$(mktemp -d)
  trap 'settle_fresh; rm -rf "$work"' EXIT
  # The Job's deadline ends the pod with SIGTERM, which then runs the EXIT trap.
  trap 'exit 1' TERM
  use_deploy_key

  step "cloning the cluster repository" fetch "$INIT_FILE" "$MITSTACK_ROOT_TOKEN_PATH" "$MITSTACK_CERTIFICATE_PATH"
  if [ -e "$work/repository/$MITSTACK_ROOT_TOKEN_PATH" ]; then
    adopt
  fi
  log_in
  auths=$(step "reading OpenBao's auth methods" bao GET sys/auth) || exit 1
  accessor=$(step "reading the Kubernetes auth accessor" accessor_in "$auths") || exit 1
  write_declared "$accessor"
  delete_retired
  say "wrote every declared policy and role, and deleted every retired one"
  keep_harbor_logins "$auths"
  step "keeping the known value the node report reads" keep_known_value
  drop_removed_apps
}

main "$@"
