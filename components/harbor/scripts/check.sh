#!/usr/bin/env bash
# Pushes one image built from nothing to Harbor through its address, pulls it back with the pull account, fails when
# Harbor serves it to an anonymous pull or holds a public project, and reports the pushed digest.
# Usage: HARBOR_API=<Harbor's core URL> HARBOR_ADMIN_PASSWORD_FILE=<file> MITSTACK_REGISTRY_HOST=<host>
#   MITSTACK_PULL_CONFIG=<docker config file> MITSTACK_CHECK_PROJECT=<project> MITSTACK_TERMINATION_LOG=<file> check.sh
# It exists so a Harbor that stops storing, serving or guarding images shows as a failed Job in the node report.
set -euo pipefail
shopt -s inherit_errexit

# The last line of the log is the failed pod's message, which the node report carries.
fail() {
  printf 'harbor check: %s\n' "$*" >&2
  exit 1
}

for name in HARBOR_API HARBOR_ADMIN_PASSWORD_FILE MITSTACK_REGISTRY_HOST MITSTACK_PULL_CONFIG MITSTACK_CHECK_PROJECT \
  MITSTACK_TERMINATION_LOG; do
  [ -n "${!name:-}" ] || fail "$name is not set"
done
readonly registry="https://$MITSTACK_REGISTRY_HOST" repository="$MITSTACK_CHECK_PROJECT/probe" tag=check
readonly manifest_type=application/vnd.oci.image.manifest.v1+json

password=$(<"$HARBOR_ADMIN_PASSWORD_FILE") || fail "the admin password cannot be read"
[[ $password =~ ^[A-Za-z0-9]+$ ]] || fail "the admin password holds a character a curl config line cannot carry"
[ -s "$MITSTACK_PULL_CONFIG" ] || fail "no pull account exists yet, which the pull account Job writes"
pull_account=$(jq -er --arg host "$MITSTACK_REGISTRY_HOST" '.auths[$host].auth' "$MITSTACK_PULL_CONFIG" | base64 -d) ||
  fail "the pull account names no account for $MITSTACK_REGISTRY_HOST"
[[ $pull_account =~ ^[A-Za-z0-9\$._:-]+$ ]] || fail "the pull account holds a character a curl config line cannot carry"
work=$(mktemp -d)

# token <user:password, or nothing> <actions> prints a registry token for the repository, with the account on curl's
# standard input so it never shows in a process list.
token() {
  { [ -z "$1" ] || printf 'user = "%s"\n' "$1"; } |
    curl -sSf --config - "$registry/service/token?service=harbor-registry&scope=repository:$repository:$2" | jq -er .token
}

# call <token> <curl arguments> calls the registry with the token on curl's standard input.
call() {
  local bearer=$1
  shift
  printf 'header = "Authorization: Bearer %s"\n' "$bearer" | curl -sS --config - "$@"
}

digest_of() { printf 'sha256:%s' "$(sha256sum "$1" | cut -d' ' -f1)"; }

# push_blob <file> uploads the file as a blob of the repository.
push_blob() {
  local location code
  location=$(call "$push" -f -X POST -o /dev/null -w '%header{location}' "$registry/v2/$repository/blobs/uploads/") ||
    fail "Harbor refused to start an upload"
  if [[ $location == /* ]]; then
    location=$registry$location
  fi
  if [[ $location == *\?* ]]; then
    location+='&'
  else
    location+='?'
  fi
  code=$(call "$push" -X PUT -o /dev/null -w '%{http_code}' -H 'Content-Type: application/octet-stream' \
    --data-binary "@$1" "${location}digest=$(digest_of "$1")")
  [ "$code" = 201 ] || fail "Harbor answered $code to the upload of a blob"
}

project=$(jq -cn --arg name "$MITSTACK_CHECK_PROJECT" '{project_name: $name, metadata: {public: "false"}}')
code=$(printf 'user = "admin:%s"\n' "$password" | curl -sS --config - -o /dev/null -w '%{http_code}' -X POST \
  -H 'Content-Type: application/json' --data "$project" "$HARBOR_API/api/v2.0/projects")
[[ $code == 201 || $code == 409 ]] || fail "Harbor answered $code to creating the project $MITSTACK_CHECK_PROJECT"

# The image is one empty tar archive, 1024 zero bytes, and the config that names it.
head -c 1024 /dev/zero >"$work/layer"
jq -cn --arg layer "$(digest_of "$work/layer")" \
  '{architecture: "amd64", os: "linux", rootfs: {type: "layers", diff_ids: [$layer]}, config: {}}' >"$work/config"
jq -cn --arg type "$manifest_type" --arg config "$(digest_of "$work/config")" --argjson config_size "$(stat -c %s "$work/config")" \
  --arg layer "$(digest_of "$work/layer")" \
  '{schemaVersion: 2, mediaType: $type,
    config: {mediaType: "application/vnd.oci.image.config.v1+json", digest: $config, size: $config_size},
    layers: [{mediaType: "application/vnd.oci.image.layer.v1.tar", digest: $layer, size: 1024}]}' >"$work/manifest"
pushed=$(digest_of "$work/manifest")

push=$(token "admin:$password" push,pull) || fail "Harbor gave the admin no token to push"
push_blob "$work/layer"
push_blob "$work/config"
code=$(call "$push" -X PUT -o /dev/null -w '%{http_code}' -H "Content-Type: $manifest_type" --data-binary "@$work/manifest" \
  "$registry/v2/$repository/manifests/$tag")
[ "$code" = 201 ] || fail "Harbor answered $code to the push of the image's manifest"

pull=$(token "$pull_account" pull) || fail "Harbor gave the pull account no token"
call "$pull" -f -o "$work/pulled" -H "Accept: $manifest_type" "$registry/v2/$repository/manifests/$tag" ||
  fail "the pull account cannot pull the image back"
[ "$(digest_of "$work/pulled")" = "$pushed" ] || fail "the image pulled back is not the image pushed"

anonymous=$(token "" pull) || fail "Harbor gave an anonymous caller no token"
code=$(call "$anonymous" -o /dev/null -w '%{http_code}' -H "Accept: $manifest_type" "$registry/v2/$repository/manifests/$tag")
[ "$code" != 200 ] || fail "Harbor serves an anonymous pull of $repository"

# Any project on the first page of public ones fails the check, so one page names enough of them.
public=$(printf 'user = "admin:%s"\n' "$password" | curl -sSf --config - "$HARBOR_API/api/v2.0/projects?public=true&page_size=10" |
  jq -r '[.[].name] | join(", ")') || fail "Harbor refused to list its public projects"
[ -z "$public" ] || fail "Harbor holds the public project $public, which serves anonymous pulls"

printf '%s\n' "$pushed" >"$MITSTACK_TERMINATION_LOG"
echo "harbor check: digest=$pushed"
