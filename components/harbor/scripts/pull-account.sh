#!/usr/bin/env bash
# Makes every public Harbor project private, replaces the pull account with a robot account that lives a day and may
# pull from every project, writes it as a docker config Secret, and deletes this Job's expired accounts.
# Usage: HARBOR_API=<Harbor's core URL> HARBOR_ADMIN_PASSWORD_FILE=<file> MITSTACK_REGISTRY_HOST=<host>
#   MITSTACK_PULL_SECRET=<Secret> MITSTACK_HARBOR_NAMESPACE=<namespace> pull-account.sh
# It exists so no pull from Harbor goes without an account, and no account outlives a day.
set -euo pipefail
shopt -s inherit_errexit

# The last line of the log is the failed pod's message, which the node report carries.
fail() {
  printf 'harbor pull account: %s\n' "$*" >&2
  exit 1
}

for name in HARBOR_API HARBOR_ADMIN_PASSWORD_FILE MITSTACK_REGISTRY_HOST MITSTACK_PULL_SECRET MITSTACK_HARBOR_NAMESPACE; do
  [ -n "${!name:-}" ] || fail "$name is not set"
done
readonly prefix=mitstack-pull-

password=$(<"$HARBOR_ADMIN_PASSWORD_FILE") || fail "the admin password cannot be read"
[[ $password =~ ^[A-Za-z0-9]+$ ]] || fail "the admin password holds a character a curl config line cannot carry"

# harbor <method> <path> [body] calls Harbor's API as its admin, whose password reaches curl on its standard input.
harbor() {
  local args=(-sSf --config - -X "$1" -H 'Content-Type: application/json')
  [ -z "${3:-}" ] || args+=(--data "$3")
  printf 'user = "admin:%s"\n' "$password" | curl "${args[@]}" "$HARBOR_API/api/v2.0$2" || fail "Harbor refused $1 $2"
}

public=$(harbor GET '/projects?public=true&page_size=100' | jq -r '.[] | .project_id')
for id in $public; do
  harbor PUT "/projects/$id" '{"metadata":{"public":"false"}}' >/dev/null
  echo "harbor pull account: made project $id private"
done

request=$(jq -cn --arg name "$prefix$(date -u +%Y%m%d%H%M%S)" '{name: $name, level: "system", duration: 1,
  permissions: [{kind: "project", namespace: "*", access: [{resource: "repository", action: "pull"}]}]}')
robot=$(harbor POST /robots "$request")
auth=$(jq -j '.name + ":" + .secret' <<<"$robot" | base64 -w0)
jq -n --arg name "$MITSTACK_PULL_SECRET" --arg namespace "$MITSTACK_HARBOR_NAMESPACE" --arg host "$MITSTACK_REGISTRY_HOST" --arg auth "$auth" \
  '{apiVersion: "v1", kind: "Secret", type: "kubernetes.io/dockerconfigjson", metadata: {name: $name, namespace: $namespace},
    data: {".dockerconfigjson": ({auths: {($host): {auth: $auth}}} | tojson | @base64)}}' |
  kubectl apply --server-side --field-manager=mitstack-harbor-pull-account -f - >/dev/null || fail "the Secret $MITSTACK_PULL_SECRET cannot be written"
echo "harbor pull account: $(jq -r .name <<<"$robot") pulls until $(jq -r .expires_at <<<"$robot")"

expired=$(harbor GET '/robots?page_size=100' | jq -r --arg prefix "robot\$$prefix" --argjson now "$(date -u +%s)" \
  '.[] | select((.name | startswith($prefix)) and .expires_at > 0 and .expires_at <= $now) | .id')
for id in $expired; do
  harbor DELETE "/robots/$id" >/dev/null
  echo "harbor pull account: deleted the expired account $id"
done
