#!/usr/bin/env bash
# Keeps OpenBao's Harbor engine on a robot account of its own: creates each listed project Harbor lacks, has each
# listed project scan each image pushed to it, makes the account for the listed projects unless OpenBao holds it and
# Harbor takes it, and deletes the engine's other accounts, every one of them once no project is listed.
# Usage: HARBOR_API=<Harbor's core URL> HARBOR_ADMIN_PASSWORD_FILE=<file> MITSTACK_HARBOR_PROJECTS=<JSON list of projects>
#   MITSTACK_OPENBAO_ADDR=<URL> MITSTACK_OPENBAO_CA=<file> MITSTACK_OPENBAO_JWT_FILE=<file> MITSTACK_OPENBAO_ROLE=<role>
#   engine-account.sh
# It exists so the engine makes each run's robot with an account that may create and delete robots only in the listed
# projects, and no such account outlives the list.
set -euo pipefail
shopt -s inherit_errexit

fail() {
  printf 'harbor engine account: %s\n' "$*" >&2
  exit 1
}

say() {
  printf 'harbor engine account: %s\n' "$*"
}

for name in HARBOR_API HARBOR_ADMIN_PASSWORD_FILE MITSTACK_HARBOR_PROJECTS MITSTACK_OPENBAO_ADDR MITSTACK_OPENBAO_CA \
  MITSTACK_OPENBAO_JWT_FILE MITSTACK_OPENBAO_ROLE; do
  [ -n "${!name:-}" ] || fail "$name is not set"
done
jq -e 'type == "array" and all(.[]; type == "string" and test("^[a-z0-9]+([._-][a-z0-9]+)*$"))' \
  <<<"$MITSTACK_HARBOR_PROJECTS" >/dev/null || fail "MITSTACK_HARBOR_PROJECTS is no list of Harbor project names"
readonly prefix=mitstack-engine-
# Harbor names a robot robot$<name>. The kubelet turns two dollar signs in a row in this script into one, so the sign
# never stands directly before a variable here.
readonly robot_prefix='robot$'

password=$(<"$HARBOR_ADMIN_PASSWORD_FILE") || fail "the admin password cannot be read"
[[ $password =~ ^[A-Za-z0-9]+$ ]] || fail "the admin password holds a character a curl config line cannot carry"

# harbor <method> <path> [body] [header] calls Harbor's API as its admin, whose password reaches curl on its standard
# input.
harbor() {
  local args=(-sSf --config - -X "$1" -H 'Content-Type: application/json')
  [ -z "${3:-}" ] || args+=(--data "$3")
  [ -z "${4:-}" ] || args+=(-H "$4")
  printf 'user = "admin:%s"\n' "$password" | curl "${args[@]}" "$HARBOR_API/api/v2.0$2" || fail "Harbor refused $1 $2"
}

token=""

# bao <method> <path> [body] calls OpenBao with the token held, which reaches curl on its standard input and the body
# through a file descriptor, so neither reaches the process list. A call OpenBao refuses fails and prints its answer.
bao() {
  local args=(-sS --fail-with-body --proto '=https' --cacert "$MITSTACK_OPENBAO_CA" -X "$1" -H @- -H 'Content-Type: application/json')
  # A process substitution's descriptor closes with the command that opened it, so curl opens it in the same command.
  if [ -n "${3:-}" ]; then
    printf 'X-Vault-Token: %s\n' "$token" | curl "${args[@]}" --data-binary @<(printf '%s' "$3") "$MITSTACK_OPENBAO_ADDR/v1/$2"
  else
    printf 'X-Vault-Token: %s\n' "$token" | curl "${args[@]}" "$MITSTACK_OPENBAO_ADDR/v1/$2"
  fi
}

# revoke ends the token at once; one left behind lapses with its role's five-minute lifetime.
revoke() {
  bao POST auth/token/revoke-self >/dev/null || printf 'harbor engine account: OpenBao kept this Job'"'"'s token, which lapses in five minutes\n' >&2
}

log_in() {
  local request answer
  request=$(jq -cn --arg role "$MITSTACK_OPENBAO_ROLE" --rawfile jwt "$MITSTACK_OPENBAO_JWT_FILE" '{role: $role, jwt: ($jwt | rtrimstr("\n"))}') ||
    fail "the service account token at $MITSTACK_OPENBAO_JWT_FILE cannot be read"
  answer=$(curl -sSf --proto '=https' --cacert "$MITSTACK_OPENBAO_CA" -H 'Content-Type: application/json' \
    --data-binary @<(printf '%s' "$request") "$MITSTACK_OPENBAO_ADDR/v1/auth/kubernetes/login") ||
    fail "OpenBao refused this Job's login through the role $MITSTACK_OPENBAO_ROLE, which the OpenBao setup Job writes while a repository pushes to Harbor"
  token=$(jq -er '.auth.client_token | select(test("^[A-Za-z0-9._-]+$"))' <<<"$answer") || fail "OpenBao's answer to the login holds no token"
  trap revoke EXIT
}

# project_exists asks Harbor's exact name check, since Harbor's project list matches a name as a substring.
project_exists() {
  local status
  status=$(printf 'user = "admin:%s"\n' "$password" | curl -sS --config - --head -o /dev/null -w '%{http_code}' \
    "$HARBOR_API/api/v2.0/projects?project_name=$1") || fail "asking Harbor whether the project $1 exists failed"
  case $status in
    200) return 0 ;;
    404) return 1 ;;
    *) fail "Harbor answered $status to asking whether the project $1 exists" ;;
  esac
}

# scan_on_push has Harbor scan each image pushed to the project, naming it by the header without which Harbor reads a
# name as an id; Harbor keeps each metadata key the update leaves out.
scan_on_push() {
  local by_name='X-Is-Resource-Name: true' scanning
  scanning=$(harbor GET "/projects/$1" "" "$by_name" | jq -r '.metadata.auto_scan // "false"') ||
    fail "reading whether the project $1 scans on push failed"
  [ "$scanning" != true ] || return 0
  harbor PUT "/projects/$1" '{"metadata":{"auto_scan":"true"}}' "$by_name" >/dev/null
  say "the project $1 scans each image pushed to it"
}

keep_listed_projects() {
  local project
  for project in $(jq -r 'unique | .[]' <<<"$MITSTACK_HARBOR_PROJECTS"); do
    if project_exists "$project"; then
      scan_on_push "$project"
      continue
    fi
    harbor POST /projects "$(jq -cn --arg project "$project" '{project_name: $project, metadata: {public: "false", auto_scan: "true"}}')" >/dev/null
    say "created the private project $project, which scans each image pushed to it"
  done
}

account_request() {
  jq -cn --arg name "$1" --argjson projects "$MITSTACK_HARBOR_PROJECTS" '{name: $name, level: "system", duration: -1,
    permissions: ([{kind: "system", namespace: "/", access: [{resource: "robot", action: "list"}]}] + ($projects | unique | map({kind: "project",
      namespace: ., access: [{resource: "robot", action: "create"}, {resource: "robot", action: "delete"},
        {resource: "repository", action: "pull"}, {resource: "repository", action: "push"}]})))}'
}

# list_robots prints every robot Harbor holds as one JSON list, reading Harbor's list a page at a time.
list_robots() {
  local page=1 robots='[]' answer
  while :; do
    # Harbor may answer an empty page as null.
    answer=$(harbor GET "/robots?page=$page&page_size=100" | jq -c '. // []')
    robots=$(jq -c --argjson page "$answer" '. + $page' <<<"$robots")
    [ "$(jq length <<<"$answer")" -eq 100 ] || break
    page=$((page + 1))
  done
  printf '%s' "$robots"
}

# held_account prints the account OpenBao's engine holds, or nothing when OpenBao answers that it holds none.
held_account() {
  local answer status
  answer=$(printf 'X-Vault-Token: %s\n' "$token" | curl -sS --proto '=https' --cacert "$MITSTACK_OPENBAO_CA" -H @- \
    -w '\n%{http_code}' "$MITSTACK_OPENBAO_ADDR/v1/harbor/config") || fail "reading the engine's account from OpenBao failed, so this Job changed nothing"
  status=${answer##*$'\n'}
  case $status in
    200) jq -er '.data.username' <<<"${answer%$'\n'*}" || fail "OpenBao's answer names no account for the engine, so this Job changed nothing" ;;
    # An engine that holds no account answers 404 without an error, and one OpenBao could not start answers it with one.
    404) [ -z "${answer%$'\n'*}" ] || jq -e '.errors // [] | length == 0' <<<"${answer%$'\n'*}" >/dev/null ||
      fail "OpenBao answered 404 to reading the engine's account, so this Job stops here: ${answer%$'\n'*}" ;;
    *) fail "OpenBao answered $status to reading the engine's account, so this Job changed nothing" ;;
  esac
}

# harbor_takes has the engine check the account it holds against Harbor, writing the name alone so the password stays,
# and returns 1 when OpenBao answers 400.
harbor_takes() {
  local status
  status=$(printf 'X-Vault-Token: %s\n' "$token" | curl -sS --proto '=https' --cacert "$MITSTACK_OPENBAO_CA" -H @- -H 'Content-Type: application/json' \
    --data-binary @<(jq -cn --arg username "$1" '{username: $username}') -o /dev/null -w '%{http_code}' "$MITSTACK_OPENBAO_ADDR/v1/harbor/config") ||
    fail "asking OpenBao's engine to check the account $1 against Harbor failed, so this Job changed nothing"
  case $status in
    2??) return 0 ;;
    400) return 1 ;;
    *) fail "OpenBao answered $status to checking the engine's account $1 against Harbor, so this Job changed nothing" ;;
  esac
}

# delete_engine_accounts deletes each of the engine's accounts in robots but keep.
delete_engine_accounts() {
  local robots=$1 keep=$2 id
  for id in $(jq -r --arg prefix "$robot_prefix$prefix" --arg keep "$keep" '.[] | select((.name | startswith($prefix)) and .name != $keep) | .id' <<<"$robots"); do
    harbor DELETE "/robots/$id" >/dev/null
    say "deleted the engine's earlier account $id"
  done
}

main() {
  local name account robots held robot config refusal id
  if jq -e 'length == 0' <<<"$MITSTACK_HARBOR_PROJECTS" >/dev/null; then
    # Assigned apart, since a failure inside a substitution passed as an argument does not end the script.
    robots=$(list_robots)
    delete_engine_accounts "$robots" ""
    say "no repository pushes to Harbor, so the engine holds no account"
    return
  fi
  # The account's name follows the listed projects, so a changed list makes a new account.
  name=$prefix$(jq -cj unique <<<"$MITSTACK_HARBOR_PROJECTS" | sha256sum | cut -c1-12)
  account=$robot_prefix$name
  log_in
  keep_listed_projects
  robots=$(list_robots)
  held=$(held_account)
  if [ "$held" = "$account" ] && jq -e --arg held "$held" 'any(.[]; .name == $held)' <<<"$robots" >/dev/null; then
    if harbor_takes "$held"; then
      say "OpenBao's engine holds the account $held made for the listed projects, and Harbor takes it"
      delete_engine_accounts "$robots" "$held"
      return
    fi
    say "Harbor refused the account $held OpenBao's engine holds, so this Job replaces it"
  fi
  # An account of this name here is one Harbor refused, or one left by a run that ended before writing it.
  for id in $(jq -r --arg account "$account" '.[] | select(.name == $account) | .id' <<<"$robots"); do
    harbor DELETE "/robots/$id" >/dev/null
  done
  robot=$(harbor POST /robots "$(account_request "$name")")
  # The engine keeps the password it held when a write names none, so an answer without its secret is refused here.
  if ! config=$(jq -ce --arg url "$HARBOR_API" 'select(.name and .secret) | {url: $url, username: .name, password: .secret}' <<<"$robot"); then
    harbor DELETE "/robots/$(jq -r .id <<<"$robot")" >/dev/null
    fail "Harbor's answer to creating the engine's account holds no name or secret, so this Job deleted it and the engine keeps the account it held"
  fi
  if ! refusal=$(bao POST harbor/config "$config"); then
    # A write whose answer was lost may have stored the account, so only one OpenBao does not hold is deleted.
    held=$(held_account)
    if [ "$held" = "$account" ]; then
      fail "writing the account to OpenBao failed, yet OpenBao holds one named $held, so it stays in Harbor and the next run checks it"
    fi
    harbor DELETE "/robots/$(jq -r .id <<<"$robot")" >/dev/null
    fail "OpenBao did not store the engine's account $(jq -r .name <<<"$robot"), so this Job deleted it and the engine keeps the account it held: $refusal"
  fi
  say "OpenBao's engine holds the account $(jq -r .name <<<"$robot") for the listed projects"
  delete_engine_accounts "$robots" "$account"
}

main "$@"
