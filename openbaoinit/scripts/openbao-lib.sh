#!/usr/bin/env bash
# Holds the OpenBao, Git and gpg steps that OpenBao's init Job and its setup Job share, rendered in front of each.
# Usage: none of its own; each Job's script follows it in one bash -c, sets WHO before its first step and defines step,
# which makes one named request in that Job's way.
# It exists so both Jobs send each request, judge each answer and write each declared policy and role the same way.
set -euo pipefail

readonly INIT_FILE=openbao-init.asc
# FINAL is what bao returns for a status OpenBao's documentation calls a fault in the request, which no wait changes;
# DENIED and MISSING are the two such statuses a caller tells apart, 403 and 404.
readonly FINAL=120 DENIED=121 MISSING=122
token=""
work=""

say() {
  echo "$WHO: $*" >&2
}

fail() {
  say "$*"
  exit 1
}

status() {
  printf '%s' "${1##*$'\n'}"
}

body() {
  printf '%s' "${1%$'\n'*}"
}

token_header() {
  if [ -n "$token" ]; then
    printf 'X-Vault-Token: %s\n' "$token"
  fi
}

# send has curl read the token as a header on stdin and the request body through a file descriptor, so neither
# reaches the process list.
send() {
  local data=$1
  shift
  if [ -n "$data" ]; then
    token_header | curl "$@" -H 'Content-Type: application/json' --data-binary @<(printf '%s' "$data")
  else
    token_header | curl "$@"
  fi
}

bao() {
  local method=$1 path=$2 data=${3-} answer code
  if ! answer=$(send "$data" -sS --proto '=https' --tlsv1.2 --cacert "$MITSTACK_OPENBAO_CA" --connect-timeout 5 --max-time 30 \
    -X "$method" -H @- -w '\n%{http_code}' "$MITSTACK_OPENBAO_ADDR/v1/$path"); then
    say "OpenBao did not answer $method $path"
    return 1
  fi
  code=$(status "$answer")
  case $code in
    2??) body "$answer" ;;
    403) say "OpenBao answered $code to $method $path"; return "$DENIED" ;;
    404) say "OpenBao answered $code to $method $path"; return "$MISSING" ;;
    400 | 405) say "OpenBao answered $code to $method $path"; return "$FINAL" ;;
    *) say "OpenBao answered $code to $method $path"; return 1 ;;
  esac
}

# use_deploy_key has Git reach GitHub only with the write deploy key and only a host key it already knows. ssh refuses
# a key file others may read, so the key is copied to a file of this user's own.
use_deploy_key() {
  install -m 0600 "$MITSTACK_DEPLOY_KEY_FILE" "$work/deploy-key"
  export GIT_SSH_COMMAND="ssh -i $work/deploy-key -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$MITSTACK_KNOWN_HOSTS_FILE -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=4"
  export GIT_TERMINAL_PROMPT=0
}

# clone_files clones the whole history, which tells the setup Job whether the init file was replaced, but takes the
# content of the files named alone, since the pod's memory disk does not hold every file of the repository.
clone_files() {
  local repository=$work/repository
  rm -rf "$repository"
  git clone --quiet --filter=blob:none --no-checkout "$MITSTACK_REPOSITORY_URL" "$repository" &&
    printf '/%s\n' "$@" | git -C "$repository" sparse-checkout set --no-cone --stdin &&
    git -C "$repository" checkout --quiet
}

# fetch clones the files named afresh, so each try reads what the default branch holds now, and keeps git's stderr in
# memory, since a full disk takes no log.
fetch() {
  local printed
  if ! printed=$(clone_files "$@" 2>&1); then
    say "cloning the cluster repository failed: $(printf '%s\n' "${printed:-git printed nothing}" | tail -n 3)"
    return 1
  fi
}

init_file_holds() {
  [ -e "$work/repository/$INIT_FILE" ] && [ "$(cat "$work/repository/$INIT_FILE")" = "$(printf '%s' "$1")" ]
}

# push commits as $WHO@mitstack.dev, the author by which the setup Job tells its own commits apart.
push() {
  local repository=$1 message=$2
  git -C "$repository" -c user.name="mitstack OpenBao $WHO" -c user.email="$WHO@mitstack.dev" commit --quiet -m "$message" &&
    git -C "$repository" push --quiet origin HEAD
}

encrypt() {
  gpg --batch --quiet --armor --recipient-file "$MITSTACK_RECIPIENT_FILE" --encrypt
}

# armor wraps the binary PGP message on stdin in ASCII armor without the CRC24 footer RFC 9580 section 6.1 says not to add.
armor() {
  printf -- '-----BEGIN PGP MESSAGE-----\n\n'
  openssl base64
  printf -- '-----END PGP MESSAGE-----\n'
}

kubernetes_accessor() {
  local listed
  listed=$(bao GET sys/auth) || return
  accessor_in "$listed"
}

# accessor_in prints the Kubernetes auth method's accessor from OpenBao's list of auth methods.
accessor_in() {
  printf '%s' "$1" |
    jq -er '(.data // .)["kubernetes/"].accessor // empty | select(test("^[A-Za-z0-9_-]+$"))' || return 1
}

declared() {
  printf '%s' "$MITSTACK_OPENBAO_DECLARED" | jq -c "$1[]"
}

# check_declaration fails unless every name the declaration holds is one word a request path carries as it is.
check_declaration() {
  printf '%s' "${MITSTACK_OPENBAO_DECLARED:-}" | jq -e '
    [(.policies[], .roles[]).name, .retired.policies[], .retired.roles[]]
    | length > 0 and all(type == "string" and test("^[a-z0-9-]+$"))' > /dev/null ||
    fail "MITSTACK_OPENBAO_DECLARED is no declaration of policies and roles this Job can write"
}

# policy_request names the accessor in each path, since a policy reads a service account's metadata through it.
policy_request() {
  printf '%s' "$1" | jq -c --arg accessor "$2" '
    .paths | map("path \"\(.path | gsub("KUBERNETES_ACCESSOR"; $accessor))\" {\n  capabilities = [\(.capabilities | map("\"\(.)\"") | join(", "))]\n}\n")
    | {policy: join("")}'
}

# listed prints the declaration's list named by its path, or ends the run, since a loop reading a failed list would
# write or delete nothing and still report it did.
listed() {
  local entries
  entries=$(declared "$1") || fail "reading $1 from the declaration failed"
  printf '%s' "$entries"
}

# write_declared writes every declared policy, then every declared role, with the token held, so no role names a
# policy OpenBao does not hold yet.
write_declared() {
  local accessor=$1 entries entry name request
  entries=$(listed .policies)
  while IFS= read -r entry; do
    [ -n "$entry" ] || continue
    name=$(printf '%s' "$entry" | jq -r .name) || fail "reading a declared policy's name failed"
    request=$(policy_request "$entry" "$accessor") || fail "building the policy $name failed"
    step "writing the policy $name" bao POST "sys/policies/acl/$name" "$request" > /dev/null
  done <<< "$entries"
  entries=$(listed .roles)
  while IFS= read -r entry; do
    [ -n "$entry" ] || continue
    name=$(printf '%s' "$entry" | jq -r .name) || fail "reading a declared role's name failed"
    request=$(printf '%s' "$entry" | jq -c .role) || fail "building the role $name failed"
    step "writing the role $name" bao POST "auth/kubernetes/role/$name" "$request" > /dev/null
  done <<< "$entries"
}

delete_absent() {
  local refused=0
  bao DELETE "$1" > /dev/null || refused=$?
  [ "$refused" -eq 0 ] || [ "$refused" -eq "$MISSING" ] || return "$refused"
}

# delete_retired deletes each retired role, then each retired policy, so no role is left naming a deleted policy.
delete_retired() {
  local names name
  names=$(listed .retired.roles | jq -r .) || fail "reading the retired roles failed"
  while IFS= read -r name; do
    [ -n "$name" ] || continue
    step "deleting the retired role $name" delete_absent "auth/kubernetes/role/$name"
  done <<< "$names"
  names=$(listed .retired.policies | jq -r .) || fail "reading the retired policies failed"
  while IFS= read -r name; do
    [ -n "$name" ] || continue
    step "deleting the retired policy $name" delete_absent "sys/policies/acl/$name"
  done <<< "$names"
}
