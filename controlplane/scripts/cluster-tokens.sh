#!/usr/bin/env bash
# Fetches the cluster's own credentials from the platform. enrol, once the
# Kubernetes API says it may create and patch each Secret it writes, spends
# the one-time enrolment token for the report token, Argo CD's notification
# token and the cluster repository's token; renew trades the report token for fresh
# tokens for the cluster repository and each app slice's repository; lease
# trades it, in one call, for the telemetry Collector's push token whenever
# the one its Secret holds has 11 hours or fewer left or was leased for other
# signals than LEASE_SIGNALS, writes the token that Secret then holds into the Secret of the Collector's cluster copy on
# every run, then gives its own CronJob's finished Jobs without a TTL the one-day TTL; runner-lease trades it
# for the runner scale set's GitHub token on every run, since each lives an
# hour, restarts the scale set's listener so it registers with the new one,
# and writes the same token for the node report's runner sweep. Each token
# goes into the Secret that uses it. bucket-lease trades it for a key to a
# backup bucket that lives LEASE_HOURS, and writes the key's two halves and its
# expiry into LEASE_KEY_DIR alone, for the snapshot beside it to sign with; given
# LEASE_KEY_SECRET, it asks for none while the key that Secret holds has more
# than LEASE_KEY_KEEP_HOURS left, which must be fewer than LEASE_HOURS. A caller
# that also leases on a schedule sets LEASE_KEY_KEEP_HOURS above the period
# between its runs, so a key kept still lives when the next run comes. A cluster whose
# REPOSITORY_CREDENTIAL is deploy-key reads its repository with a sealed
# deploy key, so enrol writes no repository token.
# Usage: PLATFORM_URL=<https origin> SUBSCRIPTION_ID=<id> REPO_URL=<url>
#   REPOSITORY_CREDENTIAL=platform-token|deploy-key cluster-tokens.sh enrol|renew
#   PLATFORM_URL=<https origin> LEASE_RESOURCE=<resource type> cluster-tokens.sh lease|runner-lease
#   PLATFORM_URL=<https origin> LEASE_RESOURCE=<resource type> LEASE_HOURS=<n>
#   LEASE_KEY_DIR=<dir> [LEASE_KEY_SECRET=<namespace>/<Secret> LEASE_KEY_KEEP_HOURS=<n>]
#   cluster-tokens.sh bucket-lease
#   LEASE_SIGNALS names what the push token may write: metrics,logs by
#   default, or metrics,logs,traces.
#   TOKEN_FILE names the bearer token's file, /var/run/mitstack/token by
#   default, and CALL_ATTEMPTS how often enrol and renew retry a 429, a 503 or
#   no answer, 20. LEASE_RETRY_SECONDS is how far into its run each lease,
#   and each Secret renew writes, still starts a call again after no answer or
#   a passing refusal, 600; enrol counts it from the platform's answer.
# It exists because nothing may dial into the cluster, so the cluster asks for
# what it needs.
set -euo pipefail

readonly token_file=${TOKEN_FILE:-/var/run/mitstack/token}
readonly attempts=${CALL_ATTEMPTS:-20}
readonly retry_within=${LEASE_RETRY_SECONDS:-600} retry_pause=15
readonly node_namespace=mitstack-node report_secret=mitstack-report-token
readonly argocd_namespace=argocd repository_secret=cluster-repository notifications_secret=argocd-notifications-secret
readonly kube_api=${KUBE_API:-https://kubernetes.default.svc}
readonly kube_account=${KUBE_ACCOUNT_DIR:-/var/run/secrets/kubernetes.io/serviceaccount}
readonly push_namespace=kube-system push_secret=mitstack-telemetry-token lease_expiry=mitstack.dev/lease-expires-at
readonly push_copy_namespace=mitstack-telemetry
readonly lease_signals_key=mitstack.dev/lease-signals lease_signals=${LEASE_SIGNALS:-metrics,logs}
readonly renew_within=$((11 * 3600)) longest_lease=$((24 * 3600))
readonly runners_namespace=mitstack-runners runner_secret=mitstack-runner-token longest_runner_lease=$((65 * 60))
readonly sweep_secret=mitstack-runner-sweep-token
# A bucket key may outlive the hours asked by the minutes the provider takes to mint it, and no more.
readonly mint_slack=$((5 * 60))
readonly listener_selector=app.kubernetes.io%2Fcomponent%3Drunner-scale-set-listener
readonly lease_cronjob=mitstack-telemetry-lease day_long_ttl='{"spec":{"ttlSecondsAfterFinished":86400}}'

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
  echo "cluster-tokens: $*" >&2
  exit 1
}

# post <path> <body file> prints the platform's status and writes its answer to $work/answer, retrying a passing refusal.
post() {
  local attempt status
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    # A command substitution runs without -e, so post_once's own failure has to stop post here.
    status=$(post_once "$1" "$2") || exit
    case $status in
      429 | 503 | 000) sleep 15 ;;
      *) echo "$status"; return 0 ;;
    esac
  done
  echo "$status"
}

# post_once <path> <body file> [curl option...] prints the platform's status for one call, 000 for no answer, and writes
# its answer to $work/answer.
post_once() {
  [ -s "$token_file" ] || fail "no bearer token at $token_file"
  printf 'Authorization: Bearer %s\n' "$(cat "$token_file")" > "$work/headers"
  curl -sS --proto '=https' --tlsv1.2 --connect-timeout 5 --max-time 30 -X POST "${@:3}" \
    -H @"$work/headers" -H 'Content-Type: application/json' --data-binary @"$2" \
    -o "$work/answer" -w '%{http_code}' "$PLATFORM_URL$1" || true
}

# retry_options fills the array named $1 with curl's options to start a call again every $retry_pause seconds after no
# answer or a passing refusal, a 408, 429, 500, 502, 503 or 504, and to start none past $retry_within seconds
# into the run.
retry_options() {
  local -n options=$1
  local window=$((retry_within - SECONDS - retry_pause))
  options=(--retry 0)
  # shellcheck disable=SC2034 # the caller reads the array it names
  [ "$window" -lt 1 ] ||
    options=(--retry "$((window / retry_pause + 1))" --retry-all-errors --retry-delay "$retry_pause" --retry-max-time "$window")
}

# kube_call <method> <API path> [body file [content type]] prints the Kubernetes API's status under the job's own
# account, asking again as retry_options sets out, and writes its answer to $work/kube-answer. A body is a merge patch
# unless a content type is named.
kube_call() {
  local body=() retry
  [ -z "${3:-}" ] || body=(-H "Content-Type: ${4:-application/merge-patch+json}" --data-binary @"$3")
  retry_options retry
  printf 'Authorization: Bearer %s\n' "$(cat "$kube_account/token")" > "$work/kube-headers"
  curl -sS --proto '=https' --cacert "$kube_account/ca.crt" --max-time 10 "${retry[@]}" -X "$1" -H @"$work/kube-headers" "${body[@]}" \
    -o "$work/kube-answer" -w '%{http_code}' "$kube_api$2" || true
}

secret_path() {
  echo "/api/v1/namespaces/$1/secrets/$2"
}

# apply_secret <namespace> <name> applies the Secret in $work/secret server side, asking again as retry_options sets
# out, so a write the API server fails for a passing cause still lands and a second attempt writes the same Secret.
apply_secret() {
  local status
  status=$(kube_call PATCH "$(secret_path "$1" "$2")?fieldManager=mitstack-cluster-tokens&force=true" "$work/secret" application/apply-patch+yaml)
  case $status in
    200 | 201) ;;
    *) fail "could not write the Secret $2 in $1: HTTP $status" ;;
  esac
}

write_report_token() {
  jq -j .reportToken "$work/answer" > "$work/report-token"
  kubectl create secret generic "$report_secret" -n "$node_namespace" --from-file=token="$work/report-token" \
    --dry-run=client -o json > "$work/secret"
  apply_secret "$node_namespace" "$report_secret"
}

# write_repository_token gives Argo CD the cluster repository with the token as its password.
write_repository_token() {
  jq -j .repositoryToken "$work/answer" > "$work/repository-token"
  kubectl create secret generic "$repository_secret" -n "$argocd_namespace" \
    --from-literal=type=git --from-literal=url="$REPO_URL" --from-literal=username=x-access-token \
    --from-file=password="$work/repository-token" --dry-run=client -o json |
    kubectl label --local -f - argocd.argoproj.io/secret-type=repository -o json > "$work/secret"
  apply_secret "$argocd_namespace" "$repository_secret"
}

# write_notification_token gives Argo CD's webhook the platform it posts to as $platform-url and its bearer as $platform-token.
write_notification_token() {
  jq -j .notificationToken "$work/answer" > "$work/notification-token"
  kubectl create secret generic "$notifications_secret" -n "$argocd_namespace" --from-literal=platform-url="$PLATFORM_URL" \
    --from-file=platform-token="$work/notification-token" --dry-run=client -o json > "$work/secret"
  apply_secret "$argocd_namespace" "$notifications_secret"
}

platform_token() {
  [ "$REPOSITORY_CREDENTIAL" = platform-token ]
}

# require_access fails before the enrolment token is spent unless this job may create and patch each Secret an
# enrolment writes, since a server-side apply that makes a Secret needs create and one that changes it needs patch.
require_access() {
  local secret namespace name verb status allowed secrets=("$node_namespace/$report_secret")
  if platform_token; then
    secrets+=("$argocd_namespace/$repository_secret")
  fi
  secrets+=("$argocd_namespace/$notifications_secret")
  for secret in "${secrets[@]}"; do
    namespace=${secret%%/*} name=${secret#*/}
    for verb in create patch; do
      jq -n --arg namespace "$namespace" --arg name "$name" --arg verb "$verb" '{apiVersion: "authorization.k8s.io/v1",
        kind: "SelfSubjectAccessReview", spec: {resourceAttributes: {group: "", resource: "secrets", namespace: $namespace,
        name: $name, verb: $verb}}}' > "$work/access-review"
      status=$(kube_call POST /apis/authorization.k8s.io/v1/selfsubjectaccessreviews "$work/access-review" application/json)
      allowed=$(jq -r '.status.allowed' "$work/kube-answer" 2> /dev/null) || allowed=""
      case $status:$allowed in
        201:true) ;;
        201:*) fail "this job may not $verb the Secret $name in $namespace, so the enrolment token stays unspent for a later run" ;;
        *) fail "could not ask whether this job may $verb the Secret $name in $namespace, so the enrolment token stays unspent: HTTP $status" ;;
      esac
    done
  done
}

# require_tokens fails before any Secret is written unless the answer holds every token this cluster keeps.
require_tokens() {
  local field fields=(reportToken notificationToken)
  if platform_token; then
    fields+=(repositoryToken)
  fi
  for field in "${fields[@]}"; do
    jq -e --arg field "$field" '.[$field] | type == "string" and length > 0' "$work/answer" > /dev/null ||
      fail "the platform answered the enrolment without a $field"
  done
}

# require_secrets fails unless every Secret an enrolment writes exists, since a spent token can never write them again.
require_secrets() {
  if ! kubectl get secret "$report_secret" -n "$node_namespace" > /dev/null 2>&1; then
    fail "the enrolment token is spent but the Secret $report_secret in $node_namespace is missing, so the cluster cannot report until it is built again"
  fi
  if platform_token && ! kubectl get secret "$repository_secret" -n "$argocd_namespace" > /dev/null 2>&1; then
    fail "the enrolment token is spent but the Secret $repository_secret in $argocd_namespace is missing, so Argo CD cannot read the cluster repository until it is built again"
  fi
  if ! kubectl get secret "$notifications_secret" -n "$argocd_namespace" > /dev/null 2>&1; then
    fail "the enrolment token is spent but the Secret $notifications_secret in $argocd_namespace is missing, so Argo CD cannot tell the platform its verdicts until the cluster is built again"
  fi
}

enrol() {
  local status
  jq -n --arg id "$SUBSCRIPTION_ID" '{subscriptionId: $id}' > "$work/body"
  require_access
  status=$(post /v1/cluster-enrolments "$work/body")
  case $status in
    200)
      # The token is spent, so the writes get their whole retry window however long the enrolment took.
      SECONDS=0
      require_tokens
      write_report_token
      if platform_token; then
        write_repository_token
      fi
      write_notification_token
      echo "cluster-tokens: enrolled subscription $SUBSCRIPTION_ID"
      ;;
    409)
      require_secrets
      echo "cluster-tokens: subscription $SUBSCRIPTION_ID enrolled already"
      ;;
    *) fail "the platform answered $status to the enrolment: $(jq -r '.error // empty' "$work/answer" 2> /dev/null)" ;;
  esac
}

# patch_app_repository sends the password alone as a merge patch, since a slice's Role grants patch and no read.
patch_app_repository() {
  local name=$1 token=$2 status
  jq -n --arg password "$token" '{stringData: {password: $password}}' > "$work/patch"
  printf 'Authorization: Bearer %s\n' "$(cat "$kube_account/token")" > "$work/kube-headers"
  status=$(curl -sS --proto '=https' --cacert "$kube_account/ca.crt" --max-time 10 -X PATCH \
    -H @"$work/kube-headers" -H 'Content-Type: application/merge-patch+json' --data-binary @"$work/patch" \
    -o /dev/null -w '%{http_code}' "$kube_api/api/v1/namespaces/$argocd_namespace/secrets/$name" || echo 000)
  if [ "$status" != 200 ]; then
    echo "cluster-tokens: could not patch $name in $argocd_namespace: HTTP $status; the next run tries again" >&2
  fi
}

# patch_app_repositories names each slice's Secret app-repository-<app> after its project app-<app>, as the slices commit it.
patch_app_repositories() {
  local project token
  while IFS=$'\t' read -r project token; do
    [[ $project =~ ^app-([a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)$ ]] || fail "the renewal names the unusable project $project"
    patch_app_repository "app-repository-${BASH_REMATCH[1]}" "$token"
  done < <(jq -r '.appRepositories // [] | .[] | [.project, .repositoryToken] | @tsv' "$work/answer")
}

renew() {
  local status
  platform_token || fail "a cluster that reads its repository with a deploy key renews no repository token"
  echo '{}' > "$work/body"
  status=$(post /v1/cluster-repository-tokens "$work/body")
  [ "$status" = 200 ] || fail "the platform answered $status to the repository token renewal"
  write_repository_token
  patch_app_repositories
  echo "cluster-tokens: renewed the repository tokens"
}

# token_lasts <now> succeeds when the Secret holds a token for the signals the job names whose recorded expiry is more
# than 11 hours after now. A token leased before its signals were recorded was leased for metrics and logs.
token_lasts() {
  jq -e --argjson now "$1" --argjson within "$renew_within" --arg key "$lease_expiry" \
    --arg signals_key "$lease_signals_key" --arg signals "$lease_signals" \
    '(.data.token // "") != "" and (.metadata.annotations[$signals_key] // "metrics,logs") == $signals
      and ((.metadata.annotations[$key] // "") | try fromdateiso8601 catch 0) > $now + $within' \
    "$work/kube-answer" > /dev/null
}

# require_lease <now> <longest seconds> <longest in words> [credential field...] fails before anything is written unless
# the answer holds each credential field, token when none is named, and an expiry after now and within the longest a
# lease of the resource lives.
require_lease() {
  local field fields=("${@:4}")
  [ "${#fields[@]}" -gt 0 ] || fields=(token)
  for field in "${fields[@]}"; do
    jq -e --arg field "$field" '.credential[$field] | type == "string" and length > 0' "$work/answer" > /dev/null ||
      fail "the platform answered the lease of $LEASE_RESOURCE without a credential.$field"
  done
  jq -e --argjson now "$1" --argjson longest "$2" \
    '.expiresAt | type == "string" and ((try fromdateiso8601 catch null) as $at | $at != null and $at > $now and $at < $now + $longest)' \
    "$work/answer" > /dev/null ||
    fail "the platform answered the lease of $LEASE_RESOURCE with an expiresAt not within the next $3: $(jq -c .expiresAt "$work/answer")"
}

# ask_lease <want JSON> asks the platform for a lease of $LEASE_RESOURCE, asking again as retry_options sets out, and
# fails on any other refusal or on the last attempt's.
ask_lease() {
  local status retry
  jq -n --arg resource "$LEASE_RESOURCE" --argjson want "$1" '{resource: $resource, want: $want}' > "$work/body"
  retry_options retry
  status=$(post_once /v1/cluster-leases "$work/body" "${retry[@]}")
  [ "$status" = 200 ] ||
    fail "the platform answered $status to the lease of $LEASE_RESOURCE: $(jq -r '.error // empty' "$work/answer" 2> /dev/null)"
}

# write_leased_token <namespace> <Secret> <key> [signals] merge-patches the answer's token under key into the Secret,
# with its expiry and the signals it was leased for.
write_leased_token() {
  local status
  jq --arg key "$lease_expiry" --arg field "$3" --arg signals_key "$lease_signals_key" --arg signals "${4:-}" \
    '{metadata: {annotations: ({($key): .expiresAt} + if $signals == "" then {} else {($signals_key): $signals} end)},
      stringData: {($field): .credential.token}}' \
    "$work/answer" > "$work/patch"
  status=$(kube_call PATCH "$(secret_path "$1" "$2")" "$work/patch")
  [ "$status" = 200 ] || fail "could not write the leased token into the Secret $2 in $1: HTTP $status"
}

# copy_push_token merge-patches the token of the Secret the API server just answered, read or written, into the Secret of
# the same name the Collector's cluster copy mounts, where this job's account may patch and not read.
copy_push_token() {
  local status
  jq -e '{data: {token: (.data.token | select(type == "string" and length > 0))}}' "$work/kube-answer" > "$work/patch" ||
    fail "the API server answered the Secret $push_secret in $push_namespace without a token to write into $push_copy_namespace"
  status=$(kube_call PATCH "$(secret_path "$push_copy_namespace" "$push_secret")" "$work/patch")
  [ "$status" = 200 ] || fail "could not write the push token into the Secret $push_secret in $push_copy_namespace: HTTP $status"
}

lease() {
  local status now
  status=$(kube_call GET "$(secret_path "$push_namespace" "$push_secret")")
  [ "$status" = 200 ] || fail "could not read the Secret $push_secret in $push_namespace: HTTP $status"
  now=$(date -u +%s)
  if token_lasts "$now"; then
    copy_push_token
    echo "cluster-tokens: the push token for $LEASE_RESOURCE has more than 11 hours left"
    return 0
  fi
  ask_lease "$(jq -cn --arg signals "$lease_signals" '{signals: $signals}')"
  require_lease "$now" "$longest_lease" "24 hours"
  write_leased_token "$push_namespace" "$push_secret" token "$lease_signals"
  copy_push_token
  echo "cluster-tokens: leased a push token for $LEASE_RESOURCE until $(jq -r .expiresAt "$work/answer")"
}

# set_day_long_ttl <CronJob> gives each finished Job of the CronJob in mitstack-node without a TTL the one-day TTL its
# template sets, so a run an older release left goes a day after it finished, as a new run does.
set_day_long_ttl() {
  local status names name verb allowed refused=""
  # The right to list and patch arrives in its own manifest, which can land after this script's update, so a run asks first.
  for verb in list patch; do
    jq -n --arg namespace "$node_namespace" --arg verb "$verb" '{apiVersion: "authorization.k8s.io/v1",
      kind: "SelfSubjectAccessReview", spec: {resourceAttributes: {group: "batch", resource: "jobs", namespace: $namespace, verb: $verb}}}' \
      > "$work/access-review"
    status=$(kube_call POST /apis/authorization.k8s.io/v1/selfsubjectaccessreviews "$work/access-review" application/json)
    allowed=$(jq -r '.status.allowed' "$work/kube-answer" 2> /dev/null) || allowed=""
    case $status:$allowed in
      201:true) ;;
      201:false) refused=yes ;;
      *) fail "could not ask whether this job may list and patch the Jobs in $node_namespace, so none gained the one-day TTL: HTTP $status" ;;
    esac
  done
  if [ -n "$refused" ]; then
    echo "cluster-tokens: this job may not yet list and patch the Jobs in $node_namespace, so its finished Jobs gain the one-day TTL on a later run"
    return 0
  fi
  status=$(kube_call GET "/apis/batch/v1/namespaces/$node_namespace/jobs")
  [ "$status" = 200 ] || fail "could not list the Jobs in $node_namespace, so none gained the one-day TTL: HTTP $status"
  names=$(jq -r --arg owner "$1" '.items[]
    | select(any(.metadata.ownerReferences[]?; .kind == "CronJob" and .name == $owner and .controller == true)
      and .spec.ttlSecondsAfterFinished == null
      and any(.status.conditions[]?; (.type == "Complete" or .type == "Failed") and .status == "True"))
    | .metadata.name' "$work/kube-answer") ||
    fail "could not read the Jobs in $node_namespace, so none gained the one-day TTL"
  printf '%s' "$day_long_ttl" > "$work/ttl-patch"
  for name in $names; do
    status=$(kube_call PATCH "/apis/batch/v1/namespaces/$node_namespace/jobs/$name" "$work/ttl-patch")
    [ "$status" = 200 ] || fail "could not set the one-day TTL on $name in $node_namespace: HTTP $status"
  done
}

# runner_lease writes a new GitHub token into the scale set's Secret and deletes the listener's pods, which ARC's
# controller rebuilds reading the new token, since a running listener keeps the token it started with. It writes the
# Secret the node report's runner sweep mounts last, so a refusal there still leaves the listener on the new token.
runner_lease() {
  local status now
  now=$(date -u +%s)
  ask_lease '{}'
  require_lease "$now" "$longest_runner_lease" "65 minutes"
  write_leased_token "$runners_namespace" "$runner_secret" github_token
  status=$(kube_call DELETE "/api/v1/namespaces/$runners_namespace/pods?labelSelector=$listener_selector")
  [ "$status" = 200 ] || fail "wrote the GitHub token but could not restart the listener in $runners_namespace: HTTP $status"
  write_leased_token "$node_namespace" "$sweep_secret" github_token
  echo "cluster-tokens: leased a GitHub token for $LEASE_RESOURCE until $(jq -r .expiresAt "$work/answer")"
}

# key_lasts <now> succeeds when the Secret $LEASE_KEY_SECRET names holds data and a recorded expiry more than
# $LEASE_KEY_KEEP_HOURS after now.
key_lasts() {
  local status
  status=$(kube_call GET "$(secret_path "${LEASE_KEY_SECRET%%/*}" "${LEASE_KEY_SECRET#*/}")")
  [ "$status" = 200 ] || fail "could not read the Secret $LEASE_KEY_SECRET: HTTP $status"
  jq -e --argjson now "$1" --argjson within "$((LEASE_KEY_KEEP_HOURS * 3600))" --arg key "$lease_expiry" \
    '(.data // {}) != {} and ((.metadata.annotations[$key] // "") | try fromdateiso8601 catch 0) > $now + $within' \
    "$work/kube-answer" > /dev/null
}

# bucket_lease writes a backup bucket key living $LEASE_HOURS into the files accessKey and secretKey in $LEASE_KEY_DIR,
# with its expiry in expiresAt, readable by this user alone, and nowhere else.
bucket_lease() {
  local now half
  now=$(date -u +%s)
  if [ -n "${LEASE_KEY_SECRET:-}" ] && key_lasts "$now"; then
    echo "cluster-tokens: the key in $LEASE_KEY_SECRET has more than $LEASE_KEY_KEEP_HOURS hours left"
    return 0
  fi
  ask_lease "{\"hours\":$LEASE_HOURS}"
  require_lease "$now" "$((LEASE_HOURS * 3600 + mint_slack))" "$LEASE_HOURS hours" accessKey secretKey
  umask 077
  for half in accessKey secretKey; do
    jq -j --arg half "$half" '.credential[$half]' "$work/answer" > "$LEASE_KEY_DIR/$half"
  done
  jq -j .expiresAt "$work/answer" > "$LEASE_KEY_DIR/expiresAt"
  echo "cluster-tokens: leased a key for $LEASE_RESOURCE until $(jq -r .expiresAt "$work/answer")"
}

main() {
  : "${PLATFORM_URL:?}"
  case ${1:-} in
    enrol | renew)
      : "${SUBSCRIPTION_ID:?}" "${REPO_URL:?}" "${REPOSITORY_CREDENTIAL:?}"
      case $REPOSITORY_CREDENTIAL in
        platform-token | deploy-key) ;;
        *) fail "REPOSITORY_CREDENTIAL is $REPOSITORY_CREDENTIAL, want platform-token or deploy-key" ;;
      esac
      "$1"
      ;;
    lease)
      : "${LEASE_RESOURCE:?}"
      case $lease_signals in
        metrics,logs | metrics,logs,traces) ;;
        *) fail "LEASE_SIGNALS is $(printf %q "$lease_signals"), want metrics,logs or metrics,logs,traces" ;;
      esac
      lease
      set_day_long_ttl "$lease_cronjob"
      ;;
    runner-lease)
      : "${LEASE_RESOURCE:?}"
      runner_lease
      ;;
    bucket-lease)
      : "${LEASE_RESOURCE:?}" "${LEASE_KEY_DIR:?}"
      [[ ${LEASE_HOURS:-} =~ ^[1-9][0-9]?$ ]] ||
        fail "LEASE_HOURS is $(printf %q "${LEASE_HOURS:-}") for the lease of $LEASE_RESOURCE, want a whole number of hours"
      if [ -n "${LEASE_KEY_SECRET:-}" ]; then
        [[ ${LEASE_KEY_KEEP_HOURS:-} =~ ^[1-9][0-9]?$ ]] && [ "$LEASE_KEY_KEEP_HOURS" -lt "$LEASE_HOURS" ] ||
          fail "LEASE_KEY_KEEP_HOURS is $(printf %q "${LEASE_KEY_KEEP_HOURS:-}"), want a whole number of hours fewer than LEASE_HOURS, $LEASE_HOURS"
      fi
      bucket_lease
      ;;
    *) fail "usage: cluster-tokens.sh enrol|renew|lease|runner-lease|bucket-lease" ;;
  esac
}

main "$@"
