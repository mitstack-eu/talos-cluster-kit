#!/usr/bin/env bash
# Keeps the order the autoscaler's priority expander tries its groups in, in the ConfigMap PRIORITY_CONFIGMAP: every
# burst group above every steady one, and within each kind the groups whose server type Hetzner sells at their location
# in the pool's order, then those it sells none of. It reads Hetzner's stock every READ_EVERY_SECONDS, since Hetzner
# sends no event when a type sells out or returns, and writes the order again at once when its watch of the ConfigMap
# shows a change. A read that fails writes the pool's order, and a refusal for Hetzner's rate limit holds the next read
# until the limit resets. A failed read or write of the ConfigMap ends the run, and so does a watch that fails, so the
# Deployment starts the ranker again.
# Usage: HCLOUD_TOKEN=<token> NODE_GROUPS="<group>=<zone>=<steady|burst>=<server type> ..." PRIORITY_CONFIGMAP=<name> \
#   PRIORITY_NAMESPACE=<namespace> PRIORITY_STEP=<n> READ_EVERY_SECONDS=<seconds> rank-groups.sh
# It exists because the autoscaler's Hetzner provider orders from a group whose type Hetzner sells none of at its
# location until Hetzner refuses, so a pool that prefers a sold-out type makes a waiting job sit through each refusal.
set -euo pipefail

: "${HCLOUD_TOKEN:?is the token the autoscaler orders servers with}" \
  "${NODE_GROUPS:?names each group, its zone, its kind and its server type}" \
  "${PRIORITY_CONFIGMAP:?names the ConfigMap the priority expander reads}" "${PRIORITY_NAMESPACE:?names its namespace}" \
  "${PRIORITY_STEP:?is the gap between two priorities}" "${READ_EVERY_SECONDS:?is how often the stock is read}"

readonly api=https://api.hetzner.cloud/v1 field_manager=mitstack-group-ranker
stock=null unsold=unknown next_read=0 now=0

fail() {
  echo "rank-groups: $*" >&2
  exit 1
}

# hetzner <curl arguments> calls Hetzner with the token in a config, so no process listing shows it.
hetzner() {
  curl -sS --proto =https --config <(printf 'header = "Authorization: Bearer %s"\n' "$HCLOUD_TOKEN") "$@"
}

# ranked reads Hetzner's server types, or null for none, and prints the priorities of NODE_GROUPS as the expander reads
# them, a group's type and location counting as sold only where Hetzner lists it available.
ranked() {
  jq -r --arg groups "$NODE_GROUPS" --argjson step "$PRIORITY_STEP" '
    (if . == null then null
     else reduce (.server_types[] | .name as $type | .locations[] | select(.available == true) | "\($type) in \(.name)") as $k
       ({}; .[$k] = true) end) as $sold
    | [$groups | splits(" +") | select(length > 0) | split("=") | {name: .[0], at: "\(.[3]) in \(.[1])", kind: .[2]}]
    | to_entries
    | sort_by([.value.kind != "burst", ($sold != null and $sold[.value.at] != true), .key])
    | length as $n
    | to_entries | reverse | .[]
    | "\($step * ($n - .key)):\n    - ^\(.value.value.name)$"'
}

# unsold_of reads Hetzner's server types and prints each type and location of NODE_GROUPS that Hetzner sells none of.
unsold_of() {
  jq -r --arg groups "$NODE_GROUPS" '
    ([.server_types[] | .name as $type | .locations[] | select(.available == true) | "\($type) in \(.name)"]) as $sold
    | [$groups | splits(" +") | select(length > 0) | split("=") | "\(.[3]) in \(.[1])"] | unique
    | map(select(. as $at | $sold | index([$at]) == null)) | join(", ")'
}

# read_stock reads Hetzner's stock into stock, or sets it to null and says why, and sets when the next read is due.
read_stock() {
  local response meta code reset body found
  next_read=$((now + READ_EVERY_SECONDS))
  if ! response=$(hetzner --write-out '\n%{http_code} %header{ratelimit-reset}' "$api/server_types?per_page=50"); then
    keep_pool_order "cannot reach Hetzner"
    return 0
  fi
  body=${response%$'\n'*} meta=${response##*$'\n'}
  code=${meta%% *} reset=${meta#* }
  case $code in
    2??) ;;
    429)
      [[ ! $reset =~ ^[0-9]+$ ]] || [ "$reset" -le "$next_read" ] || next_read=$reset
      keep_pool_order "Hetzner answered 429 and allows the next read in $((next_read - now)) seconds"
      return 0 ;;
    *)
      keep_pool_order "Hetzner answered $code"
      return 0 ;;
  esac
  if ! jq -e '(.server_types | type) == "array"' <<<"$body" >/dev/null 2>&1; then
    keep_pool_order "cannot read Hetzner's server types"
  elif ! jq -e '.meta.pagination.next_page == null' <<<"$body" >/dev/null; then
    keep_pool_order "Hetzner lists its server types on more than one page"
  elif ! ranked <<<"$body" >/dev/null 2>&1 || ! found=$(unsold_of <<<"$body" 2>/dev/null); then
    keep_pool_order "cannot read Hetzner's server types"
  else
    stock=$body
    if [ "$found" != "$unsold" ] && [ -n "$found" ]; then
      echo "rank-groups: Hetzner sells none of $found, so their groups rank last of their kind"
    elif [ "$found" != "$unsold" ]; then
      echo "rank-groups: Hetzner sells each of the pool's types in each of its locations"
    fi
    unsold=$found
  fi
}

keep_pool_order() {
  stock=null unsold=unknown
  echo "rank-groups: $1; the autoscaler tries the groups in the pool's order" >&2
}

# write sets the ConfigMap's order to the one stock gives, and writes nothing when it holds that order already.
write() {
  local order live
  order=$(ranked <<<"$stock") || fail "cannot rank the groups"
  live=$(kubectl get configmap "$PRIORITY_CONFIGMAP" --namespace "$PRIORITY_NAMESPACE" --output 'jsonpath={.data.priorities}') ||
    fail "cannot read the order of the ConfigMap $PRIORITY_CONFIGMAP"
  [ "$live" != "$order" ] || return 0
  kubectl patch configmap "$PRIORITY_CONFIGMAP" --namespace "$PRIORITY_NAMESPACE" --type=merge --field-manager="$field_manager" \
    --patch "$(jq -cn --arg order "$order"$'\n' '{data: {priorities: $order}}')" >/dev/null ||
    fail "cannot write the order to the ConfigMap $PRIORITY_CONFIGMAP"
}

clock() {
  now=$(date +%s) || fail "cannot read the clock"
}

watch() {
  exec {events}< <(kubectl get configmap "$PRIORITY_CONFIGMAP" --namespace "$PRIORITY_NAMESPACE" --watch-only --output name)
  watcher=$!
}

watch
while :; do
  clock
  [ "$now" -lt "$next_read" ] || read_stock
  write
  clock
  [ "$now" -lt "$next_read" ] || continue
  status=0
  read -r -t "$((next_read - now))" -u "$events" _ || status=$?
  # read exits above 128 when its timeout passes, and 1 when the watch ends.
  if [ "$status" -ne 1 ]; then continue; fi
  exec {events}<&-
  status=0
  wait "$watcher" || status=$?
  [ "$status" -eq 0 ] || fail "the watch of the ConfigMap $PRIORITY_CONFIGMAP ended with status $status"
  watch
done
