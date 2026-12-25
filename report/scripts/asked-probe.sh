#!/usr/bin/env bash
# Runs the outside probe for a step that waits on its result, at once or as soon as the gateway at ASK_GATEWAY answers,
# then marks the ConfigMap the probe wrote, which has the node report run.
# Usage: ASK_KEY=<key> ASK_VALUE=<value> ASK_UNTIL=<epoch seconds> MESH_PROBE_CONFIGMAP=<name> POD_NAMESPACE=<namespace> [ASK_GATEWAY=<address> GATEWAYS="<address>[=<https url>|@<host[:port]>] ..." GATEWAY_CA=<pem>] asked-probe.sh <the probe's command>
# It exists because the probe's CronJob runs every five minutes, and a step would wait that long for its next result.
set -euo pipefail

: "${ASK_KEY:?names the mark}" "${ASK_VALUE:?is the value of the mark}" "${ASK_UNTIL:?is when no step waits on the result any more}"
: "${MESH_PROBE_CONFIGMAP:?names the ConfigMap the report reads}" "${POD_NAMESPACE:?names the namespace of this pod}"

# url_of <address> prints the URL of the mirror at address as its GATEWAYS entry names it, or nothing without an entry.
url_of() {
  local entry
  for entry in ${GATEWAYS:-}; do
    case $entry in
      "$1") echo "https://$1" ;;
      "$1="*) echo "https://${entry#*=https://}" ;;
      "$1@"*) echo "https://${entry#*@}" ;;
    esac
  done
}

left=$((ASK_UNTIL - $(date +%s)))
if [ "$left" -le 0 ]; then
  echo "no step waits on this probe any more, so it asks nothing"
  exit 0
fi
if [ -n "${ASK_GATEWAY:-}" ]; then
  url=$(url_of "$ASK_GATEWAY")
  if [ -z "$url" ]; then
    echo "the outside probe reads no gateway at $ASK_GATEWAY, so the five-minute reports alone tell whether it serves" >&2
    exit 0
  fi
  ca=$(mktemp)
  trap 'rm -f "$ca"' EXIT
  printf '%s\n' "${GATEWAY_CA:-}" > "$ca"
  # A gateway that boots tells nobody it is up, so curl asks it again until it answers, for as long as a step waits.
  curl -q -s -f -o /dev/null --proto '=https' --cacert "$ca" --connect-to "::$ASK_GATEWAY:" --max-time 5 \
    --retry "$left" --retry-delay 10 --retry-all-errors --retry-max-time "$left" "$url/v2/" || {
    status=$?
    if [ "$(date +%s)" -ge "$ASK_UNTIL" ]; then
      echo "the gateway at $ASK_GATEWAY did not serve its mirror by its limit; curl last ended with exit status $status" >&2
      exit 0
    fi
    echo "the check of the gateway at $ASK_GATEWAY ended before its limit; curl ended with exit status $status" >&2
    exit "$status"
  }
fi
"$@"
timeout -k 5 10 kubectl patch configmap "$MESH_PROBE_CONFIGMAP" -n "$POD_NAMESPACE" --type merge \
  --patch "{\"data\":{\"$ASK_KEY\":\"$ASK_VALUE\"}}"
