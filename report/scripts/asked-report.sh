#!/usr/bin/env bash
# Runs the node report for a step that waits on one, as soon as the outside probe marked the result the report carries.
# Usage: ASK_KEY=<key> ASK_VALUE=<value> ASK_UNTIL=<epoch seconds> MESH_PROBE_CONFIGMAP=<namespace/name> asked-report.sh <the report's command>
# It exists because the report's CronJob runs every five minutes, and a step would wait that long for its next report.
set -euo pipefail

: "${ASK_KEY:?names the mark}" "${ASK_VALUE:?is the value of the mark}" "${ASK_UNTIL:?is when no step waits on the report any more}"
: "${MESH_PROBE_CONFIGMAP:?names the ConfigMap the probe marks}"

left=$((ASK_UNTIL - $(date +%s)))
if [ "$left" -le 0 ]; then
  echo "no step waits on this report any more, so it posts none"
  exit 0
fi
kubectl wait "configmap/${MESH_PROBE_CONFIGMAP#*/}" -n "${MESH_PROBE_CONFIGMAP%%/*}" \
  --for="jsonpath={.data.$ASK_KEY}=$ASK_VALUE" --timeout="${left}s" || {
  status=$?
  if [ "$(date +%s)" -ge "$ASK_UNTIL" ]; then
    echo "the outside probe marked no result by this step's limit, so the five-minute reports alone tell how it went" >&2
    exit 0
  fi
  echo "the wait for the outside probe's result ended before its limit; kubectl ended with exit status $status" >&2
  exit 75
}
# The Job runs no pod again after exit 1, since a report that failed may have been sent before it did.
"$@" || {
  echo "the node report ended with exit status $?, so the next five-minute report is the next to come" >&2
  exit 1
}
