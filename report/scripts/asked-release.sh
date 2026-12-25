#!/usr/bin/env bash
# Runs the node report for a release, as soon as Argo CD has applied it: each Application reads Synced and Healthy after
# a sync that succeeded, and lists the marker of the release.
# Usage: ASK_APPLICATIONS='{"<Application>":"<marker ConfigMap>", ...}' ASK_UNTIL=<epoch seconds> asked-release.sh <the report's command>
# It exists because the report's CronJob runs every five minutes, and an Update would wait that long to read its release back.
set -euo pipefail

: "${ASK_APPLICATIONS:?names the marker each Application lists once it is applied}" "${ASK_UNTIL:?is when no step waits on the report any more}"

left=$((ASK_UNTIL - $(date +%s)))
if [ "$left" -le 0 ]; then
  echo "no step waits on this report any more, so it posts none"
  exit 0
fi
# The watch prints every Application first and each change after it, so an Application applied before it opened counts too.
exec 3< <(exec timeout "$left" kubectl get applications.argoproj.io -n argocd --watch -o json)
watch=$!
jq -n -e --argjson markers "$ASK_APPLICATIONS" 'first(foreach inputs as $app ({};
    .[$app.metadata.name] = ($app.status | .sync.status == "Synced" and .health.status == "Healthy"
      and .operationState.phase == "Succeeded"
      and any(.resources[]?; .kind == "ConfigMap" and .name == $markers[$app.metadata.name] and .status == "Synced"));
    select(. as $applied | all($markers | keys[]; $applied[.]))) | true)' <&3 >/dev/null || {
  status=$?
  if [ "$(date +%s)" -ge "$ASK_UNTIL" ]; then
    echo "Argo CD had not applied the release by this step's limit, so the five-minute reports alone tell how it went" >&2
    exit 0
  fi
  echo "the watch on Argo CD's Applications ended before the release was applied; jq ended with exit status $status" >&2
  exit 75
}
kill "$watch" 2>/dev/null || true
# The Job runs no pod again after exit 1, since a report that failed may have been sent before it did.
"$@" || {
  echo "the node report ended with exit status $?, so the next five-minute report is the next to come" >&2
  exit 1
}
