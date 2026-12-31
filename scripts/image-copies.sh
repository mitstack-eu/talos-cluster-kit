#!/usr/bin/env bash
# Keeps a copy on GitHub of each image of another registry the kit pins, under
# the image's own digest, as cmd/image-copies pairs them.
# Usage: scripts/image-copies.sh copy
#        scripts/image-copies.sh check [BASE_COMMIT]
#        scripts/image-copies.sh source IMAGE
#        scripts/image-copies.sh pull IMAGE
#   copy makes each missing copy with REGISTRY_TOKEN and GITHUB_ACTOR's login.
#   check fails on each pin with no copy, and only warns of one BASE_COMMIT's
#   tree pins too. Run it with no login to ghcr.io, as a gateway pulls with none.
#   source prints where an image comes from: its copy, or the image itself while
#   it has none. pull pulls that for the platform nodes run, then prints it.
# It exists so a cluster, a build and a check need no other registry, while
# every pin keeps the name its project publishes it under.
set -euo pipefail
shopt -s inherit_errexit
cd "$(dirname "$0")/.."

pairs() { go run ./cmd/image-copies "$@"; }

# found succeeds when the registry holds a reference. Otherwise it prints why, and ends with 1 when the registry says
# it gives none and with 2 when three requests got no such answer.
found() {
  local why
  for _ in 1 2 3; do
    why=$(docker buildx imagetools inspect --raw "$1" 2>&1 > /dev/null < /dev/null) && return 0
    if grep -qiE 'not found|denied|unauthorized|forbidden' <<< "$why"; then
      echo "$why"
      return 1
    fi
  done
  echo "$why"
  return 2
}

source_of() {
  local pair ref copy why
  pair=$(pairs "$1")
  read -r ref copy <<< "$pair"
  if [ "$copy" != "$ref" ] && ! why=$(found "$copy"); then
    echo "::warning::$ref comes from its own registry, since GitHub gives no copy: ${why##*$'\n'}" >&2
    copy=$ref
  fi
  echo "$copy"
}

# copy_all goes on past a refused image, so one run makes every copy it can and names each it cannot.
copy_all() {
  local list ref copy name_tag copier status=0
  list=$(pairs)
  echo "$REGISTRY_TOKEN" | docker login ghcr.io -u "$GITHUB_ACTOR" --password-stdin
  copier=$(source_of "$(awk '$1 ~ /^quay\.io\/skopeo\/stable:/ { print $1 }' <<< "$list")")
  while read -r ref copy; do
    if found "$copy" > /dev/null; then
      echo "already there: $copy"
      continue
    fi
    # skopeo takes no reference with both a tag and a digest.
    name_tag=${ref%@*}
    if docker run --rm -v "${DOCKER_CONFIG:-$HOME/.docker}/config.json:/auth.json:ro" -e REGISTRY_AUTH_FILE=/auth.json "$copier" \
      copy --all --preserve-digests --retry-times 3 "docker://${name_tag%:*}@${ref##*@}" "docker://${copy%@*}" < /dev/null; then
      echo "copied: $copy"
    else
      echo "::error::$ref did not copy to ${copy%@*}"
      status=1
    fi
  done <<< "$list"
  return "$status"
}

check_all() {
  local base=$1 list ref copy why answer status=0
  list=$(pairs)
  while read -r ref copy; do
    answer=0
    why=$(found "$copy") || answer=$?
    why=${why##*$'\n'}
    if [ "$answer" -eq 0 ]; then
      continue
    elif [ "$answer" -eq 2 ]; then
      echo "::error::$ref may have its copy, but GitHub gave no clear answer three times, so run this job again: $why"
    elif [ -n "$base" ] && git grep -qF "${ref##*@}" "$base" --; then
      echo "::warning::$ref has no copy on GitHub that pulls with no login, as before this change: $why"
      continue
    else
      echo "::error::$ref has no copy on GitHub that pulls with no login. Run this workflow on this branch with copy_images set, which makes $copy, then make its package public if the run created it: $why"
    fi
    status=1
  done <<< "$list"
  return "$status"
}

case "${1:-}" in
copy) copy_all ;;
check) check_all "${2:-}" ;;
source) source_of "${2:?Usage: $0 source IMAGE}" ;;
pull)
  image=$(source_of "${2:?Usage: $0 pull IMAGE}")
  docker pull --platform linux/amd64 "$image" >&2 < /dev/null
  echo "$image"
  ;;
*)
  echo "Usage: $0 copy | check [BASE_COMMIT] | source IMAGE | pull IMAGE" >&2
  exit 2
  ;;
esac
