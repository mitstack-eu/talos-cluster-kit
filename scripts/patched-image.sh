#!/usr/bin/env bash
# Builds one of the kit's patched images from its directory, prints the Go
# release, commit and modules of the program the image runs, then scans it with
# the scan-image.sh of the block-kit release ci/go.mod requires, failing when
# Trivy, a vulnerability scanner, finds anything with a fixed version.
# With tag it prints the image's tag: the official release the Dockerfile's
# digest-pinned base image carries and the first 12 hex digits of the
# directory's committed tree, so any change to the Dockerfile or a patch makes
# a new tag.
# Usage: scripts/patched-image.sh build DIR IMAGE
#        scripts/patched-image.sh tag DIR
# It exists so a pull request and a release build and scan every patched image
# one way.
set -euo pipefail
cd "$(dirname "$0")/.."

dir=${2:?Usage: $0 build DIR IMAGE | tag DIR}
dir=${dir%/}

case "${1:-}" in
tag)
  # The build stage's FROM ends in its stage name, so only the base image's line matches.
  release=$(sed -n 's|^FROM [^ ]*:\(v[0-9][0-9.]*\)@sha256:[0-9a-f]\{64\}$|\1|p' "$dir/Dockerfile")
  if [ -z "$release" ] || [ "$(wc -l <<< "$release")" -ne 1 ]; then
    echo "$dir/Dockerfile names no single official release image pinned by its digest" >&2
    exit 1
  fi
  tree=$(git rev-parse "HEAD:$dir")
  echo "$release-${tree:0:12}"
  ;;
build)
  image=${3:?Usage: $0 build DIR IMAGE}
  label=()
  if [ -n "${GITHUB_REPOSITORY:-}" ]; then
    label=(--label "org.opencontainers.image.source=https://github.com/$GITHUB_REPOSITORY")
  fi
  # The Dockerfile keeps each base image's own name, and the build reads it from its copy on GitHub once it has one.
  contexts=()
  while read -r from; do
    source=$(scripts/image-copies.sh source "$from")
    if [ "$source" != "$from" ]; then
      contexts+=(--build-context "$from=docker-image://$source")
    fi
  done < <(sed -n 's|^FROM \([^ ]*\).*|\1|p' "$dir/Dockerfile")
  docker build "${label[@]}" "${contexts[@]}" -t "$image" "$dir"
  binary=$(docker image inspect --format '{{if .Config.Entrypoint}}{{index .Config.Entrypoint 0}}{{else}}{{index .Config.Cmd 0}}{{end}}' "$image")
  bin=$(mktemp)
  id=$(docker create "$image")
  trap 'docker rm "$id" > /dev/null; rm -f "$bin"' EXIT
  docker cp "$id:$binary" "$bin"
  go version -m "$bin"
  kit=$(cd ci && go mod download -json github.com/mitstack-eu/block-kit | jq -r .Dir)
  bash "$kit/scripts/scan-image.sh" "$image"
  ;;
*)
  echo "Usage: $0 build DIR IMAGE | tag DIR" >&2
  exit 2
  ;;
esac
