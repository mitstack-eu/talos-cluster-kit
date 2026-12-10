#!/usr/bin/env bash
# Builds the kit's cluster autoscaler image from cluster-autoscaler/, prints
# the Go release, commit and modules of its binary, then scans it with the
# scan-image.sh of the block-kit release ci/go.mod requires, failing when
# Trivy finds anything with a fixed version.
# With tag it prints the image's tag: the cluster autoscaler release the
# Dockerfile builds and the first 12 hex digits of the directory's committed
# tree, so any change to the Dockerfile or a patch makes a new tag.
# Usage: scripts/cluster-autoscaler-image.sh build IMAGE
#        scripts/cluster-autoscaler-image.sh tag
# It exists so a pull request and a release build and scan the image one way.
set -euo pipefail
cd "$(dirname "$0")/.."

dir=cluster-autoscaler

case "${1:-}" in
tag)
  release=$(sed -n 's|^FROM registry\.k8s\.io/autoscaling/cluster-autoscaler:\(v[0-9][0-9.]*\)@sha256:[0-9a-f]\{64\}$|\1|p' "$dir/Dockerfile")
  if [ -z "$release" ]; then
    echo "$dir/Dockerfile names no official cluster autoscaler release" >&2
    exit 1
  fi
  tree=$(git rev-parse "HEAD:$dir")
  echo "$release-${tree:0:12}"
  ;;
build)
  image=${2:?Usage: $0 build IMAGE}
  label=()
  if [ -n "${GITHUB_REPOSITORY:-}" ]; then
    label=(--label "org.opencontainers.image.source=https://github.com/$GITHUB_REPOSITORY")
  fi
  docker build "${label[@]}" -t "$image" "$dir"
  bin=$(mktemp)
  id=$(docker create "$image")
  trap 'docker rm "$id" > /dev/null; rm -f "$bin"' EXIT
  docker cp "$id:/cluster-autoscaler" "$bin"
  go version -m "$bin"
  kit=$(cd ci && go mod download -json github.com/mitstack-eu/block-kit | jq -r .Dir)
  bash "$kit/scripts/scan-image.sh" "$image"
  ;;
*)
  echo "Usage: $0 build IMAGE | tag" >&2
  exit 2
  ;;
esac
