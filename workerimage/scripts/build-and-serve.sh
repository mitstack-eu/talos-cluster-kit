#!/usr/bin/env bash
# Builds a Robot worker's Talos metal image on the image server with imager,
# decompresses it to image.raw, then runs the serve command it is given.
# Usage: build-and-serve.sh <imager image by digest> <machine configuration> <network router> [--system-extension-image <image by digest>]... <serve command>...
#   Each --system-extension-image adds that Talos system extension to the image.
#   SERVE_OUT_DIR, SERVE_RESOLV_CONF, SERVE_NET_CLASS, SERVE_ADDRESS_WAIT,
#   SERVE_PULL_ATTEMPTS and SERVE_PULL_DELAY default to /var/lib/mitstack-image,
#   /etc/resolv.conf, /sys/class/net, 120 seconds, 30 and 10 seconds.
# It waits for the private interface's DHCP lease on the kernel's route events,
# since cloud-init can start it before Hetzner's hc-net-ifup has one. It waits
# for imager's registry through curl's own retries, since a registry reached
# through the network's gateway sends no signal once it answers.
# It exists because the image embeds every key of the cluster, so it is built
# inside the cluster's own Hetzner project, imager's output, which prints that
# configuration, is discarded, and only the worker may fetch it.
set -euo pipefail

readonly out=${SERVE_OUT_DIR:-/var/lib/mitstack-image}
readonly resolv_conf=${SERVE_RESOLV_CONF:-/etc/resolv.conf}
readonly net_class=${SERVE_NET_CLASS:-/sys/class/net}
readonly address_wait=${SERVE_ADDRESS_WAIT:-120}
readonly pull_attempts=${SERVE_PULL_ATTEMPTS:-30}
readonly pull_delay=${SERVE_PULL_DELAY:-10}
readonly resolvers=("185.12.64.1" "185.12.64.2")

fail() {
  echo "build-and-serve: $*" >&2
  exit 1
}

# private_interface prints the image server's one ethernet interface, its private network's, since it has no public one.
private_interface() {
  local links=("$net_class"/en*)
  if [ "${#links[@]}" -ne 1 ] || [ ! -e "${links[0]}" ]; then
    fail "found no single ethernet interface in $net_class"
  fi
  echo "${links[0]##*/}"
}

routes_through() {
  ip -4 -o route get "$1" 2> /dev/null | grep -q " dev $2 "
}

# await_lease checks once more after the route events end, so a lease that lands before the watch subscribes is still seen.
await_lease() {
  local router=$1 link=$2 events watch
  exec {events}< <(exec timeout "$address_wait" ip -4 -o monitor route)
  watch=$!
  until routes_through "$router" "$link"; do
    if ! read -r -u "$events" _; then
      routes_through "$router" "$link" && break
      fail "the private interface $link has no route to $router within $address_wait seconds"
    fi
  done
  kill "$watch" 2> /dev/null || true
  exec {events}<&-
}

route_through_gateway() {
  ip route replace default via "$1"
  rm -f "$resolv_conf"
  printf 'nameserver %s\n' "${resolvers[@]}" > "$resolv_conf"
}

# pull_imager asks imager's registry through curl's retries until it answers, then pulls once.
pull_imager() {
  local registry=${1%%/*}
  curl -sS --proto '=https' --connect-timeout 5 --max-time 30 \
    --retry "$pull_attempts" --retry-delay "$pull_delay" --retry-all-errors -o /dev/null "https://$registry/v2/" ||
    fail "the registry $registry gave no answer after $pull_attempts retries"
  docker pull --quiet "$1" > /dev/null || fail "could not pull $1"
}

# build runs imager with the kit's arguments for the metal profile and each extension flag after the configuration,
# and discards its output, since it prints every key.
build() {
  local imager=$1 config=$2
  shift 2
  mkdir -p "$out"
  if ! docker run --rm --privileged -v /dev:/dev -v "$config:/in/config.yaml:ro" -v "$out:/out" \
    "$imager" metal --arch amd64 --embedded-config-path /in/config.yaml "$@" > /dev/null 2>&1; then
    rm -f "$config"
    fail "imager failed; its output is discarded because it holds every cluster key"
  fi
  rm -f "$config"
  [ -f "$out/metal-amd64.raw.zst" ] || fail "imager left no metal-amd64.raw.zst in $out"
  zstd -d --rm --quiet "$out/metal-amd64.raw.zst" -o "$out/image.raw"
}

main() {
  local usage="usage: build-and-serve.sh <imager> <configuration> <router> [--system-extension-image <image>]... <serve command>..."
  [ "$#" -ge 4 ] || fail "$usage"
  local imager=$1 config=$2 router=$3 extensions=()
  shift 3
  while [ "${1:-}" = --system-extension-image ]; do
    [ -n "${2:-}" ] || fail "--system-extension-image names no image"
    extensions+=("$1" "$2")
    shift 2
  done
  [ "$#" -ge 1 ] || fail "$usage"
  await_lease "$router" "$(private_interface)"
  route_through_gateway "$router"
  pull_imager "$imager"
  build "$imager" "$config" "${extensions[@]}"
  exec "$@"
}

main "$@"
