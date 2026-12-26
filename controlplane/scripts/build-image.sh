#!/usr/bin/env bash
# Builds the cluster's Talos disk image on the builder server with imager,
# writes it over the builder's own disk and powers the builder off, so the
# block can snapshot that disk for the node to boot from. It freezes the root
# filesystem first and runs the overwrite from copies in a tmpfs, so once the
# image starts landing, nothing it runs writes to or runs from that disk. A
# failure in that overwrite ends it before the power-off.
# It waits a second before the power-off: an unproven guard against cpx32 builders staying on.
# It waits for the private interface's DHCP lease before routing, since cloud-init can start it before Hetzner's hc-net-ifup has one.
# Given a hosting set's URL and the pin of its server's key, it appends that
# set to the configuration in the tmpfs, so the hosting keys never reach the disk.
# It writes the disk only once the gateway's mirror answers under the gateway's
# CA, so the snapshot, and every node booted from it, follows a complete mirror.
# It reads that CA from the configuration, since a second copy would cost the builder's user data about 800 bytes.
# Usage: build-image.sh <imager image by digest> <machine configuration> <network router> <mirror URL> [<hosting set URL> <key pin>] [--system-extension-image <image by digest>]...
# Each --system-extension-image adds that Talos system extension to the image.
#   BUILD_WORK_DIR, BUILD_OUT_DIR, BUILD_DISK, BUILD_PULL_ATTEMPTS,
#   BUILD_RESOLV_CONF, BUILD_PROC, BUILD_NET_CLASS, BUILD_ADDRESS_WAIT,
#   BUILD_FETCH_ATTEMPTS, BUILD_FETCH_DELAY, BUILD_MIRROR_ATTEMPTS and
#   BUILD_MIRROR_DELAY default to /mnt/mitstack-build, /var/lib/mitstack-build,
#   /dev/sda, 30, /etc/resolv.conf, /proc, /sys/class/net, 120 seconds, 60,
#   5 seconds, 240 and 10 seconds.
# It exists because the image embeds every key of the cluster, so it is built
# inside the cluster's own Hetzner project and imager's output, which prints
# that configuration, is discarded. A failed step leaves the builder running,
# which the block reads as a failed build once its deadline passes.
set -euo pipefail

readonly work=${BUILD_WORK_DIR:-/mnt/mitstack-build}
# out lies on the disk, since imager writes its whole 4.2 GiB raw disk there before compressing it.
readonly out=${BUILD_OUT_DIR:-/var/lib/mitstack-build}
readonly disk=${BUILD_DISK:-/dev/sda}
readonly attempts=${BUILD_PULL_ATTEMPTS:-30}
readonly resolv_conf=${BUILD_RESOLV_CONF:-/etc/resolv.conf}
readonly proc=${BUILD_PROC:-/proc}
readonly net_class=${BUILD_NET_CLASS:-/sys/class/net}
readonly address_wait=${BUILD_ADDRESS_WAIT:-120}
readonly fetch_attempts=${BUILD_FETCH_ATTEMPTS:-60}
readonly fetch_delay=${BUILD_FETCH_DELAY:-5}
# The imager build, about 40 minutes of retries and the disk write together stay inside the plane's BuildDeadline.
readonly mirror_attempts=${BUILD_MIRROR_ATTEMPTS:-240}
readonly mirror_delay=${BUILD_MIRROR_DELAY:-10}
readonly staged="$work/bin"
readonly gateway_ca="$work/gateway-ca.crt"
readonly resolvers=("185.12.64.1" "185.12.64.2")

fail() {
  echo "build-image: $*" >&2
  exit 1
}

# private_interface prints the builder's one ethernet interface, its private network's, since it has no public one.
private_interface() {
  local links=("$net_class"/en*)
  if [ "${#links[@]}" -ne 1 ] || [ ! -e "${links[0]}" ]; then
    fail "found no single ethernet interface in $net_class: ${links[*]##*/}"
  fi
  echo "${links[0]##*/}"
}

# await_lease waits for the private interface's DHCP lease, whose address and route to the router the default route needs.
await_lease() {
  local router=$1 link waited
  link=$(private_interface)
  for ((waited = 0; waited < address_wait; waited++)); do
    if ip -4 -o route get "$router" 2> /dev/null | grep -q " dev $link "; then
      return 0
    fi
    sleep 1
  done
  fail "the private interface $link has no IPv4 address routing to $router after $address_wait seconds"
}

# route_through_gateway sends the builder's traffic to the network's router, which forwards it to the gateway.
route_through_gateway() {
  ip route replace default via "$1"
  rm -f "$resolv_conf"
  printf 'nameserver %s\n' "${resolvers[@]}" > "$resolv_conf"
}

pull_imager() {
  local attempt
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    if docker pull --quiet "$1" > /dev/null; then
      return 0
    fi
    sleep 10
  done
  fail "could not pull $1 after $attempts attempts"
}

# fetch_hosting appends the hosting set to the configuration, trusting only the serving server's pinned key, and
# retries while that server boots.
fetch_hosting() {
  local url=$1 pin=$2
  if ! curl -sSf --proto '=https' --tlsv1.3 -k --pinnedpubkey "$pin" --connect-timeout 5 --max-time 60 \
    --retry "$fetch_attempts" --retry-delay "$fetch_delay" --retry-all-errors -o "$work/in/hosting.yaml" "$url"; then
    rm -f "$work/in/config.yaml" "$work/in/hosting.yaml"
    fail "could not fetch the hosting set from $url"
  fi
  printf -- '\n---\n' >> "$work/in/config.yaml"
  cat "$work/in/hosting.yaml" >> "$work/in/config.yaml"
  rm -f "$work/in/hosting.yaml"
}

# take_gateway_ca copies out the certificate the configuration trusts as mitstack-gateway, and no other root it names.
take_gateway_ca() {
  sed -n '/^name: mitstack-gateway$/,/^---$/s/^    //p' "$work/in/config.yaml" > "$gateway_ca"
  if [ ! -s "$gateway_ca" ]; then
    rm -f "$work/in/config.yaml"
    fail "the configuration names no gateway CA"
  fi
}

# await_mirror waits for the gateway's mirror, which answers only once it is complete.
await_mirror() {
  local url=$1
  if ! curl -sSf --proto '=https' --cacert "$gateway_ca" --connect-timeout 5 --max-time 30 \
    --retry "$mirror_attempts" --retry-delay "$mirror_delay" --retry-all-errors -o /dev/null "$url"; then
    fail "the gateway's mirror at $url did not answer after $mirror_attempts retries"
  fi
}

# build runs imager with the kit's arguments and discards its output, since it prints every key of the configuration.
# It reads extensions, the --system-extension-image flags main collects, through bash's dynamic scope.
build() {
  local imager=$1 config=$2
  mkdir -p "$work"
  mountpoint -q "$work" || mount -t tmpfs -o size=2g tmpfs "$work"
  mkdir -p "$work/in" "$out"
  install -m 0600 "$config" "$work/in/config.yaml"
  rm -f "$config"
  take_gateway_ca
  if [ "$#" -eq 4 ]; then
    fetch_hosting "$3" "$4"
  fi
  if ! docker run --rm --privileged -v /dev:/dev -v "$work/in:/in:ro" -v "$out:/out" \
    "$imager" hcloud --arch amd64 --embedded-config-path /in/config.yaml "${extensions[@]}" > /dev/null 2>&1; then
    rm -f "$work/in/config.yaml"
    fail "imager failed; its output is discarded because it holds every cluster key"
  fi
  rm -f "$work/in/config.yaml"
}

# stage copies a program, its libraries and its loader, as ldd resolves them on the builder, into the tmpfs.
stage() {
  local program name arrow library
  program=$(command -v "$1")
  cp -L "$program" "$staged/"
  ldd "$program" | while read -r name arrow library _; do
    if [ "$arrow" = "=>" ] && [ "$library" = "not" ]; then
      fail "ldd could not resolve $name for $program"
    elif [ "$arrow" = "=>" ] && [ "${library#/}" != "$library" ]; then
      cp -L "$library" "$staged/"
    elif [ "${name#/}" != "$name" ]; then
      cp -L "$name" "$staged/ld.so"
    fi
  done
}

# overwrite_disk is the final stage, run by the tmpfs bash, and prints nothing, since a write to the frozen disk blocks.
overwrite_disk() {
  local staged=$1 image=$2 disk=$3 proc=$4
  exec > /dev/null 2>&1
  "$staged/ld.so" --inhibit-cache --library-path "$staged" "$staged/zstd" -dc "$image" |
    "$staged/ld.so" --inhibit-cache --library-path "$staged" "$staged/dd" of="$disk" bs=4M oflag=direct conv=fsync status=none
  "$staged/ld.so" --inhibit-cache --library-path "$staged" "$staged/sleep" 1
  printf o > "$proc/sysrq-trigger"
}

# write_disk freezes the root filesystem, which flushes the removed out, then execs the final stage from the tmpfs in
# the C locale, which reads no locale file from the disk.
write_disk() {
  local images=("$out"/*.raw.zst) program
  if [ "${#images[@]}" -ne 1 ] || [ ! -f "${images[0]}" ]; then
    fail "imager left no single image in $out"
  fi
  cp "${images[0]}" "$work/image.raw.zst"
  rm -rf "$out"
  mkdir -p "$staged"
  for program in bash zstd dd sleep; do
    stage "$program"
  done
  printf '%s\n' "set -euo pipefail" "$(declare -f overwrite_disk)" "overwrite_disk \"\$@\"" > "$staged/overwrite-disk"
  echo "build-image: writing the image to $disk and powering off"
  fsfreeze -f /
  LC_ALL=C exec "$staged/ld.so" --inhibit-cache --library-path "$staged" "$staged/bash" "$staged/overwrite-disk" \
    "$staged" "$work/image.raw.zst" "$disk" "$proc"
}

main() {
  local extensions=()
  while [ "${*: -2:1}" = --system-extension-image ]; do
    extensions+=("${@: -2}")
    set -- "${@:1:$#-2}"
  done
  [ "${*: -1}" != --system-extension-image ] || fail "${*: -1} names no image"
  [ "$#" -eq 4 ] || [ "$#" -eq 6 ] ||
    fail "usage: build-image.sh <imager image> <machine configuration> <network router> <mirror URL> [<hosting set URL> <key pin>]"
  await_lease "$3"
  route_through_gateway "$3"
  pull_imager "$1"
  build "$1" "$2" "${@:5}"
  await_mirror "$4"
  write_disk
}

main "$@"
