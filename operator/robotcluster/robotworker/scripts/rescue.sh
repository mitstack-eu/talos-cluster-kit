#!/usr/bin/env bash
# Runs in Hetzner's rescue system on a Robot worker, handed over a helper's
# SSH session. "read" prints each disk with its serial, the MAC of the card
# the default route leaves by, and whether the firmware booted by UEFI.
# "write" checks the card is the one the image was built for, brings up the
# vSwitch VLAN, waits until the image server answers over it, clears every
# disk's arrays and signatures, and streams the image onto the disk with the
# lowest serial.
# Usage: rescue.sh read
#        rescue.sh write <vlan> <address/prefix> <vswitch gateway> <image server> <port> <pin> <mac>
#   RESCUE_SYS, RESCUE_DEV, RESCUE_FETCH_ATTEMPTS and RESCUE_FETCH_DELAY
#   default to /sys, /dev, 36 and 10 seconds.
# It exits 65 for another card and 75 when the image server never answered,
# each before any disk is touched, and 1 on any other failure.
# It waits for the image server through curl's own retries, since the image
# server sends no signal once its image is built, and at most six minutes,
# since the helper's mailbox lives fifteen.
# It exists because the image, which holds the cluster's keys, must reach the
# disk only over the vSwitch, from a server whose TLS key the rescue checks
# against the pin, while the helper's session carries no secret.
set -euo pipefail

readonly sys=${RESCUE_SYS:-/sys}
readonly dev=${RESCUE_DEV:-/dev}
readonly attempts=${RESCUE_FETCH_ATTEMPTS:-36}
readonly delay=${RESCUE_FETCH_DELAY:-10}
readonly vswitch_link=vsw0
readonly vswitch_mtu=1400
# curl's exit status when the server's key is not the pinned one.
readonly pin_refused=90
readonly card_changed=65
readonly image_server_silent=75

fail() {
  echo "rescue: $*" >&2
  exit 1
}

fail_with() {
  local status=$1
  shift
  echo "rescue: $*" >&2
  exit "$status"
}

# disks prints the kernel name of each NVMe and SATA disk.
disks() {
  local d
  for d in "$sys"/block/nvme*n* "$sys"/block/sd*; do
    [ -e "$d" ] || continue
    echo "${d##*/}"
  done
}

serial_of() {
  local d=$sys/block/$1
  tr -d ' \n' < "$d/device/serial" 2> /dev/null || tr -d ' \n' < "$d/serial" 2> /dev/null || true
}

public_link() {
  local link
  link=$(ip -o route show default | awk '{for (i = 1; i < NF; i++) if ($i == "dev") { print $(i + 1); exit }}')
  [ -n "$link" ] || fail "found no default route, so no public card"
  echo "$link"
}

card_of() {
  tr '[:upper:]' '[:lower:]' < "$sys/class/net/$1/address"
}

read_hardware() {
  local d size link mac
  link=$(public_link)
  mac=$(card_of "$link")
  [ -n "$mac" ] || fail "the public card $link names no address"
  if [ -d "$sys/firmware/efi" ]; then echo "efi yes"; else echo "efi no"; fi
  echo "mac $mac"
  for d in $(disks); do
    size=$(cat "$sys/block/$d/size")
    echo "disk $d $(serial_of "$d") $((size * 512))"
  done
}

# clear_disks stops every array and volume group and wipes every signature, so no old RAID or LVM claims a disk after the write.
clear_disks() {
  local d part md vg
  for vg in $(vgs --noheadings -o vg_name 2> /dev/null || true); do
    vgchange -an "$vg"
  done
  for md in "$dev"/md[0-9]*; do
    [ -e "$md" ] && mdadm --stop "$md"
  done
  for d in $(disks); do
    for part in "$sys/block/$d/$d"*; do
      [ -e "$part" ] || continue
      mdadm --zero-superblock "$dev/${part##*/}" 2> /dev/null || true
      wipefs -a "$dev/${part##*/}"
    done
    wipefs -a "$dev/$d"
    sgdisk --zap-all "$dev/$d"
  done
}

# first_disk is the disk with the lowest serial, the one the read named, since a serial outlives a kernel name.
first_disk() {
  local d serial first='' first_serial=''
  for d in $(disks); do
    serial=$(serial_of "$d")
    [ -n "$serial" ] || continue
    if [ -z "$first" ] || [[ "$serial" < "$first_serial" ]]; then
      first=$d first_serial=$serial
    fi
  done
  [ -n "$first" ] || fail "no disk names a serial"
  echo "$dev/$first"
}

join_vswitch() {
  local link=$1 vlan=$2 address=$3 gateway=$4 server=$5
  ip link add link "$link" name "$vswitch_link" type vlan id "$vlan"
  ip link set "$vswitch_link" mtu "$vswitch_mtu" up
  ip addr add "$address" dev "$vswitch_link"
  ip route add "$server/32" via "$gateway" dev "$vswitch_link"
}

refuse_other_key() {
  [ "$1" -ne "$pin_refused" ] || fail "$2 presented a key other than the pinned $3, so nothing more is written"
}

# await_image_server asks for the image's headers through curl's retries until the server answers with the pinned key.
await_image_server() {
  local url=$1 pin=$2 status=0
  curl --silent --show-error --fail --insecure --pinnedpubkey "$pin" --connect-timeout 10 \
    --retry "$attempts" --retry-delay "$delay" --retry-all-errors --head "$url" > /dev/null || status=$?
  refuse_other_key "$status" "$url" "$pin"
  [ "$status" -eq 0 ] ||
    fail_with "$image_server_silent" "$url gave no answer after $attempts retries, the last ending with curl status $status, so no disk was touched"
}

# stream_image writes the image onto disk in one fetch, since the server answered already and a retried stream would
# write the restarted image after the bytes the failed one left.
stream_image() {
  local url=$1 pin=$2 disk=$3 statuses
  set +e
  curl --silent --show-error --fail --insecure --pinnedpubkey "$pin" --connect-timeout 10 "$url" |
    dd of="$disk" bs=4M conv=notrunc,fsync status=none
  statuses=("${PIPESTATUS[@]}")
  set -e
  refuse_other_key "${statuses[0]}" "$url" "$pin"
  [ "${statuses[*]}" = "0 0" ] || fail "writing $url onto $disk failed with curl status ${statuses[0]} and dd status ${statuses[1]}"
}

# write_image clears the disks only once the card matched and the image server answered with the pinned key over the vSwitch.
write_image() {
  [ "$#" -eq 7 ] || fail "usage: rescue.sh write <vlan> <address/prefix> <vswitch gateway> <image server> <port> <pin> <mac>"
  local disk tool link card want url="https://$4:$5/image.raw"
  for tool in curl dd wipefs sgdisk mdadm; do
    command -v "$tool" > /dev/null || fail "the rescue system has no $tool, so no disk was touched"
  done
  link=$(public_link)
  card=$(card_of "$link")
  want=$(echo "$7" | tr '[:upper:]' '[:lower:]')
  [ "$card" = "$want" ] ||
    fail_with "$card_changed" "the server's card reads $card now and $want when the image was built for it, so its image would bring up no vSwitch link and nothing was written"
  disk=$(LC_ALL=C first_disk)
  join_vswitch "$link" "$1" "$2" "$3" "$4"
  await_image_server "$url" "$6"
  clear_disks
  stream_image "$url" "$6" "$disk"
  sync
  ip link del "$vswitch_link"
  echo "rescue: wrote the image to $disk"
}

case ${1:-} in
  read) read_hardware ;;
  write) shift && write_image "$@" ;;
  *) fail "usage: rescue.sh read | rescue.sh write ..." ;;
esac
