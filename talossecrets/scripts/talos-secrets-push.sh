#!/usr/bin/env bash
# Commits the sealed Talos secrets bundle the ConfigMap holds to the cluster repository, unless the repository holds the
# file already.
# Usage: talos-secrets-push.sh, with the variables main names set as the CronJob mitstack-talos-secrets-push sets them.
# It exists so the pod that holds the write key holds the PGP message alone, never the Talos identity that reads the
# bundle.
set -euo pipefail

work=""

say() {
  echo "talos-secrets-push: $*" >&2
}

fail() {
  say "$*"
  exit 1
}

remove_work() {
  if [ -n "$work" ]; then
    rm -rf "$work"
  fi
}

# answer is the end of git's stderr, which it reads on stdin, without its blank lines, which keeps GitHub's own refusal
# ahead of git's advice.
answer() {
  grep -v '^[[:space:]]*$' | tail -n 4 || true
}

use_deploy_key() {
  install -m 0600 "$MITSTACK_DEPLOY_KEY_FILE" "$work/deploy-key"
  export GIT_SSH_COMMAND="ssh -i $work/deploy-key -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$MITSTACK_KNOWN_HOSTS_FILE -o BatchMode=yes -o ConnectTimeout=10"
  export GIT_TERMINAL_PROMPT=0
}

# clone_file takes the content of $MITSTACK_FILE alone, since the pod's memory disk does not hold every file of the
# repository.
clone_file() {
  local repository=$work/repository
  git clone --quiet --depth 1 --filter=blob:none --no-checkout "$MITSTACK_REPOSITORY_URL" "$repository" &&
    git -C "$repository" sparse-checkout set --no-cone "/$MITSTACK_FILE" &&
    git -C "$repository" checkout --quiet
}

# fetch keeps git's stderr in memory, since a full disk takes no log.
fetch() {
  local printed
  printed=$(clone_file 2>&1) ||
    fail "cloning the cluster repository failed: $(printf '%s\n' "${printed:-git printed nothing}" | answer)"
}

# encrypted is whether the file opens as a message to a public key, read without decrypting; gpg's stderr is dropped
# since it quotes the lines it cannot read.
encrypted() {
  local packets
  mkdir -m 0700 "$work/gnupg"
  packets=$(GNUPGHOME="$work/gnupg" gpg --batch --list-only --list-packets "$1" 2> /dev/null) || return 1
  grep -q '^:pubkey enc packet:' <<< "$packets"
}

# check_message refuses anything but one armored PGP message opening with a session key to a public key, so a plain
# bundle in the ConfigMap never reaches Git.
check_message() {
  local file=$MITSTACK_SEALED_FILE
  if [ ! -s "$file" ]; then
    fail "the ConfigMap $MITSTACK_CONFIGMAP holds no sealed bundle yet, so there is nothing to commit"
  fi
  if [ "$(head -n 1 "$file")" != "-----BEGIN PGP MESSAGE-----" ] || [ "$(tail -n 1 "$file")" != "-----END PGP MESSAGE-----" ] ||
    [ "$(grep -c -- '-----BEGIN ' "$file")" -ne 1 ] || ! encrypted "$file"; then
    fail "the ConfigMap $MITSTACK_CONFIGMAP holds something other than one armored PGP message, which this Job does not commit"
  fi
}

push() {
  local repository=$work/repository
  cat "$MITSTACK_SEALED_FILE" > "$repository/$MITSTACK_FILE" &&
    git -C "$repository" add "$MITSTACK_FILE" &&
    git -C "$repository" -c user.name="mitstack Talos secrets" -c user.email=talos-secrets@mitstack.dev commit --quiet \
      -m "Record the cluster's Talos secrets bundle, a PGP message to the cluster's recipient key" &&
    git -C "$repository" push --quiet origin HEAD
}

main() {
  work=$(mktemp -d)
  trap remove_work EXIT
  use_deploy_key
  fetch
  if [ -e "$work/repository/$MITSTACK_FILE" ]; then
    say "the cluster repository holds $MITSTACK_FILE already, so this Job changes nothing"
    return 0
  fi
  check_message
  if ! push 2> "$work/git.log"; then
    fail "committing and pushing $MITSTACK_FILE failed, and the next run pushes the same message: $(answer < "$work/git.log")"
  fi
  say "committed $MITSTACK_FILE to the cluster repository"
}

main "$@"
