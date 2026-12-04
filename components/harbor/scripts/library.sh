#!/usr/bin/env bash
# Deletes library, the project Harbor's first start creates public, and succeeds when Harbor holds none.
# Usage: HARBOR_API=<Harbor's core URL> HARBOR_ADMIN_PASSWORD_FILE=<file> library.sh
# It exists because no Harbor setting creates library private or leaves it out, and a public project serves anonymous
# pulls.
set -euo pipefail
shopt -s inherit_errexit

# The last line of the log is the failed pod's message, which the node report carries.
fail() {
  printf 'harbor library: %s\n' "$*" >&2
  exit 1
}

for name in HARBOR_API HARBOR_ADMIN_PASSWORD_FILE; do
  [ -n "${!name:-}" ] || fail "$name is not set"
done

password=$(<"$HARBOR_ADMIN_PASSWORD_FILE") || fail "the admin password cannot be read"
[[ $password =~ ^[A-Za-z0-9]+$ ]] || fail "the admin password holds a character a curl config line cannot carry"

# The header makes Harbor read library as a project's name, and the admin's password reaches curl on its standard input.
code=$(printf 'user = "admin:%s"\n' "$password" | curl -sS --config - -o /dev/null -w '%{http_code}' -X DELETE \
  -H 'X-Is-Resource-Name: true' "$HARBOR_API/api/v2.0/projects/library") || fail "Harbor's core does not answer"
case $code in
  200) echo "harbor library: deleted the project library" ;;
  404) echo "harbor library: Harbor holds no project library" ;;
  412) fail "the project library holds repositories, so Harbor keeps it" ;;
  *) fail "Harbor answered $code to deleting the project library" ;;
esac
