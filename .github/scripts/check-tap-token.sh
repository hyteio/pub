#!/usr/bin/env bash
# Checks that TAP_TOKEN can push to the Homebrew tap, without pushing anything:
#   TAP_TOKEN=... check-tap-token.sh
# Fails if it is missing, expired, revoked or read-only. Warns when it expires within 14 days.
set -euo pipefail
repo=hyteio/homebrew-tap
fix="Make a new fine-grained token (contents: read and write on $repo), save it as HOMEBREW_TAP_TOKEN in the homebrew environment, and run the failed job again."

fail() { echo "::error::$1 $fix"; exit 1; }
# Curl reads the token from its standard input, so it isn't in the process list.
request() { curl -sS -o /dev/null --connect-timeout 10 --max-time 30 --retry 3 -w '%{http_code}' -K - "$@" || true; }

[ -n "${TAP_TOKEN:-}" ] || fail "HOMEBREW_TAP_TOKEN is not set."

headers=$(mktemp); trap 'rm -f "$headers"' EXIT
status=$(printf 'header = "Authorization: Bearer %s"\n' "$TAP_TOKEN" |
  request -D "$headers" "https://api.github.com/repos/$repo")
case $status in
  200) ;;
  401) fail "HOMEBREW_TAP_TOKEN has expired or was revoked." ;;
  *) echo "::error::Can't check HOMEBREW_TAP_TOKEN: GitHub answered $status for $repo."; exit 1 ;;
esac

# What git asks first when it pushes. GitHub refuses it to a token that can't write.
status=$(printf 'user = "x-access-token:%s"\n' "$TAP_TOKEN" |
  request "https://github.com/$repo.git/info/refs?service=git-receive-pack")
case $status in
  200) ;;
  401 | 403 | 404) fail "HOMEBREW_TAP_TOKEN can't write to $repo." ;;
  *) echo "::error::Can't check HOMEBREW_TAP_TOKEN: GitHub answered $status for a push to $repo."; exit 1 ;;
esac

# A token without an end date has no such header.
expires=$(tr -d '\r' < "$headers" | sed -n 's/^github-authentication-token-expiration: *//Ip' | tail -1)
if [ -z "$expires" ]; then
  echo "HOMEBREW_TAP_TOKEN can write to $repo and has no end date."
  exit 0
fi
days=$((($(date -d "$expires" +%s) - $(date +%s)) / 86400))
echo "HOMEBREW_TAP_TOKEN can write to $repo and expires on $expires."
[ "$days" -ge 14 ] || echo "::warning::HOMEBREW_TAP_TOKEN expires in $days days, on $expires. Replace it before the next release."
