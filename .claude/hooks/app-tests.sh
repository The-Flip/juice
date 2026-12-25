#!/usr/bin/env bash
# Stop: when the v2 web app has uncommitted changes, run its unit tests before
# Claude finishes, and send it back to work if they fail.
#
# Does nothing until app/ is scaffolded (no app/package.json), or when nothing
# under app/ has changed. Blocks at most once per stop: if Claude is already
# continuing because of this hook (`stop_hook_active`), it lets the stop
# through and tells the user instead, so a test Claude cannot fix never traps
# the session in a loop.
set -uo pipefail

root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
app="$root/app"
[[ -f "$app/package.json" ]] || exit 0
[[ -n "$(git -C "$root" status --porcelain -- app 2>/dev/null)" ]] || exit 0

# shellcheck source=find-node.sh
source "$root/.claude/hooks/find-node.sh"

again="$(jq -r '.stop_hook_active // false')"

cd "$app" || exit 0
if out="$(npm test --silent 2>&1)"; then
  exit 0
fi

if [[ "$again" == "true" ]]; then
  jq -n '{systemMessage: "app/ unit tests are still failing (npm test in app/)."}'
  exit 0
fi

{
  echo "app/ has uncommitted changes and its unit tests fail. Fix them, or say plainly that they fail and why, before finishing:"
  echo "$out" | tail -40
} >&2
exit 2
