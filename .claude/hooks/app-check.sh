#!/usr/bin/env bash
# PostToolUse (Edit|Write): type-check and lint the v2 web app after Claude
# edits one of its source files, and hand any failure back to Claude.
#
# Does nothing until app/ is scaffolded (no app/package.json), and nothing for
# files outside app/ or that aren't source (an edit to app/CLAUDE.md).
# Exit 2 is how a PostToolUse hook reports a problem to Claude: stderr becomes
# its feedback.
set -uo pipefail

root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
app="$root/app"
[[ -f "$app/package.json" ]] || exit 0

file="$(jq -r '.tool_input.file_path // .tool_response.filePath // empty')"
[[ -n "$file" ]] || exit 0
case "$file" in
  "$app"/node_modules/*|"$app"/dist/*) exit 0 ;;
  "$app"/*.ts|"$app"/*.tsx|"$app"/*.css|"$app"/*.json) ;;
  *) exit 0 ;;
esac

# shellcheck source=find-node.sh
source "$root/.claude/hooks/find-node.sh"

cd "$app" || exit 0
if ! out="$(npm run --silent typecheck 2>&1 && npm run --silent lint 2>&1)"; then
  {
    echo "app/ type check or lint failed after editing ${file#"$root"/}:"
    echo "$out" | tail -40
  } >&2
  exit 2
fi
exit 0
