# Sourced by the app/ hooks: put npm on PATH, or say the check did not run.
#
# A hook's shell never activates mise, so a Node installed through it is not on
# PATH and every check "failed" with `npm: command not found`. CI's version
# first, then any that is installed; a hook is no place to download one.
# shellcheck shell=bash
if ! command -v npm >/dev/null; then
  mise="$(command -v mise || echo "$HOME/.local/bin/mise")"
  for version in 22 24 "$("$mise" latest --installed node 2>/dev/null)"; do
    if [[ -n "$version" ]] && node="$("$mise" where "node@$version" 2>/dev/null)"; then
      PATH="$node/bin:$PATH"
      break
    fi
  done
fi
if ! command -v npm >/dev/null; then
  jq -n '{systemMessage: "app/ checks did not run: npm is not on PATH and mise has no Node installed."}'
  exit 0
fi
