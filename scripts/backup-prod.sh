#!/usr/bin/env bash
# Pull a consistent backup of the production juice DB to data/backups/.
#
# Reads JUICE_PROD_URL (e.g. https://juice.theflip.museum) and
# JUICE_BACKUP_TOKEN. Both can live in .env, which is sourced if present.
# The token is sent as an Authorization: Bearer header (never in the URL).
#
# Usage: backup-prod.sh [DAYS]. With DAYS, raw readings are only the last
# DAYS days (every other table is whole): small and quick, for diagnosis.
set -euo pipefail

cd "$(dirname "$0")/.."

# shellcheck disable=SC1091
[ -f .env ] && set -a && . ./.env && set +a

: "${JUICE_PROD_URL:?set JUICE_PROD_URL (e.g. https://juice.theflip.museum)}"
: "${JUICE_BACKUP_TOKEN:?set JUICE_BACKUP_TOKEN (the production backup secret)}"

days="${1:-}"
query=""
if [ -n "$days" ]; then
  query="?readings_days=${days}"
fi

mkdir -p data/backups
out="data/backups/juice-$(date -u +%Y%m%dT%H%M%SZ).duckdb"

echo "Pulling backup from ${JUICE_PROD_URL}/api/backup${query} ..."
# Give up on a transfer that has stalled, but not on a slow one. Nothing arrives
# until the server has made its copy, which took 150 s for 5.4 GB.
curl -fSL --speed-limit 1 --speed-time 600 \
  -H "Authorization: Bearer ${JUICE_BACKUP_TOKEN}" \
  "${JUICE_PROD_URL%/}/api/backup${query}" \
  -o "$out"

# Verify it opens and has data before trusting it.
if ! uv run python - "$out" <<'PY'
import sys, duckdb
path = sys.argv[1]
con = duckdb.connect(path, read_only=True)
n = con.execute("SELECT count(*) FROM readings").fetchone()[0]
con.close()
print(f"  OK — {n} readings rows")
PY
then
  echo "Downloaded file failed verification; removing." >&2
  rm -f "$out"
  exit 1
fi

echo "Backup saved to $out"
# Emit the path on stdout so other scripts can capture it.
echo "$out"
