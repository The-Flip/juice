#!/usr/bin/env bash
# Install, update, or operate airtap on a museum box over ssh. Idempotent, and
# modelled on scripts/deploy-tap.sh.
#
#   scripts/deploy-air.sh <host> [install|restart|stop|status|logs|pull]
#
# The box ends up laid out like this (see deploy/airtap/compose.yml):
#
#   /home/airtap/          service user `airtap`, uid 10002 — the uid the image runs as
#     app/                 synced source: airtap/, pyproject.toml, uv.lock, Dockerfile.airtap, compose.yml
#     airtap.toml          deploy/airtap/<host>.toml
#     .env                 secrets, written from this shell's environment, 0640
#     data/                buffer.db, the ssh key (id_airtap), known_hosts, logs/
#     DEPLOYED             what was deployed, when, by whom
#
# Secrets come from the local environment (or a local .env, sourced if present):
#   AIR_UPLINK_URL / AIR_UPLINK_TOKEN  juice's air ingest endpoint + shared secret
#   AIR_SSH_PASSWORD                   the monitors' root password (key self-heal)
# On first install an ed25519 keypair is generated in data/; its public half is
# installed on each monitor automatically the first time airtap reads it (key
# auth is refused, so it falls back to the password and reinstalls the key).
#
# `pull` copies the day logs and the buffer to pulls/<host>-air/ for a local look.
set -euo pipefail

cd "$(dirname "$0")/.."

# shellcheck disable=SC1091
[ -f .env ] && set -a && . ./.env && set +a

usage() {
  sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 64
}

[ $# -ge 1 ] || usage
HOST=$1
ACTION=${2:-install}
shift; [ $# -eq 0 ] || shift

SERVICE_USER=airtap
SERVICE_UID=10002
REMOTE_HOME=/home/$SERVICE_USER
HOST_CONFIG=deploy/airtap/$HOST.toml
SHIPPED=(airtap pyproject.toml uv.lock Dockerfile.airtap deploy/airtap)

SSH=(ssh -o BatchMode=yes -o ControlPath=none)
as_airtap="sudo -n -u $SERVICE_USER"
COMPOSE="docker compose --project-directory $REMOTE_HOME -f $REMOTE_HOME/app/compose.yml"

remote() { "${SSH[@]}" "$HOST" "$@"; }
push() { rsync -az --chmod=D755,F644 -e "${SSH[*]}" --rsync-path="$as_airtap rsync" "$@"; }
say() { printf '\n== %s\n' "$*"; }

both_or_neither() {
  if { [ -n "${!1:-}" ] && [ -z "${!2:-}" ]; } || { [ -z "${!1:-}" ] && [ -n "${!2:-}" ]; }; then
    echo "$1 and $2 must be set together" >&2
    exit 1
  fi
}

provision() {
  say "provisioning $SERVICE_USER on $HOST"
  # shellcheck disable=SC2087
  remote sudo -n bash -s <<EOF
set -euo pipefail
reown=0
if getent group $SERVICE_USER >/dev/null; then
  gid=\$(getent group $SERVICE_USER | cut -d: -f3)
  [ "\$gid" = "$SERVICE_UID" ] || { groupmod --gid $SERVICE_UID $SERVICE_USER; reown=1; }
else
  taken=\$(getent group $SERVICE_UID | cut -d: -f1 || true)
  [ -z "\$taken" ] || { echo "gid $SERVICE_UID is already taken by \$taken" >&2; exit 1; }
  groupadd --system --gid $SERVICE_UID $SERVICE_USER
fi
if id -u $SERVICE_USER >/dev/null 2>&1; then
  actual=\$(id -u $SERVICE_USER)
  [ "\$actual" = "$SERVICE_UID" ] || { echo "user $SERVICE_USER exists with uid \$actual, not $SERVICE_UID" >&2; exit 1; }
  [ "\$(id -g $SERVICE_USER)" = "$SERVICE_UID" ] || { usermod --gid $SERVICE_USER $SERVICE_USER; reown=1; }
else
  if getent passwd $SERVICE_UID >/dev/null; then
    echo "uid $SERVICE_UID is already taken by \$(getent passwd $SERVICE_UID | cut -d: -f1)" >&2; exit 1
  fi
  useradd --system --uid $SERVICE_UID --gid $SERVICE_USER --create-home --home-dir $REMOTE_HOME \\
          --shell /usr/sbin/nologin $SERVICE_USER
fi
chmod 750 $REMOTE_HOME
[ "\$reown" = 0 ] || chown -R $SERVICE_USER:$SERVICE_USER $REMOTE_HOME
if ! id -nG "\$SUDO_USER" | tr ' ' '\n' | grep -qx $SERVICE_USER; then
  usermod -aG $SERVICE_USER "\$SUDO_USER"
fi
$as_airtap mkdir -p $REMOTE_HOME/app $REMOTE_HOME/data $REMOTE_HOME/data/logs
# One-time keypair for airtap -> monitors; public half installs itself on first read.
$as_airtap sh -c 'test -f $REMOTE_HOME/data/id_airtap || ssh-keygen -t ed25519 -N "" -C airtap@$HOST -f $REMOTE_HOME/data/id_airtap'
EOF
}

quoted() {
  local v=$1
  if [[ $v != *"'"* ]]; then
    printf "'%s'" "$v"
  else
    v=${v//\\/\\\\}; v=${v//\"/\\\"}; v=${v//\$/\$\$}
    printf '"%s"' "$v"
  fi
}

write_env() {
  say "writing $REMOTE_HOME/.env"
  both_or_neither AIR_UPLINK_URL AIR_UPLINK_TOKEN
  # Read the keys already in the remote .env. The remote snippet exits 0 whether
  # or not the file exists (a first install has none), so a non-zero here means
  # the ssh/read itself failed — abort rather than treat it as "no secrets set"
  # and silently drop the box's existing uplink/password on the write below.
  local have_remote probe
  probe="f='$REMOTE_HOME/.env'; [ -f \"\$f\" ] && sed -n 's/^\([A-Z_]*\)=.*/\1/p' \"\$f\"; exit 0"
  if ! have_remote=$(printf '%s\n' "$probe" | remote "$as_airtap bash -s"); then
    echo "cannot read $REMOTE_HOME/.env on $HOST (ssh/read failed); aborting before overwrite" >&2
    exit 1
  fi
  local var
  for var in AIR_UPLINK_URL AIR_SSH_PASSWORD; do
    if grep -qx "$var" <<<"$have_remote" && [ -z "${!var:-}" ] && [ "${DEPLOY_AIR_UNSET:-}" != 1 ]; then
      echo "$var is set on $HOST but not in this shell; export it, or DEPLOY_AIR_UNSET=1 to drop it" >&2
      exit 1
    fi
  done
  {
    echo "# Written by scripts/deploy-air.sh; change the deploy environment, not this file."
    echo "AIR_SSH_KEY=/data/id_airtap"
    [ -z "${AIR_UPLINK_URL:-}" ] || printf 'AIR_UPLINK_URL=%s\nAIR_UPLINK_TOKEN=%s\n' "$(quoted "$AIR_UPLINK_URL")" "$(quoted "$AIR_UPLINK_TOKEN")"
    [ -z "${AIR_SSH_PASSWORD:-}" ] || printf 'AIR_SSH_PASSWORD=%s\n' "$(quoted "$AIR_SSH_PASSWORD")"
  } | remote "$as_airtap sh -c 'umask 027; cat > $REMOTE_HOME/.env && chmod 640 $REMOTE_HOME/.env'"
  echo "uplink: ${AIR_UPLINK_URL:+configured}${AIR_UPLINK_URL:-none (standalone)}"
  # Never echo the secret itself: print only whether it is set.
  echo "ssh password for key self-heal: $([ -n "${AIR_SSH_PASSWORD:-}" ] && echo configured || echo none)"
}

deployed_stamp() {
  local sha dirty=""
  sha=$(git rev-parse --short HEAD)
  [ -z "$(git status --porcelain -- "${SHIPPED[@]}")" ] || dirty="+dirty"
  echo "sha=$sha$dirty at=$(date -u +%Y-%m-%dT%H:%M:%SZ) by=$(id -un)@$(hostname)"
}

install() {
  [ -f "$HOST_CONFIG" ] || { echo "no $HOST_CONFIG — write one (deploy/airtap/bumper.toml is the model)" >&2; exit 1; }
  # Fail here, with airtap's own message, rather than in a crash loop on the box.
  uv run --no-sync python -c "from airtap.config import load; load('$HOST_CONFIG')"
  provision
  write_env
  say "syncing source to $HOST:$REMOTE_HOME/app"
  push --delete --exclude __pycache__ airtap/ "$HOST:$REMOTE_HOME/app/airtap/"
  push pyproject.toml uv.lock Dockerfile.airtap "$HOST:$REMOTE_HOME/app/"
  push deploy/airtap/compose.yml "$HOST:$REMOTE_HOME/app/compose.yml"
  local recreate=()
  if [ -n "$(push -i "$HOST_CONFIG" "$HOST:$REMOTE_HOME/airtap.toml")" ]; then
    recreate=(--force-recreate)
    echo "airtap.toml changed; the container will be recreated"
  fi
  local stamp
  stamp=$(deployed_stamp)
  echo "$stamp" | remote "$as_airtap sh -c 'cat > $REMOTE_HOME/DEPLOYED'"
  echo "$stamp"
  say "building and starting"
  remote "$COMPOSE up -d --build --remove-orphans ${recreate[*]:-}"
  status
}

status() {
  say "status on $HOST"
  remote "$COMPOSE ps" || true
  say "recent cycles"
  remote "$COMPOSE logs --tail=20 airtap" 2>/dev/null | grep -E "Air cycle|Air backfill|Air uplink|ERROR|WARNING" | tail -20 || true
}

case "$ACTION" in
  install)  install ;;
  restart)  remote "$COMPOSE restart"; status ;;
  stop)     remote "$COMPOSE down" ;;
  status)   status ;;
  logs)     remote "$COMPOSE logs -f --tail=100 airtap" ;;
  pull)
    dest="pulls/$HOST-air"; mkdir -p "$dest"
    # The buffer runs in WAL mode, so a bare copy of buffer.db can miss rows
    # still in buffer.db-wal. Snapshot it consistently with sqlite3's .backup
    # (works while the collector writes); fall back to copying buffer.db* so the
    # WAL rides along if sqlite3 isn't on the box.
    if remote "$as_airtap sh -c 'command -v sqlite3 >/dev/null 2>&1'"; then
      remote "$as_airtap sqlite3 $REMOTE_HOME/data/buffer.db \".backup '$REMOTE_HOME/data/buffer-pull.db'\""
      push "$HOST:$REMOTE_HOME/data/buffer-pull.db" "$dest/buffer.db"
      remote "$as_airtap rm -f $REMOTE_HOME/data/buffer-pull.db"
    else
      push "$HOST:$REMOTE_HOME/data/buffer.db*" "$dest/"
    fi
    push -r "$HOST:$REMOTE_HOME/data/logs/" "$dest/logs/" || true
    echo "pulled to $dest/"
    ;;
  *) usage ;;
esac
