#!/usr/bin/env bash
set -euo pipefail

WORKSPACE="/Users/chadthompsonsmith/.openclaw/workspace"
BACKUP_BASE="/Users/chadthompsonsmith/OneDrive/OpenClawBackup"
DAILY_DIR="$BACKUP_BASE/daily"
WEEKLY_DIR="$BACKUP_BASE/weekly"

MODE="restore"
DRY_RUN=0
FORCE=0
WEEKLY_ARCHIVE="latest"
DAILY_DB="latest"
DAILY_STATE="latest"

log() { echo "[$(date +"%F %T")] $*"; }
err() { echo "ERROR: $*" >&2; }

usage() {
  cat <<EOF
Usage:
  $0 list
  $0 restore [--weekly <path|latest>] [--daily-db <path|latest|skip>] [--daily-state <path|latest|skip>] [--dry-run] [--force]

Behavior:
  - Restores workspace files from latest weekly archive by default.
  - Restores runtime DB/state from daily snapshots when available (falls back to weekly runtime payload).

Examples:
  $0 list
  $0 restore --dry-run
  $0 restore --weekly /Users/.../workspace-weekly-20260215-073958.tar.gz --force
EOF
}

latest_match() {
  local dir="$1"
  local pattern="$2"
  find "$dir" -maxdepth 1 -type f -name "$pattern" -print | sort | tail -n 1
}

list_backups() {
  echo "== Weekly archives =="
  find "$WEEKLY_DIR" -maxdepth 1 -type f -name 'workspace-*.tar.gz' -print | sort || true
  echo
  echo "== Daily DB snapshots =="
  find "$DAILY_DIR" -maxdepth 1 -type f -name 'market_heartbeat-*.sqlite' -print | sort || true
  echo
  echo "== Daily state snapshots =="
  find "$DAILY_DIR" -maxdepth 1 -type f -name 'heartbeat-state-*.json' -print | sort || true
}

copy_file() {
  local src="$1"
  local dst="$2"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "DRY-RUN copy: $src -> $dst"
  else
    mkdir -p "$(dirname "$dst")"
    cp -f "$src" "$dst"
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    list)
      MODE="list"
      shift
      ;;
    restore)
      MODE="restore"
      shift
      ;;
    --weekly)
      WEEKLY_ARCHIVE="$2"
      shift 2
      ;;
    --daily-db)
      DAILY_DB="$2"
      shift 2
      ;;
    --daily-state)
      DAILY_STATE="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --force)
      FORCE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      err "Unknown arg: $1"
      usage
      exit 1
      ;;
  esac
done

if [[ "$MODE" == "list" ]]; then
  list_backups
  exit 0
fi

if [[ "$WEEKLY_ARCHIVE" == "latest" ]]; then
  WEEKLY_ARCHIVE="$(latest_match "$WEEKLY_DIR" 'workspace-weekly-*.tar.gz')"
  if [[ -z "$WEEKLY_ARCHIVE" ]]; then
    WEEKLY_ARCHIVE="$(latest_match "$WEEKLY_DIR" 'workspace-monthly-*.tar.gz')"
  fi
fi

[[ -n "$WEEKLY_ARCHIVE" ]] || { err "No weekly/monthly archive found."; exit 1; }
[[ -f "$WEEKLY_ARCHIVE" ]] || { err "Weekly archive missing: $WEEKLY_ARCHIVE"; exit 1; }

if [[ "$DAILY_DB" == "latest" ]]; then
  DAILY_DB="$(latest_match "$DAILY_DIR" 'market_heartbeat-*.sqlite')"
fi
if [[ "$DAILY_STATE" == "latest" ]]; then
  DAILY_STATE="$(latest_match "$DAILY_DIR" 'heartbeat-state-*.json')"
fi

if [[ "$FORCE" -ne 1 && "$DRY_RUN" -ne 1 ]]; then
  read -r -p "Restore into $WORKSPACE from $(basename "$WEEKLY_ARCHIVE")? [y/N] " ans
  [[ "$ans" =~ ^[Yy]$ ]] || { log "Aborted."; exit 1; }
fi

TMP_DIR="$(mktemp -d)"
cleanup() { rm -rf "$TMP_DIR"; }
trap cleanup EXIT

tar -xzf "$WEEKLY_ARCHIVE" -C "$TMP_DIR"

STAMP="$(date +"%Y%m%d-%H%M%S")"
PREFLIGHT_DIR="$WORKSPACE/.restore-preflight/$STAMP"

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "DRY-RUN preflight backup dir: $PREFLIGHT_DIR"
else
  mkdir -p "$PREFLIGHT_DIR"
fi

# Save preflight copies of key mutable artifacts.
for p in \
  "$WORKSPACE/data/market_heartbeat.sqlite" \
  "$WORKSPACE/memory/heartbeat-state.json" \
  "$WORKSPACE/AGENTS.md" "$WORKSPACE/HEARTBEAT.md" "$WORKSPACE/TOOLS.md" "$WORKSPACE/USER.md"; do
  if [[ -f "$p" ]]; then
    copy_file "$p" "$PREFLIGHT_DIR/${p#$WORKSPACE/}"
  fi
done

# Restore workspace files from archive (excluding runtime db/state paths).
if [[ -d "$TMP_DIR/workspace" ]]; then
  if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "DRY-RUN rsync: $TMP_DIR/workspace/ -> $WORKSPACE/"
  else
    rsync -a \
      --exclude='.git/' \
      --exclude='data/' \
      --exclude='memory/heartbeat-state.json' \
      "$TMP_DIR/workspace/" "$WORKSPACE/"
  fi
else
  err "Archive missing workspace/ payload"
  exit 1
fi

# Runtime restore precedence: daily snapshots, then weekly runtime payload.
DB_SRC=""
STATE_SRC=""

if [[ "$DAILY_DB" != "skip" && -n "$DAILY_DB" && -f "$DAILY_DB" ]]; then
  DB_SRC="$DAILY_DB"
elif [[ -f "$TMP_DIR/runtime/market_heartbeat.sqlite" ]]; then
  DB_SRC="$TMP_DIR/runtime/market_heartbeat.sqlite"
fi

if [[ "$DAILY_STATE" != "skip" && -n "$DAILY_STATE" && -f "$DAILY_STATE" ]]; then
  STATE_SRC="$DAILY_STATE"
elif [[ -f "$TMP_DIR/runtime/heartbeat-state.json" ]]; then
  STATE_SRC="$TMP_DIR/runtime/heartbeat-state.json"
fi

if [[ -n "$DB_SRC" ]]; then
  copy_file "$DB_SRC" "$WORKSPACE/data/market_heartbeat.sqlite"
else
  log "No DB snapshot source found; skipped DB restore"
fi

if [[ -n "$STATE_SRC" ]]; then
  copy_file "$STATE_SRC" "$WORKSPACE/memory/heartbeat-state.json"
else
  log "No heartbeat state source found; skipped state restore"
fi

log "Restore complete"
log "Weekly source: $WEEKLY_ARCHIVE"
[[ -n "$DB_SRC" ]] && log "DB source: $DB_SRC"
[[ -n "$STATE_SRC" ]] && log "State source: $STATE_SRC"
