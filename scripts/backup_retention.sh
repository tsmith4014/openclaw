#!/usr/bin/env bash
set -euo pipefail

MODE="${1:-daily}"

WORKSPACE="/Users/chadthompsonsmith/.openclaw/workspace"
SRC_DB="$WORKSPACE/data/market_heartbeat.sqlite"
SRC_STATE="$WORKSPACE/memory/heartbeat-state.json"
ONEDRIVE_BASE="/Users/chadthompsonsmith/OneDrive/OpenClawBackup"

DAILY_DIR="$ONEDRIVE_BASE/daily"
WEEKLY_DIR="$ONEDRIVE_BASE/weekly"
META_DIR="$ONEDRIVE_BASE/meta"
TMP_DIR="$ONEDRIVE_BASE/tmp"

KEEP_DAILY=14
KEEP_WEEKLY=8
KEEP_MONTHLY=6

mkdir -p "$DAILY_DIR" "$WEEKLY_DIR" "$META_DIR" "$TMP_DIR"

timestamp="$(date +"%Y%m%d-%H%M%S")"
month_tag="$(date +"%Y-%m")"

log() { echo "[$(date +"%F %T")] $*"; }

backup_db() {
  local out="$1"
  if [[ -f "$SRC_DB" ]]; then
    if command -v sqlite3 >/dev/null 2>&1; then
      sqlite3 "$SRC_DB" ".timeout 5000" ".backup '$out'" || cp -f "$SRC_DB" "$out"
    else
      cp -f "$SRC_DB" "$out"
    fi
  else
    log "DB not found: $SRC_DB"
  fi
}

prune_by_pattern_keep_n() {
  local dir="$1"
  local pattern="$2"
  local keep="$3"
  local files=()
  while IFS= read -r line; do
    files+=("$line")
  done < <(find "$dir" -maxdepth 1 -type f -name "$pattern" -print | sort)

  local count="${#files[@]}"
  if (( count > keep )); then
    local remove_count=$((count - keep))
    local i
    for ((i=0; i<remove_count; i++)); do
      rm -f "${files[$i]}"
    done
  fi
}

create_manifest() {
  local mode="$1"
  local manifest="$META_DIR/last_${mode}_manifest.json"
  cat > "$manifest" <<EOF
{
  "mode": "$mode",
  "timestamp": "$timestamp",
  "workspace": "$WORKSPACE",
  "db_exists": $( [[ -f "$SRC_DB" ]] && echo true || echo false ),
  "state_exists": $( [[ -f "$SRC_STATE" ]] && echo true || echo false )
}
EOF
}

run_daily() {
  local db_out="$DAILY_DIR/market_heartbeat-$timestamp.sqlite"
  local state_out="$DAILY_DIR/heartbeat-state-$timestamp.json"

  backup_db "$db_out"

  if [[ -f "$SRC_STATE" ]]; then
    cp -f "$SRC_STATE" "$state_out"
  fi

  prune_by_pattern_keep_n "$DAILY_DIR" "market_heartbeat-*.sqlite" "$KEEP_DAILY"
  prune_by_pattern_keep_n "$DAILY_DIR" "heartbeat-state-*.json" "$KEEP_DAILY"

  create_manifest "daily"
  log "Daily backup complete"
}

run_weekly() {
  local staging="$TMP_DIR/weekly-$timestamp"
  local archive="$WEEKLY_DIR/workspace-weekly-$timestamp.tar.gz"
  mkdir -p "$staging/workspace"

  # Copy high-value config/code files
  rsync -a --delete \
    --include='AGENTS.md' \
    --include='HEARTBEAT.md' \
    --include='IDENTITY.md' \
    --include='SOUL.md' \
    --include='TOOLS.md' \
    --include='USER.md' \
    --include='.gitignore' \
    --include='FIN_MONITOR_PLAN.md' \
    --include='scripts/***' \
    --include='memory/' \
    --include='memory/*.md' \
    --exclude='*' \
    "$WORKSPACE/" "$staging/workspace/"

  # Add current DB snapshot + runtime state separately
  mkdir -p "$staging/runtime"
  backup_db "$staging/runtime/market_heartbeat.sqlite"
  [[ -f "$SRC_STATE" ]] && cp -f "$SRC_STATE" "$staging/runtime/heartbeat-state.json" || true

  tar -czf "$archive" -C "$staging" .
  rm -rf "$staging"

  # Retention: weekly archives + monthly baseline
  prune_by_pattern_keep_n "$WEEKLY_DIR" "workspace-weekly-*.tar.gz" "$KEEP_WEEKLY"

  local monthly_copy="$WEEKLY_DIR/workspace-monthly-$month_tag.tar.gz"
  cp -f "$archive" "$monthly_copy"
  prune_by_pattern_keep_n "$WEEKLY_DIR" "workspace-monthly-*.tar.gz" "$KEEP_MONTHLY"

  create_manifest "weekly"
  log "Weekly backup complete"
}

case "$MODE" in
  daily) run_daily ;;
  weekly) run_weekly ;;
  *)
    echo "Usage: $0 [daily|weekly]" >&2
    exit 1
    ;;
esac
