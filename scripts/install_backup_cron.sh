#!/usr/bin/env bash
set -euo pipefail

WORKSPACE="/Users/chadthompsonsmith/.openclaw/workspace"
BACKUP_SCRIPT="$WORKSPACE/scripts/backup_retention.sh"
LOG_DIR="/Users/chadthompsonsmith/OneDrive/OpenClawBackup/meta"
LAUNCH_AGENTS_DIR="$HOME/Library/LaunchAgents"
mkdir -p "$LOG_DIR" "$LAUNCH_AGENTS_DIR"

DAILY_PLIST="$LAUNCH_AGENTS_DIR/com.openclaw.backup.daily.plist"
WEEKLY_PLIST="$LAUNCH_AGENTS_DIR/com.openclaw.backup.weekly.plist"

cat > "$DAILY_PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.openclaw.backup.daily</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/bash</string>
    <string>$BACKUP_SCRIPT</string>
    <string>daily</string>
  </array>
  <key>StartCalendarInterval</key>
  <dict>
    <key>Hour</key><integer>16</integer>
    <key>Minute</key><integer>5</integer>
  </dict>
  <key>StandardOutPath</key><string>$LOG_DIR/backup-daily.log</string>
  <key>StandardErrorPath</key><string>$LOG_DIR/backup-daily.log</string>
  <key>RunAtLoad</key><false/>
</dict>
</plist>
EOF

cat > "$WEEKLY_PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.openclaw.backup.weekly</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/bash</string>
    <string>$BACKUP_SCRIPT</string>
    <string>weekly</string>
  </array>
  <key>StartCalendarInterval</key>
  <dict>
    <key>Weekday</key><integer>1</integer>
    <key>Hour</key><integer>16</integer>
    <key>Minute</key><integer>20</integer>
  </dict>
  <key>StandardOutPath</key><string>$LOG_DIR/backup-weekly.log</string>
  <key>StandardErrorPath</key><string>$LOG_DIR/backup-weekly.log</string>
  <key>RunAtLoad</key><false/>
</dict>
</plist>
EOF

launchctl unload "$DAILY_PLIST" >/dev/null 2>&1 || true
launchctl unload "$WEEKLY_PLIST" >/dev/null 2>&1 || true
launchctl load "$DAILY_PLIST"
launchctl load "$WEEKLY_PLIST"

echo "Installed launchd schedules (daily + weekly)."
