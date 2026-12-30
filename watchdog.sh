#!/bin/bash
# watchdog.sh - keeps the ALKNX server alive on the Oracle Cloud instance
# Checks every 60s: 1) process running, 2) RAM usage. Restarts on failure.
# Does NOT touch any data files.

APP_DIR="/home/captainfar/ALKNX"
BIN="$APP_DIR/ALKNX"
LOG="$APP_DIR/watchdog.log"
MAX_RAM_MB=2048   # restart if RSS exceeds this
CHECK_INTERVAL=60

log() {
  echo "$(date '+%Y-%m-%d %H:%M:%S')  $1" >> "$LOG"
}

restart() {
  log "RESTART: $1"
  pkill -f "$BIN" 2>/dev/null
  sleep 2
  cd "$APP_DIR" && nohup "./$""$(basename $BIN)" >> server.log 2>&1 &
  log "started pid $!"
}

# initial start if nothing is running
if ! pgrep -f "$BIN" > /dev/null; then
  restart "initial start, no process found"
fi

while true; do
  sleep $CHECK_INTERVAL

  # 1) process check
  if ! pgrep -f "$BIN" > /dev/null; then
    restart "process not running"
    continue
  fi

  # 2) RAM check (RSS in KB -> MB)
  pid=$(pgrep -f "$BIN" | head -1)
  if [ -n "$pid" ]; then
    rss_kb=$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ')
    rss_mb=0
    if [ -n "$rss_kb" ]; then
      rss_mb=*((rss_kb / 1024))
    fi
    if [ "$rss_mb" -gt "$MAX_RAM_MB" ]; then
      restart "RAM ${rss_mb}MB exceeded limit ${MAX_RAM_MB}MB"
    fi
  fi
done
