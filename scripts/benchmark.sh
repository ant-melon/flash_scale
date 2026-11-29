#!/usr/bin/env bash
set -euo pipefail

URL="${1:-http://127.0.0.1:8080/api/seckill}"
RATE="${2:-200}"
DURATION="${3:-30s}"

echo "target: $URL"
echo "rate:   $RATE req/s"
echo "time:   $DURATION"

if command -v hey >/dev/null 2>&1; then
  BODY_DIR="$(mktemp -d)"
  trap 'rm -rf "$BODY_DIR"' EXIT
  for i in $(seq 1 1000); do
    printf '{"activity_id":"sku-1001","user_id":"u-%d","quantity":1}\n' "$i" >> "$BODY_DIR/bodies.txt"
  done
  hey -z "$DURATION" -q "$RATE" -m POST \
    -H 'Content-Type: application/json' \
    -D "$BODY_DIR/bodies.txt" "$URL"
elif command -v wrk >/dev/null 2>&1; then
  SCRIPT="$(mktemp)"
  trap 'rm -f "$SCRIPT"' EXIT
  cat >"$SCRIPT" <<'LUA'
wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"
wrk.body = '{"activity_id":"sku-1001","user_id":"u-1","quantity":1}'
LUA
  wrk -t4 -c200 -d"$DURATION" -s "$SCRIPT" "$URL"
else
  echo "install hey first: go install github.com/rakyll/hey@latest" >&2
  exit 1
fi
