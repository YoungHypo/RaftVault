#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT_DIR"

echo "Starting coordinator on 127.0.0.1:50051"
NODE_ROLE=coordinator NODE_ID=1 DC_ID=1 PORT=50051 cargo run -p coordinator &
COORD_PID=$!

echo "Starting shard on 127.0.0.1:50061"
NODE_ROLE=shard NODE_ID=11 DC_ID=1 PORT=50061 cargo run -p shard &
SHARD_PID=$!

cleanup() {
  echo "Stopping services..."
  kill "$COORD_PID" "$SHARD_PID" 2>/dev/null || true
}

trap cleanup EXIT INT TERM
wait
