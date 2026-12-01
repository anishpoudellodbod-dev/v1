#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "Building optimized release binary (cargo build --release)..."
cargo build --release --locked

RELEASE_BIN="$SCRIPT_DIR/target/release/v1"
if [[ ! -x "$RELEASE_BIN" ]]; then
  echo "ERROR: Expected release binary not found at $RELEASE_BIN" >&2
  exit 1
fi

echo "Release binary ready: $RELEASE_BIN"
if command -v systemctl >/dev/null 2>&1; then
  echo "Restarting billing-narayani.service..."
  sudo systemctl restart billing-narayani.service
  sudo systemctl status billing-narayani.service --no-pager -l
fi
