#!/usr/bin/env bash
set -euo pipefail

STORE="${1}"
SNAPSHOT_ID="${2}"
MOUNTPOINT="${3:-local-mount}"

BASE_DIR=".$(basename "$MOUNTPOINT")-protostore-overlay"
LOWER_DIR="$BASE_DIR/lower"
UPPER_DIR="$BASE_DIR/upper"
WORK_DIR="$BASE_DIR/work"

RUN_UID="$(id -u)"
RUN_GID="$(id -g)"

PROTOSTORE_PID=""
CLEANING_UP=0

is_mounted() {
  mountpoint -q "$1"
}

wait_for_mount() {
  local target="$1"
  local timeout_seconds="${2:-30}"

  for _ in $(seq 1 "$timeout_seconds"); do
    if is_mounted "$target"; then
      return 0
    fi
    sleep 1
  done

  return 1
}

unmount_fuse() {
  local target="$1"

  fusermount3 -u "$target" 2>/dev/null \
    || fusermount -u "$target" 2>/dev/null \
    || umount "$target" 2>/dev/null \
    || true
}

cleanup() {
  local exit_code=$?

  if [[ "$CLEANING_UP" -eq 1 ]]; then
    exit "$exit_code"
  fi
  CLEANING_UP=1

  echo
  echo "Cleaning up..."

  if is_mounted "$MOUNTPOINT"; then
    echo "Unmounting writable overlay at $MOUNTPOINT..."
    unmount_fuse "$MOUNTPOINT"
  fi

  if is_mounted "$LOWER_DIR"; then
    echo "Unmounting Protostore lower layer at $LOWER_DIR..."
    unmount_fuse "$LOWER_DIR"
  fi

  if [[ -n "$PROTOSTORE_PID" ]] && kill -0 "$PROTOSTORE_PID" 2>/dev/null; then
    echo "Stopping Protostore mount process..."
    kill "$PROTOSTORE_PID" 2>/dev/null || true
    wait "$PROTOSTORE_PID" 2>/dev/null || true
  fi

  if [[ -d "$BASE_DIR" ]]; then
    echo "Removing temporary overlay backing directory at $BASE_DIR..."
    rm -rf -- "$BASE_DIR"
  fi

  echo "Done."
  exit "$exit_code"
}

handle_signal() {
  local signal="$1"

  echo
  echo "Received $signal, shutting down..."

  if [[ -n "$PROTOSTORE_PID" ]] && kill -0 "$PROTOSTORE_PID" 2>/dev/null; then
    kill "-$signal" "$PROTOSTORE_PID" 2>/dev/null || true
  fi

  exit 128
}

trap cleanup EXIT
trap 'handle_signal INT' INT
trap 'handle_signal TERM' TERM

if ! command -v fuse-overlayfs >/dev/null 2>&1; then
  echo "Error: fuse-overlayfs is required for userspace writable overlay."
  echo "Install it with your package manager, for example:"
  echo "  sudo apt install fuse-overlayfs"
  echo "  sudo dnf install fuse-overlayfs"
  exit 1
fi

mkdir -p "$LOWER_DIR" "$UPPER_DIR" "$WORK_DIR" "$MOUNTPOINT"

echo "Starting Protostore mount at $LOWER_DIR..."
cargo run --bin protostore -- mount \
  --store "$STORE" \
  "$SNAPSHOT_ID" \
  "$LOWER_DIR" &
PROTOSTORE_PID="$!"

echo "Waiting for Protostore mount..."
if ! wait_for_mount "$LOWER_DIR" 30; then
  echo "Error: Protostore mount did not become ready within 30 seconds."
  exit 1
fi

echo "Starting userspace writable overlay at $MOUNTPOINT..."
fuse-overlayfs \
  -o "lowerdir=$(realpath "$LOWER_DIR")" \
  -o "upperdir=$(realpath "$UPPER_DIR")" \
  -o "workdir=$(realpath "$WORK_DIR")" \
  -o "squash_to_uid=$RUN_UID" \
  -o "squash_to_gid=$RUN_GID" \
  "$MOUNTPOINT"

echo "Waiting for writable overlay..."
if ! wait_for_mount "$MOUNTPOINT" 30; then
  echo "Error: fuse-overlayfs mount did not become ready within 30 seconds."
  exit 1
fi

echo
echo "Writable userspace overlay mounted at: $MOUNTPOINT"
echo "Read-only lower layer:               $LOWER_DIR"
echo "Temporary writes stored in:          $UPPER_DIR"
echo "Overlay ownership squashed to:        $RUN_UID:$RUN_GID"
echo "Press Ctrl-C to stop, unmount, and delete temporary state."
echo

while true; do
  if ! is_mounted "$LOWER_DIR"; then
    echo "Protostore lower mount disappeared."
    exit 0
  fi

  if ! is_mounted "$MOUNTPOINT"; then
    echo "Writable overlay mount disappeared."
    exit 0
  fi

  if [[ -n "$PROTOSTORE_PID" ]] && ! kill -0 "$PROTOSTORE_PID" 2>/dev/null; then
    echo "Protostore mount process exited."
    exit 0
  fi

  sleep 1
done
