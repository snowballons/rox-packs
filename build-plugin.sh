#!/usr/bin/env bash
# Build one Rust plugin and copy the binary into plugins/<name>/bin.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

NAME="${1:-podcast}"
case "$NAME" in
  podcast|http-playlists) ;;
  *)
    echo "Unknown plugin: $NAME (use podcast or http-playlists)" >&2
    exit 1
    ;;
esac

cargo build --release --offline -p "$NAME"

case "$(uname -s)" in
  Darwin)
    mkdir -p "plugins/$NAME/bin"
    cp "target/release/$NAME" "plugins/$NAME/bin/$NAME-macos-$(uname -m | sed 's/arm64/aarch64/')"
    chmod +x plugins/"$NAME"/bin/"$NAME"-macos-*
    ;;
  MINGW*|MSYS*|CYGWIN*)
    mkdir -p "plugins/$NAME/bin"
    cp "target/release/$NAME.exe" "plugins/$NAME/bin/$NAME.exe"
    ;;
  *)
    mkdir -p "plugins/$NAME/bin"
    cp "target/release/$NAME" "plugins/$NAME/bin/$NAME"
    chmod +x "plugins/$NAME/bin/$NAME"
    ;;
esac

echo "Built and copied into plugins/$NAME/bin."
