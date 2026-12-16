#!/usr/bin/env bash
# Build the Rust podcast plugin and copy the binary into plugins/podcast/bin.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

cargo build --release --offline -p podcast

case "$(uname -s)" in
  Darwin)
    mkdir -p plugins/podcast/bin
    cp target/release/podcast "plugins/podcast/bin/podcast-macos-$(uname -m | sed 's/arm64/aarch64/')"
    chmod +x plugins/podcast/bin/podcast-macos-*
    ;;
  MINGW*|MSYS*|CYGWIN*)
    mkdir -p plugins/podcast/bin
    cp target/release/podcast.exe plugins/podcast/bin/podcast.exe
    ;;
  *)
    mkdir -p plugins/podcast/bin
    cp target/release/podcast plugins/podcast/bin/podcast
    chmod +x plugins/podcast/bin/podcast
    ;;
esac

echo "Built and copied into plugins/podcast/bin."
