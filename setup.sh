#!/usr/bin/env bash
# First-time setup for Spark Media (stdlib Python 3.10+ + ffmpeg).
set -euo pipefail
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ ! -f "$REPO_DIR/config.json" ]]; then
  cp "$REPO_DIR/config.example.json" "$REPO_DIR/config.json"
  echo "Created config.json from config.example.json"
fi
mkdir -p "${SPARK_MEDIA_LIBRARY:-$HOME/media-library}"
if ! command -v ffmpeg >/dev/null 2>&1; then
  echo "Note: install ffmpeg for automatic video/audio thumbnails and metadata."
fi
echo "Ready! Start the gallery with:"
echo "  python3 $REPO_DIR/spark_media.py serve --host 127.0.0.1 --port 8120"
