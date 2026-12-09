#!/usr/bin/env bash
# Put the 4 raw datasets in data/raw/ (3 downloaded from Kaggle, 1 copied from src/data_mirror/) and check the 1-5 MB size rule.
# Usage: bash src/01_download.sh [output_dir]   (no Kaggle account needed)
set -euo pipefail

OUT="${1:-data/raw}"
HERE="$(cd "$(dirname "$0")" && pwd)"
DATASETS=(
  "fredericqiu/vivinoallwineexportfrance"
  "joshuakalobbowles/vivino-wine-data-top-10-countries-exchina"
  "zhenyulin/whitewinepricerating"
)

mkdir -p "$OUT"
# mrbridge/consumer-vs-critic-wine-searcher-2026 was removed from Kaggle after 2026-11-27 (HTTP 403).
# Copy downloaded on 2026-11-27, redistributed under its CC BY-SA 4.0 license.
cp -R "$HERE/data_mirror/consumer-vs-critic-wine-searcher-2026" "$OUT/"

for ref in "${DATASETS[@]}"; do
  name="$(basename "$ref")"
  echo "Downloading $ref"
  curl -fsSL -o "$OUT/$name.zip" "https://www.kaggle.com/api/v1/datasets/download/$ref"
  mkdir -p "$OUT/$name"
  unzip -o -q "$OUT/$name.zip" -d "$OUT/$name"
  rm "$OUT/$name.zip"
done

# Project rule: total raw data must be between 1 MB and 5 MB.
total=$(find "$OUT" -type f -name '*.csv' -exec cat {} + | wc -c | tr -d ' ')
echo "Total raw CSV size: $total bytes"
if (( total < 1000000 || total > 5000000 )); then
  echo "ERROR: raw data size out of the 1-5 MB range" >&2
  exit 1
fi
find "$OUT" -type f -name '*.csv'
