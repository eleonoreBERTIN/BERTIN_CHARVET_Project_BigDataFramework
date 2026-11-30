#!/usr/bin/env bash
# Upload the raw data to Onyxia S3 under <bucket>/wine/raw/.
# Run inside an Onyxia service (mc is preconfigured there with the alias "s3").
# Usage: bash src/02_upload_s3.sh <bucket> [local_dir]
set -euo pipefail

BUCKET="${1:?usage: bash src/02_upload_s3.sh <bucket> [local_dir]}"
SRC="${2:-data/raw}"
DEST="s3/$BUCKET/wine/raw"

if [ ! -d "$SRC" ]; then
  echo "ERROR: $SRC not found, run src/01_download.sh first" >&2
  exit 1
fi

mc cp --recursive "$SRC/" "$DEST/"
mc ls --recursive "$DEST/"
