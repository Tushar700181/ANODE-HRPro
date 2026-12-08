#!/usr/bin/env bash
# Downloads the Hadoop 3.4.1 binary release next to the Dockerfile (about 1 GB).
# Run once before `docker compose build`. Safe to re-run: skips if present.
set -euo pipefail
cd "$(dirname "$0")"
FILE=hadoop-3.4.1.tar.gz
if [ -s "$FILE" ]; then echo "$FILE already present"; exit 0; fi
URL="https://archive.apache.org/dist/hadoop/common/hadoop-3.4.1/$FILE"
echo "Downloading $URL"
curl -fL --retry 3 -o "$FILE.part" "$URL"
mv "$FILE.part" "$FILE"
