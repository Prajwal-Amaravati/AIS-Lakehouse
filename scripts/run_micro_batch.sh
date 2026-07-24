#!/usr/bin/env bash
# Live-feed micro-batch runner — point cron at this (e.g. every 5-15 min).
#
#   */10 * * * * cd /path/to/AIS && ./scripts/run_micro_batch.sh >> logs/micro.log 2>&1
#
# Pattern: claim a batch by moving incoming/*.csv into processing/<id>/, run the
# Spark MERGE, then archive on success (or return the batch to incoming on
# failure). Runs as the host user, so no container-permission issues. MERGE makes
# reprocessing safe even if a batch is retried.
set -euo pipefail
cd "$(dirname "$0")/.."

INCOMING=data/incoming
PROCESSING=data/processing
ARCHIVE=data/archive
mkdir -p "$INCOMING" "$PROCESSING" "$ARCHIVE"

# Nothing to do?
shopt -s nullglob
files=("$INCOMING"/*.csv)
[ ${#files[@]} -eq 0 ] && { echo "$(date -u +%FT%TZ) no new files"; exit 0; }

# Claim this batch.
batch="batch_$(date -u +%Y%m%dT%H%M%SZ)_$$"
mkdir -p "$PROCESSING/$batch"
mv "${files[@]}" "$PROCESSING/$batch/"
echo "$(date -u +%FT%TZ) claimed ${#files[@]} file(s) as $batch"

# Run the MERGE. On failure, return files to incoming for the next run.
if docker compose exec -T spark \
     /opt/spark/bin/spark-submit "/opt/jobs/micro_batch.py" "/opt/data/processing/$batch"; then
  mv "$PROCESSING/$batch" "$ARCHIVE/$batch"
  echo "$(date -u +%FT%TZ) committed + archived $batch"
else
  echo "$(date -u +%FT%TZ) FAILED $batch — returning files to incoming" >&2
  mv "$PROCESSING/$batch"/*.csv "$INCOMING"/ 2>/dev/null || true
  rmdir "$PROCESSING/$batch" 2>/dev/null || true
  exit 1
fi
