#!/usr/bin/env bash
# Convenience wrapper: run a Spark job inside the running `spark` container.
#   ./scripts/submit.sh create_table.py
#   ./scripts/submit.sh backfill.py '/opt/data/raw/*.csv'
#   ./scripts/submit.sh maintenance.py
# (for the live feed use ./scripts/run_micro_batch.sh, not this wrapper)
set -euo pipefail
JOB="${1:?usage: submit.sh <job.py> [args...]}"
shift || true
docker compose exec -T spark \
  /opt/spark/bin/spark-submit "/opt/jobs/${JOB}" "$@"
