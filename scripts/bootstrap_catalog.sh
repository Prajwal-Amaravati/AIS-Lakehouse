#!/bin/sh
# Idempotent bootstrap for Lakekeeper: initialize the server (once) and create
# the S3-backed warehouse that Spark/Trino will use. Safe to re-run.
set -eu

LK="http://lakekeeper:8181"
MGMT="$LK/management/v1"

echo ">> waiting for lakekeeper management API..."
until curl -sf "$LK/health" >/dev/null 2>&1; do sleep 2; done

# 1) Bootstrap the server (no-op if already bootstrapped -> ignore failure)
echo ">> bootstrapping server (ok if already done)"
curl -s -X POST "$MGMT/bootstrap" \
  -H 'Content-Type: application/json' \
  -d '{"accept-terms-of-use": true}' >/dev/null 2>&1 || true

# 2) Create the warehouse pointing at MinIO (skip if it already exists)
if curl -sf "$MGMT/warehouse" 2>/dev/null | grep -q "\"$WAREHOUSE_NAME\""; then
  echo ">> warehouse '$WAREHOUSE_NAME' already exists — nothing to do"
  exit 0
fi

echo ">> creating warehouse '$WAREHOUSE_NAME'"
curl -s -X POST "$MGMT/warehouse" \
  -H 'Content-Type: application/json' \
  -d "{
    \"warehouse-name\": \"$WAREHOUSE_NAME\",
    \"storage-profile\": {
      \"type\": \"s3\",
      \"bucket\": \"$S3_BUCKET\",
      \"key-prefix\": \"$WAREHOUSE_NAME\",
      \"endpoint\": \"http://minio:9000\",
      \"region\": \"$AWS_REGION\",
      \"path-style-access\": true,
      \"flavor\": \"minio\",
      \"sts-enabled\": false
    },
    \"storage-credential\": {
      \"type\": \"s3\",
      \"credential-type\": \"access-key\",
      \"aws-access-key-id\": \"$MINIO_ROOT_USER\",
      \"aws-secret-access-key\": \"$MINIO_ROOT_PASSWORD\"
    }
  }"
echo ""
echo ">> warehouse '$WAREHOUSE_NAME' created"
