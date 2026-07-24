#!/bin/sh
# One-shot Superset bootstrap: metadata DB migrations, admin user, roles/perms.
set -e
superset db upgrade
superset fab create-admin \
  --username  "${SUPERSET_ADMIN_USER:-admin}" \
  --firstname Admin --lastname User \
  --email     admin@ais.local \
  --password  "${SUPERSET_ADMIN_PASSWORD:-admin}" || true
superset init
echo ">> superset init complete"
