#!/usr/bin/env bash
# Create/replace the geometry view over the AIS table. Run after create_table.py
# (and after some data exists). The view exposes a WKT point built from lon/lat
# via Trino's geospatial functions; it's what the Superset map reads.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose exec -T trino trino --execute "
CREATE OR REPLACE VIEW iceberg.marine.positions_geo AS
SELECT
  mmsi, base_date_time, vessel_name, imo, call_sign,
  vessel_type, status, sog, cog, heading, length, width, draft, cargo, transceiver,
  longitude, latitude,
  ST_AsText(ST_Point(longitude, latitude)) AS geom_wkt
FROM iceberg.marine.positions
WHERE longitude IS NOT NULL AND latitude IS NOT NULL;
"
echo "view iceberg.marine.positions_geo ready"
