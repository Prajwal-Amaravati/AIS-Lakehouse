"""Idempotently create the Superset dataset + deck.gl scatter map over the AIS
geometry view. Run once (after scripts/create_geo_view.sh) to get a ready map:

    docker compose exec superset python /setup_map.py
"""
import json
import os
import requests

B = os.environ.get("SUPERSET_URL", "http://localhost:8088")
USER = os.environ.get("SUPERSET_ADMIN_USER", "admin")
PW = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
DB_NAME = "Trino (AIS)"
TABLE = "positions_geo"
CHART = "AIS Vessel Positions (map)"

s = requests.Session()
tok = s.post(f"{B}/api/v1/security/login",
             json={"username": USER, "password": PW,
                   "provider": "db", "refresh": True}).json()["access_token"]
s.headers.update({"Authorization": f"Bearer {tok}"})
csrf = s.get(f"{B}/api/v1/security/csrf_token/").json()["result"]
s.headers.update({"X-CSRFToken": csrf, "Referer": B})

dbid = next(d["id"] for d in s.get(f"{B}/api/v1/database/").json()["result"]
            if d["database_name"] == DB_NAME)

# Dataset on the geometry view
ds = {d["table_name"]: d["id"] for d in s.get(f"{B}/api/v1/dataset/").json()["result"]}
if TABLE not in ds:
    r = s.post(f"{B}/api/v1/dataset/",
               json={"database": dbid, "schema": "marine", "table_name": TABLE})
    dsid = r.json()["id"]
    print(f"created dataset {TABLE} (id={dsid})")
else:
    dsid = ds[TABLE]
    print(f"dataset {TABLE} exists (id={dsid})")

# Base-map style: MapTiler style-JSON (embeds its own key) if provided, else Mapbox.
mk = os.environ.get("MAPTILER_KEY", "")
map_style = (f"https://api.maptiler.com/maps/streets-v2/style.json?key={mk}"
             if mk else "mapbox://styles/mapbox/light-v9")

# deck.gl scatter map
params = {
    "viz_type": "deck_scatter",
    "datasource": f"{dsid}__table",
    "spatial": {"type": "latlong", "lonCol": "longitude", "latCol": "latitude"},
    "row_limit": 100000, "time_range": "No filter", "adhoc_filters": [],
    "point_radius_fixed": {"type": "fix", "value": 8000},
    "point_unit": "square_m", "min_radius": 2, "max_radius": 250, "multiplier": 1,
    "color_picker": {"r": 0, "g": 122, "b": 135, "a": 0.9},
    "mapbox_style": map_style,
    "viewport": {"longitude": -95.0, "latitude": 34.0, "zoom": 3.2,
                 "pitch": 0, "bearing": 0},
    "autozoom": True,
    "js_columns": ["vessel_name", "sog", "transceiver"],
}
charts = {c["slice_name"]: c["id"] for c in s.get(f"{B}/api/v1/chart/").json()["result"]}
if CHART in charts:
    cid = charts[CHART]
    s.put(f"{B}/api/v1/chart/{cid}", json={"params": json.dumps(params)})
    print(f"chart exists (id={cid}) — refreshed map style")
else:
    r = s.post(f"{B}/api/v1/chart/", json={
        "slice_name": CHART, "viz_type": "deck_scatter",
        "datasource_id": dsid, "datasource_type": "table",
        "params": json.dumps(params)})
    cid = r.json()["id"]
    print(f"created chart (id={cid})")
print(f"basemap: {'MapTiler' if mk else 'Mapbox (set MAPTILER_KEY for MapTiler)'}")

print(f"open the map:  {B}/explore/?slice_id={cid}")
