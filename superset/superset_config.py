import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Superset's own metadata (dashboards, saved queries) — small, local SQLite.
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"

# SQL Lab niceties (Athena-like workbench behavior)
SQLLAB_CTAS_NO_LIMIT = True
FEATURE_FLAGS = {"ENABLE_TEMPLATE_PROCESSING": True}

# Plain HTTP on a trusted local network
TALISMAN_ENABLED = False

# Base-map tiles for deck.gl maps. Free token: https://account.mapbox.com
# Without it, points still plot but the map background is blank.
MAPBOX_API_KEY = os.environ.get("MAPBOX_API_KEY", "")
