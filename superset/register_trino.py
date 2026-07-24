"""Idempotently register the Trino database in Superset via its REST API.
Runs as a one-shot after Superset is healthy, so a fresh `docker compose up`
comes with the "Trino (AIS)" connection ready in SQL Lab."""
import os
import sys
import time
import requests

BASE = os.environ.get("SUPERSET_URL", "http://superset:8088")
USER = os.environ.get("SUPERSET_ADMIN_USER", "admin")
PW = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
DB_NAME = "Trino (AIS)"
DB_URI = "trino://admin@trino:8080/iceberg"

s = requests.Session()

# Wait for Superset to be reachable.
for _ in range(60):
    try:
        if s.get(f"{BASE}/health", timeout=3).status_code == 200:
            break
    except requests.RequestException:
        pass
    time.sleep(3)
else:
    sys.exit("superset not reachable")

# Login (JWT) + CSRF (cookie session).
tok = s.post(f"{BASE}/api/v1/security/login",
             json={"username": USER, "password": PW,
                   "provider": "db", "refresh": True}).json()["access_token"]
s.headers.update({"Authorization": f"Bearer {tok}"})
csrf = s.get(f"{BASE}/api/v1/security/csrf_token/").json()["result"]
s.headers.update({"X-CSRFToken": csrf, "Referer": BASE})

# Already registered? -> ensure allow_dml is on, then done.
existing = s.get(f"{BASE}/api/v1/database/").json().get("result", [])
match = next((d for d in existing if d.get("database_name") == DB_NAME), None)
if match:
    s.put(f"{BASE}/api/v1/database/{match['id']}", json={"allow_dml": True})
    print(f">> '{DB_NAME}' already registered (ensured allow_dml=true)")
    sys.exit(0)

r = s.post(f"{BASE}/api/v1/database/", json={
    "database_name": DB_NAME,
    "sqlalchemy_uri": DB_URI,
    "expose_in_sqllab": True,
    # Athena-like: permit CTAS/INSERT and avoid the read-only parser gate
    # (Issue 1022) that blocks queries it can't parse as strictly read-only.
    "allow_dml": True,
})
if r.status_code in (200, 201):
    print(f">> registered '{DB_NAME}' (id={r.json().get('id')})")
else:
    sys.exit(f"failed to register: {r.status_code} {r.text[:300]}")
