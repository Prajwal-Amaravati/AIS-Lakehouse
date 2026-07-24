# AIS Lakehouse

Self-hosted Iceberg lakehouse for AIS vessel-position data. Handles a one-time
**~20 TB historical backfill** and a **continuous live feed** into the *same*
Iceberg table, with concurrent-commit safety and no duplicates.

## System design

```
 INGEST                          CATALOG + STORAGE                    QUERY + VIEW
 ─────────────────────────       ────────────────────────────        ────────────────────────

 Historical CSV (~20 TB)                                              ┌──────────────────────┐
   data/raw/**.csv                ┌───────────────────────┐          │  Superset  :8088     │
        │                         │  Lakekeeper  :8181    │          │  ┌─────────────────┐ │
        ▼  spark-submit           │  (Iceberg REST catalog)│◀────────┤  │ SQL Lab (Athena)│ │
 ┌──────────────┐  overwrite      │  = atomic commits     │  REST    │  ├─────────────────┤ │
 │ Spark :4040  │─Partitions──▶   └───────────┬───────────┘          │  │ deck.gl map     │ │
 │ backfill.py  │                             │ pointer              │  │ (MapTiler tiles)│ │
 └──────────────┘                             ▼                      │  └─────────────────┘ │
        ▲                          ┌───────────────────────┐         └──────────┬───────────┘
 Live CSV feed                     │  Postgres (catalog-db)│                    │ SQLAlchemy
   data/incoming/                  │  ~KB commit pointer   │                    ▼
        │                          └───────────────────────┘         ┌──────────────────────┐
        ▼  run_micro_batch.sh                                        │  Trino  :8080        │
 ┌──────────────┐  MERGE          ┌───────────────────────────────┐ │  (SQL engine =       │
 │ Spark        │─(exactly─────▶  │  MinIO (S3)  :9000 / :9003    │ │   what Athena runs)  │
 │ micro_batch  │   once)         │  ───────────────────────────  │◀┤  ST_Point() geometry │
 └──────────────┘                 │  Parquet DATA files (zstd)    │ └──────────────────────┘
        ▲                         │  Iceberg METADATA (json/avro) │          ▲
 Nightly cron                     │  s3://warehouse/ais/...        │          │ Python / JDBC / HTTP
 ┌──────────────┐  compact +      │    data/base_date_time_day=…/ │          │
 │ maintenance  │─expire──────▶   └───────────────────────────────┘   external apps
 └──────────────┘                                                     (FastAPI, BI, curl)
```

### Components

| Service | Role | Port |
|---------|------|------|
| **minio** | S3 object store — the Parquet data + Iceberg metadata files | 9000 API, 9003 console |
| **catalog-db** (Postgres) | Holds only the tiny Iceberg *commit pointer* (not your data) | — |
| **lakekeeper** | Iceberg REST catalog → **atomic, concurrent-safe commits** | 8181 |
| **spark** | Backfill + micro-batch ingest + maintenance | 4040 (UI while running) |
| **trino** | SQL engine + geometry functions (the same engine AWS Athena runs on) | 8080 |
| **superset** | Athena-like SQL console (SQL Lab) + deck.gl map | 8088 |

One-shot init containers: `minio-init` (bucket), `lakekeeper-migrate` / `-bootstrap`
(warehouse), `superset-init` (metadata + admin), `superset-register` (Trino connection).

### The three layers (mental model)

```
Layer 3  CATALOG    Postgres  → "current version = metadata #42"     ~KB
Layer 2  METADATA   MinIO     → v42.json, manifest-list, manifests   ~MB
Layer 1  DATA       MinIO     → part-*.parquet (zstd, 512 MB)        your 20 TB
```

Your data is 100% Parquet on MinIO. Postgres stores a ~1 KB bookmark per table
("which metadata version is current") — *not* a copy of your data.

### Data flows

- **Backfill (one-time ~20 TB):** `data/raw/**` → `backfill.py` →
  `overwritePartitions()` → one atomic commit per day-batch (idempotent, retry-safe).
- **Live feed (continuous):** `data/incoming/` → `run_micro_batch.sh` (host:
  claim → archive) → `micro_batch.py` `MERGE` on `(mmsi, base_date_time)` →
  exactly-once, current-day partitions only → never collides with the backfill.
- **Maintenance (nightly):** `maintenance.py` → `rewrite_data_files` (compact to
  512 MB) + `rewrite_manifests` + `expire_snapshots`.
- **Query / geometry / map:** Superset SQL Lab → Trino → Iceberg → MinIO;
  geometry via `ST_Point(longitude, latitude)`; the `positions_geo` view feeds
  the deck.gl map (MapTiler tiles).

### Why this design

- **Data is Parquet** (zstd) on MinIO. Postgres stores ~1 KB per table — the
  bookmark saying "which metadata version is current." It is *not* a copy of your data.
- **Lakekeeper (REST) catalog, never a filesystem catalog on S3.** S3 has no
  atomic rename, so file-based catalogs corrupt under concurrent writers. A
  transactional catalog is what makes two writers into one table safe.
- **Backfill and live feed write disjoint partitions** (`days(base_date_time)`:
  past vs today), so they never collide.
- **`distribution-mode=hash` + 512 MB files + `commit.retry.num-retries=10`** →
  few large files, incidental contention absorbed by retries.
- **One live writer + nightly compaction** → healthy metadata over time.

## Quick start

```bash
cp .env.example .env
# generate a real key for Lakekeeper's stored credentials:
sed -i "s#CHANGEME_run_openssl_rand_base64_32#$(openssl rand -base64 32)#" .env

docker compose up -d --build          # brings up minio, postgres, lakekeeper, spark, trino
./scripts/submit.sh create_table.py   # create the partitioned Iceberg table
```

## Table

`ais.marine.positions`, partitioned by `days(base_date_time)`, Parquet+zstd,
512 MB target files, `write.distribution-mode=hash`, `commit.retry.num-retries=10`.
See [jobs/create_table.py](jobs/create_table.py).

## 1) Historical backfill (~20 TB, one-time)

Organize raw CSV **by day/month** under `data/raw/` so each batch covers whole
day-partitions, then submit one batch at a time:

```bash
# per-batch — idempotent: re-running replaces exactly those day-partitions
./scripts/submit.sh backfill.py '/opt/data/raw/2025/12/*.csv'

# loop over months:
for m in data/raw/2025/*; do
  ./scripts/submit.sh backfill.py "/opt/${m}/*.csv"
done
```

`backfill.py` uses **dynamic partition overwrite** → one atomic commit per batch,
safe to retry, no duplicates, no giant single 20 TB commit. See
[jobs/backfill.py](jobs/backfill.py).

## 2) Live feed (continuous)

Drop newly-arrived CSV into `data/incoming/`, and run the micro-batch on a
schedule (cron / Airflow):

```cron
*/10 * * * * cd /path/to/AIS && ./scripts/run_micro_batch.sh >> logs/micro.log 2>&1
```

[scripts/run_micro_batch.sh](scripts/run_micro_batch.sh) claims files into
`data/processing/<batch>/`, runs a Spark **MERGE** on the natural key
`(mmsi, base_date_time)` (exactly-once — reprocessing never duplicates), then
moves them to `data/archive/` on success (or back to `incoming` on failure).
See [jobs/micro_batch.py](jobs/micro_batch.py).

> Need sub-minute latency instead of micro-batch? Swap this for an Apache Flink
> Iceberg sink; the table/catalog stay exactly the same.

## 3) Maintenance (nightly — MANDATORY once live feed runs)

Micro-batches create small files; compact and expire snapshots nightly:

```cron
0 3 * * * cd /path/to/AIS && ./scripts/submit.sh maintenance.py >> logs/maint.log 2>&1
```

[jobs/maintenance.py](jobs/maintenance.py) runs `rewrite_data_files` (compact to
512 MB), `rewrite_manifests`, and `expire_snapshots` (keep 7 days / last 10).
`remove_orphan_files` is noted there as an optional add-on (needs the `hadoop-aws` jar).

## Querying

### Athena-like web console — Superset SQL Lab (recommended)

AWS Athena is just a SQL editor over S3 whose engine is Presto/Trino — this stack
gives you the same thing self-hosted: **Trino is the engine, Superset SQL Lab is
the console** (schema browser, editor, results grid, query history, CSV export,
and charts/maps on top).

1. Open **http://localhost:8088** — log in `admin` / `admin`.
2. Go to **SQL → SQL Lab**. Database **"Trino (AIS)"** is pre-registered; pick
   schema `marine`, table `positions`.
3. Write SQL and hit Run:

```sql
SELECT mmsi, base_date_time, latitude, longitude, sog
FROM iceberg.marine.positions
WHERE base_date_time >= TIMESTAMP '2025-12-31 00:00:00'
  AND base_date_time  < TIMESTAMP '2026-01-01 00:00:00'   -- partition pruning
LIMIT 100;
```

The Trino connection is created automatically at first startup. To (re)create it
by hand: **Settings → Database Connections → + Database → Trino**, URI
`trino://admin@trino:8080/iceberg`.

### Geometry & maps

Lat/long are stored as plain `DOUBLE`s; geometry is derived on demand with
Trino's geospatial functions (no fragile schema change needed):

```sql
SELECT vessel_name,
       ST_AsText(ST_Point(longitude, latitude)) AS wkt,          -- point geometry
       ST_Distance(                                              -- meters between vessels
         to_spherical_geography(ST_Point(longitude, latitude)),
         to_spherical_geography(ST_Point(-76.43056, 36.96416))
       ) AS meters
FROM iceberg.marine.positions;
```

A convenience view **`iceberg.marine.positions_geo`** exposes `geom_wkt` plus
lon/lat (create/refresh it with [scripts/create_geo_view.sh](scripts/create_geo_view.sh)).

**View it on a map** — a deck.gl scatter map is pre-built in Superset:

```bash
./scripts/create_geo_view.sh                        # geometry view
docker compose exec superset python /setup_map.py   # dataset + map (idempotent)
```
Open **http://localhost:8088** → **Charts → "AIS Vessel Positions (map)"**. Each
vessel plots at its lon/lat; hover shows name / SOG / transceiver.

> **Basemap tiles come from MapTiler.** Put your key in `.env` as
> `MAPTILER_KEY=...` (get one free at https://cloud.maptiler.com), then
> `docker compose up -d superset && docker compose exec superset python /setup_map.py`.
> The map uses MapTiler's `streets-v2` style JSON (key embedded); `MAPBOX_API_KEY`
> only needs to be non-empty to initialize the map component. Change the style by
> editing the `streets-v2` slug in [superset/setup_map.py](superset/setup_map.py)
> (`basic-v2`, `dataviz`, `hybrid`, `satellite`, …). Without a key it falls back
> to a Mapbox style (needs a Mapbox token instead).

For heat/density instead of dots, change the chart's viz type to **deck.gl Screen
Grid** or **deck.gl Heatmap** (same lon/lat columns).

### From another application

Trino speaks standard SQL over Python / JDBC / HTTP:

```python
import trino
conn = trino.dbapi.connect(host="localhost", port=8080, user="app",
                           catalog="iceberg", schema="marine")
conn.cursor().execute("SELECT count(*) FROM positions")
```

- JDBC / DBeaver / BI tools: `jdbc:trino://localhost:8080/iceberg/marine` (user any, no password)
- Raw HTTP: `POST http://localhost:8080/v1/statement` with `X-Trino-User` header

### Trino CLI

```bash
docker compose exec trino trino
```
```sql
SELECT count(*) FROM iceberg.marine.positions;
```

## Scaling to real 20 TB

This compose runs Spark in **`local[*]`** in one container — fine for the sample
and moderate loads. For the real backfill, run against a proper cluster:

- Point `spark.master` at a standalone/K8s/YARN cluster with many workers, and
  submit with `--conf spark.sql.shuffle.partitions=<~2–4× total cores>`.
- Size executors for ~512 MB output files; the `hash` distribution mode keeps
  file counts sane.
- MinIO → scale to a distributed MinIO deployment (or any S3) for 20 TB capacity
  and throughput.
- Keep **one** live writer; never run concurrent writers on the same partitions.

## The "no commit issues" checklist

1. Transactional REST catalog (Lakekeeper+Postgres) — never a filesystem catalog on S3.
2. Backfill: day-aligned, idempotent `overwritePartitions()` — small atomic commits.
3. Live: MERGE on `(mmsi, base_date_time)` — exactly-once, current-day partitions only.
4. `distribution-mode=hash` + 512 MB targets → few large files per commit.
5. `commit.retry.num-retries=10` for incidental contention.
6. One writer per partition; nightly compaction + snapshot expiry.

## Ports / URLs

- **Superset (Athena-like SQL console): http://localhost:8088 (`admin` / `admin`)**
- Trino (engine + monitoring UI): http://localhost:8080
- MinIO console: http://localhost:9003 (`admin` / `password123`)
- Lakekeeper: http://localhost:8181
- Spark UI (while a job runs): http://localhost:4040
