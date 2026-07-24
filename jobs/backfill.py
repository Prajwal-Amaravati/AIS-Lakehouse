"""One-time historical backfill of AIS CSV -> Iceberg.

Idempotent by design: writes with dynamic partition overwrite, so re-running a
batch replaces exactly the day-partitions it covers — no duplicates, no
half-committed state, one atomic commit per run.

Run PER day-aligned batch (organize raw CSV by day/month) so a batch only ever
covers whole day-partitions:

    spark-submit /opt/jobs/backfill.py '/opt/data/raw/2025/12/*.csv'
"""
import sys
from ais_common import spark_session, read_ais_csv, TABLE

if len(sys.argv) < 2:
    sys.exit("usage: backfill.py <input_csv_glob>")

input_glob = sys.argv[1]

spark = spark_session("ais-backfill")
df = read_ais_csv(spark, input_glob)

# Dynamic partition overwrite = safe, idempotent, single atomic commit.
df.writeTo(TABLE).overwritePartitions()

print(f"Backfill committed from: {input_glob}")
spark.stop()
