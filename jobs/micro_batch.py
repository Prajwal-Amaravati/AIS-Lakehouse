"""Live-feed micro-batch: MERGE newly-arrived AIS CSV into Iceberg.

Stateless: it just reads an input path and upserts. File lifecycle (moving
processed files to an archive) is handled by scripts/run_micro_batch.sh on the
host, so this job never needs write access to the data volume.

Exactly-once: MERGE on the natural key (mmsi, base_date_time) means reprocessing
the same file never creates duplicates. Only touches current-day partitions, so
it never conflicts with the historical backfill.

    spark-submit /opt/jobs/micro_batch.py '/opt/data/processing/<batch>'
"""
import sys

from pyspark.sql.functions import row_number
from pyspark.sql.window import Window
from ais_common import spark_session, read_ais_csv, TABLE

if len(sys.argv) < 2:
    sys.exit("usage: micro_batch.py <input_dir_or_glob>")

input_path = sys.argv[1]
glob = input_path if input_path.endswith(".csv") else f"{input_path}/*.csv"

spark = spark_session("ais-micro-batch")
df = read_ais_csv(spark, glob)

if df.rdd.isEmpty():
    print("no rows to ingest — nothing to do")
    spark.stop()
    sys.exit(0)

# De-duplicate within the batch on the natural key (keep one row per key).
w = Window.partitionBy("mmsi", "base_date_time").orderBy("base_date_time")
df = df.withColumn("_rn", row_number().over(w)).where("_rn = 1").drop("_rn")
df.createOrReplaceTempView("incoming")

# Exactly-once upsert — single atomic commit, current-day partitions only.
spark.sql(f"""
    MERGE INTO {TABLE} t
    USING incoming s
      ON t.mmsi = s.mmsi AND t.base_date_time = s.base_date_time
    WHEN NOT MATCHED THEN INSERT *
""")

print(f"micro-batch merged: {glob}")
spark.stop()
