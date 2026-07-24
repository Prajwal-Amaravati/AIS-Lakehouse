"""Table maintenance — run nightly (cron / Airflow). MANDATORY once the live
feed is running: micro-batches create many small files that must be compacted,
and old snapshots must be expired so metadata/storage don't grow forever.

    spark-submit /opt/jobs/maintenance.py
"""
from datetime import datetime, timedelta
from ais_common import spark_session, TABLE

spark = spark_session("ais-maintenance")

# Compact small Parquet files into ~512 MB files (bin-pack).
spark.sql("""
    CALL ais.system.rewrite_data_files(
        table => 'marine.positions',
        options => map('target-file-size-bytes','536870912')
    )
""").show(truncate=False)

# Compact manifests so query planning stays fast.
spark.sql("CALL ais.system.rewrite_manifests('marine.positions')").show(truncate=False)

# Expire snapshots older than 7 days (keep the last 10).
cutoff = (datetime.utcnow() - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
spark.sql(f"""
    CALL ais.system.expire_snapshots(
        table => 'marine.positions',
        older_than => TIMESTAMP '{cutoff}',
        retain_last => 10
    )
""").show(truncate=False)

# NOTE: remove_orphan_files (cleanup of files left by failed jobs) is intentionally
# NOT run here — it lists via the Hadoop S3 filesystem and needs the extra
# `hadoop-aws` jar. Run it occasionally as a separate job once that jar is added:
#   CALL ais.system.remove_orphan_files(table => 'marine.positions')

print("maintenance complete")
spark.stop()
