"""Create the AIS Iceberg table (namespace + partitioned table). Idempotent."""
from ais_common import spark_session, TABLE

spark = spark_session("ais-create-table")

spark.sql("CREATE NAMESPACE IF NOT EXISTS ais.marine")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    mmsi           BIGINT,
    base_date_time TIMESTAMP,
    longitude      DOUBLE,
    latitude       DOUBLE,
    sog            DOUBLE,
    cog            DOUBLE,
    heading        DOUBLE,
    vessel_name    STRING,
    imo            STRING,
    call_sign      STRING,
    vessel_type    INT,
    status         INT,
    length         INT,
    width          INT,
    draft          DOUBLE,
    cargo          INT,
    transceiver    STRING
)
USING iceberg
PARTITIONED BY (days(base_date_time))
TBLPROPERTIES (
    'format-version'                             = '2',
    'write.format.default'                       = 'parquet',
    'write.parquet.compression-codec'            = 'zstd',
    'write.target-file-size-bytes'               = '536870912',
    'write.distribution-mode'                    = 'hash',
    'commit.retry.num-retries'                   = '10',
    'commit.retry.min-wait-ms'                   = '1000',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max'       = '50'
)
""")

print("Table ready:")
spark.sql(f"DESCRIBE EXTENDED {TABLE}").show(100, truncate=False)
spark.stop()
