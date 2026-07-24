"""Shared schema + Spark session helpers for AIS Iceberg jobs."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, DoubleType, IntegerType,
)

TABLE = "ais.marine.positions"

# CSV is read with base_date_time as STRING, then parsed — avoids inference bugs.
RAW_SCHEMA = StructType([
    StructField("mmsi",           LongType(),    True),
    StructField("base_date_time", StringType(),  True),
    StructField("longitude",      DoubleType(),  True),
    StructField("latitude",       DoubleType(),  True),
    StructField("sog",            DoubleType(),  True),
    StructField("cog",            DoubleType(),  True),
    StructField("heading",        DoubleType(),  True),
    StructField("vessel_name",    StringType(),  True),
    StructField("imo",            StringType(),  True),   # "IMO1079618" -> string
    StructField("call_sign",      StringType(),  True),
    StructField("vessel_type",    IntegerType(), True),
    StructField("status",         IntegerType(), True),
    StructField("length",         IntegerType(), True),
    StructField("width",          IntegerType(), True),
    StructField("draft",          DoubleType(),  True),
    StructField("cargo",          IntegerType(), True),
    StructField("transceiver",    StringType(),  True),
])


def spark_session(app_name: str) -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def read_ais_csv(spark: SparkSession, path_glob: str):
    """Read raw AIS CSV(s), parse the timestamp, and drop rows we can't
    partition/identify (null mmsi or timestamp)."""
    return (
        spark.read
        .option("header", True)
        .schema(RAW_SCHEMA)
        .csv(path_glob)
        .withColumn("base_date_time", to_timestamp("base_date_time"))
        .filter(col("mmsi").isNotNull() & col("base_date_time").isNotNull())
    )
