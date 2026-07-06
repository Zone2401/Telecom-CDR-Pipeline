"""
bronze_cdr.py — Layer Bronze (Delta Lake + Hive Metastore)
===========================================================
Đọc raw CDR từ Kafka (Avro + Confluent Schema Registry)
Ghi xuống MinIO s3a://lakehouse/bronze/cdr/ dưới dạng Delta table.
Đăng ký bảng bronze_cdr vào Hive Metastore để các job sau
đọc bằng tên bảng thay vì đường dẫn vật lý.

FIX so với bản gốc:
  [CRITICAL] Bỏ processAllAvailable() — block vĩnh viễn trên infinite stream
  [CRITICAL] Khởi tạo Delta table rỗng + đăng ký Hive TRƯỚC khi start stream

Chạy: spark-submit /opt/spark_apps/scripts/bronze_cdr.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_date, expr
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, TimestampType, DateType, IntegerType,
)
from delta.tables import DeltaTable
import requests

KAFKA_BROKERS       = "kafka:29092"
KAFKA_TOPIC         = "raw_telecom_cdr"
SCHEMA_REGISTRY_URL = "http://schema-registry:8081"
BRONZE_PATH         = "s3a://lakehouse/bronze/cdr"
CHECKPOINT_PATH     = "s3a://lakehouse/_checkpoints/bronze_cdr"
TRIGGER_INTERVAL    = "50 seconds"
HIVE_DB             = "telecom"
HIVE_TABLE          = f"{HIVE_DB}.bronze_cdr"

# Schema phải khớp với Avro schema từ Kafka + các cột bổ sung
BRONZE_SCHEMA = StructType([
    StructField("cdr_id",          StringType(),    True),
    StructField("calling_number",  StringType(),    True),
    StructField("called_number",   StringType(),    True),
    StructField("sta_datetime",    StringType(),    True),
    StructField("call_duration",   LongType(),      True),
    StructField("charge_type",     StringType(),    True),
    StructField("call_cost",       DoubleType(),    True),
    StructField("cell_id",         StringType(),    True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("partition",       IntegerType(),   True),
    StructField("offset",          LongType(),      True),
    StructField("ingest_time",     TimestampType(), True),
    StructField("ingest_date",     DateType(),      True),
])


def get_schema_str(subject, registry_url):
    url = f"{registry_url}/subjects/{subject}/versions/latest"
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    return resp.json()["schema"]


def init_bronze_table(spark):
    """
    Khởi tạo Delta table rỗng nếu chưa tồn tại.
    Bắt buộc phải có _delta_log TRƯỚC khi gọi
    CREATE TABLE ... USING DELTA LOCATION.
    """
    if not DeltaTable.isDeltaTable(spark, BRONZE_PATH):
        print(f"[*] Khởi tạo Bronze Delta table rỗng...")
        (
            spark.createDataFrame([], BRONZE_SCHEMA)
            .write
            .format("delta")
            .mode("overwrite")
            .partitionBy("ingest_date", "charge_type")
            .save(BRONZE_PATH)
        )
        print(f"[✓] Đã tạo _delta_log tại: {BRONZE_PATH}")
    else:
        print(f"[✓] Bronze Delta table đã tồn tại: {BRONZE_PATH}")


def register_hive_table(spark):
    """
    Đăng ký Delta table vào Hive Metastore (idempotent).
    Phải gọi SAU init_bronze_table() và TRƯỚC start stream.
    Sau bước này, các job khác có thể đọc bằng:
        spark.readStream.table("telecom.bronze_cdr")
    """
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {HIVE_DB}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {HIVE_TABLE}
        USING DELTA
        LOCATION '{BRONZE_PATH}'
    """)
    print(f"[✓] Đã đăng ký bảng {HIVE_TABLE} vào Hive Metastore")
    print(f"    Location: {BRONZE_PATH}")


def main():
    spark = (
        SparkSession.builder
        .appName("bronze_cdr_ingest")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("[*] Bronze CDR job khởi động (Delta Lake + Hive)...")

    schema_str = get_schema_str("raw_telecom_cdr-value", SCHEMA_REGISTRY_URL)
    print(f"[✓] Schema: {schema_str[:80]}...")

    # ── BƯỚC 1: Khởi tạo Delta table + đăng ký Hive ──────────────
    # Phải làm TRƯỚC khi start stream.
    # Silver dùng readStream.table() → Hive phải có entry trước.
    init_bronze_table(spark)
    register_hive_table(spark)

    # ── BƯỚC 2: Đọc từ Kafka ─────────────────────────────────────
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50000)
        .option("failOnDataLoss", "false")
        .load()
    )

    # ── BƯỚC 3: Decode Avro (bỏ 5-byte Confluent magic header) ───
    decoded_df = (
        raw_df
        .select(
            from_avro(
                expr("substring(value, 6, length(value) - 5)"),
                schema_str
            ).alias("cdr"),
            col("timestamp").alias("kafka_timestamp"),
            col("partition"),
            col("offset"),
        )
        .select(
            "cdr.*",
            "kafka_timestamp",
            "partition",
            "offset",
            current_timestamp().alias("ingest_time"),
        )
        .withColumn("ingest_date", to_date(col("ingest_time")))
    )

    # ── BƯỚC 4: Ghi xuống Bronze Delta ───────────────────────────
    query = (
        decoded_df.writeStream
        .format("delta")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .option("mergeSchema", "true")
        .partitionBy("ingest_date", "charge_type")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .outputMode("append")
        .start()
    )

    print(f"[✓] Bronze CDR streaming đang chạy, trigger mỗi {TRIGGER_INTERVAL}")
    print(f"[*] Hive table : {HIVE_TABLE}")
    print(f"[*] Delta path : {BRONZE_PATH}")
    query.awaitTermination()


if __name__ == "__main__":
    main()