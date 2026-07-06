"""
dim_cell.py — Dimension Layer (Delta Lake + Hive Metastore)
============================================================
Đọc bảng trạm phát sóng từ Kafka topic raw_dcell_updates
Ghi xuống MinIO s3a://lakehouse/dim/cell/ dưới dạng Delta table.
Đăng ký bảng telecom.dim_cell vào Hive Metastore.

Dùng MERGE INTO (upsert) thay vì append để đảm bảo
mỗi cell_id chỉ có đúng 1 bản ghi mới nhất.

Chạy: spark-submit /opt/spark_apps/scripts/dim_cell.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, expr
from pyspark.sql.avro.functions import from_avro
import requests

KAFKA_BROKERS       = "kafka:29092"
KAFKA_TOPIC         = "raw_dcell_updates"
SCHEMA_REGISTRY_URL = "http://schema-registry:8081"
DIM_CELL_PATH       = "s3a://lakehouse/dim/cell"
CHECKPOINT_PATH     = "s3a://lakehouse/_checkpoints/dim_cell"
TRIGGER_INTERVAL    = "5 minutes"
HIVE_DB             = "telecom"
HIVE_TABLE          = f"{HIVE_DB}.dim_cell"


def get_schema_str(subject, registry_url):
    url = f"{registry_url}/subjects/{subject}/versions/latest"
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    return resp.json()["schema"]


def register_hive_table(spark):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {HIVE_DB}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {HIVE_TABLE}
        USING DELTA
        LOCATION '{DIM_CELL_PATH}'
    """)
    print(f"[✓] Đã đăng ký bảng {HIVE_TABLE} vào Hive Metastore")
    print(f"    Location: {DIM_CELL_PATH}")


def upsert_to_delta(batch_df, batch_id):
    """
    MERGE INTO: upsert theo cell_id.
    - Deduplicate source trước: giữ 1 bản ghi mới nhất mỗi cell_id
      (tránh lỗi DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE
       khi NiFi publish cùng file nhiều lần)
    - Nếu cell_id đã tồn tại → UPDATE thông tin mới nhất
    - Nếu chưa có → INSERT bản ghi mới
    """
    from delta.tables import DeltaTable
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, desc

    if batch_df.isEmpty():
        print(f"[*] Batch {batch_id}: không có dữ liệu mới")
        return

    spark = batch_df.sparkSession

    # Deduplicate: giữ 1 bản ghi mới nhất mỗi cell_id trong batch
    window = Window.partitionBy("cell_id").orderBy(desc("loaded_at"))
    deduped_df = (
        batch_df
        .withColumn("_rn", row_number().over(window))
        .filter("_rn = 1")
        .drop("_rn")
    )

    record_count = deduped_df.count()
    print(f"[*] Batch {batch_id}: {batch_df.count()} bản ghi thô → {record_count} sau dedup")

    if DeltaTable.isDeltaTable(spark, DIM_CELL_PATH):
        dim_table = DeltaTable.forPath(spark, DIM_CELL_PATH)
        (
            dim_table.alias("existing")
            .merge(
                deduped_df.alias("new"),
                "existing.cell_id = new.cell_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        # Lần đầu chạy, bảng chưa tồn tại
        (
            deduped_df.write
            .format("delta")
            .mode("overwrite")
            .save(DIM_CELL_PATH)
        )
        # Đăng ký vào Hive sau khi tạo lần đầu
        register_hive_table(spark)

    print(f"[✓] Batch {batch_id}: upsert {record_count} bản ghi vào {HIVE_TABLE}")


def main():
    spark = (
        SparkSession.builder
        .appName("dim_cell_ingest")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("[*] Dim Cell job khởi động (Delta Lake + Hive)...")

    schema_str = get_schema_str("raw_dcell_updates-value", SCHEMA_REGISTRY_URL)
    print(f"[✓] Schema: {schema_str[:80]}...")

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    decoded_df = (
        raw_df
        .select(
            from_avro(
                expr("substring(value, 6, length(value) - 5)"),
                schema_str
            ).alias("cell")
        )
        .select("cell.*")
        .withColumn("loaded_at", current_timestamp())
    )

    query = (
        decoded_df.writeStream
        .foreachBatch(upsert_to_delta)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    # Đảm bảo bảng được đăng ký vào Hive nếu đã tồn tại từ trước
    from delta.tables import DeltaTable
    if DeltaTable.isDeltaTable(spark, DIM_CELL_PATH):
        register_hive_table(spark)

    print(f"[✓] Dim Cell streaming đang chạy (MERGE/UPSERT), trigger mỗi {TRIGGER_INTERVAL}")
    print(f"[*] Hive table : {HIVE_TABLE}")
    query.awaitTermination()


if __name__ == "__main__":
    main()