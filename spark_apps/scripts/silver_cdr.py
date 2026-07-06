"""
silver_cdr.py — Layer Silver (Delta Lake + Hive Metastore)
===========================================================
Đọc từ  : telecom.bronze_cdr
Ghi vào : telecom.silver_cdr       — on-time  (delay ≤ WATERMARK_SECONDS)
          telecom.silver_cdr_late  — late/SLA  (delay ≤ LATE_SLA_SECONDS)
          telecom.quarantine_cdr   — lỗi data + quá SLA

FIX so với bản gốc:
  [CRITICAL] bronze_df.filter() gọi 2 lần → tạo 2 streaming source từ 1 DF
             FIX: cache bronze_df bằng 1 foreachBatch duy nhất qua classified_df
  [HIGH]     Thiếu luồng silver_cdr_late — Nhóm B bị watermark drop mất data
             FIX: thêm delay_seconds, tách 3 luồng rõ ràng
  [HIGH]     Không tính delay_seconds → không phân biệt on-time vs late
  [MEDIUM]   invalid_df thiếu called_number IS NULL và cell_id IS NULL
             → record có 2 field đó null bị drop hoàn toàn (không vào quarantine)
  [TIMING]   TRIGGER 60s → 15s, WATERMARK 2m → 30s để test nhanh

Chạy: spark-submit /opt/spark_apps/scripts/silver_cdr.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, current_timestamp,
    lit, abs as spark_abs, date_format,
    unix_timestamp,
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, DoubleType, BooleanType, TimestampType,
)

# ── Paths ─────────────────────────────────────────────────────────
SILVER_PATH       = "s3a://lakehouse/silver/cdr"
SILVER_LATE_PATH  = "s3a://lakehouse/silver/cdr_late"
QUARANTINE_PATH   = "s3a://lakehouse/quarantine/cdr"

CHECKPOINT_SILVER = "s3a://lakehouse/_checkpoints/silver_cdr"
CHECKPOINT_LATE   = "s3a://lakehouse/_checkpoints/silver_cdr_late"
CHECKPOINT_QUAR   = "s3a://lakehouse/_checkpoints/quarantine_cdr"

# ── Tuning ────────────────────────────────────────────────────────
TRIGGER_INTERVAL   = "3 minutes"   # test: 15s | prod: 60s
WATERMARK_DURATION = "30 minutes"   # test: 30s | prod: 2 minutes
WATERMARK_SECONDS  = 1800            # phải khớp với WATERMARK_DURATION (giây)
LATE_SLA_SECONDS   = 600            # 10 phút — khớp với generator Nhóm C

HIVE_DB = "telecom"

# ── Schemas ───────────────────────────────────────────────────────
SILVER_SCHEMA = StructType([
    StructField("cdr_id",         StringType(),    False),
    StructField("calling_number", StringType(),    True),
    StructField("called_number",  StringType(),    True),
    StructField("event_time",     TimestampType(), True),
    StructField("sta_datetime",   StringType(),    True),
    StructField("call_duration",  LongType(),      True),
    StructField("charge_type",    StringType(),    True),
    StructField("call_cost",      DoubleType(),    True),
    StructField("call_cost_abs",  DoubleType(),    True),
    StructField("is_refund",      BooleanType(),   True),
    StructField("cell_id",        StringType(),    True),
    StructField("ingest_time",    TimestampType(), True),
    StructField("event_date",     StringType(),    True),
])

SILVER_LATE_SCHEMA = StructType([
    StructField("cdr_id",          StringType(),    False),
    StructField("calling_number",  StringType(),    True),
    StructField("called_number",   StringType(),    True),
    StructField("event_time",      TimestampType(), True),
    StructField("sta_datetime",    StringType(),    True),
    StructField("call_duration",   LongType(),      True),
    StructField("charge_type",     StringType(),    True),
    StructField("call_cost",       DoubleType(),    True),
    StructField("call_cost_abs",   DoubleType(),    True),
    StructField("is_refund",       BooleanType(),   True),
    StructField("cell_id",         StringType(),    True),
    StructField("ingest_time",     TimestampType(), True),
    StructField("event_date",      StringType(),    True),
    StructField("processing_time", TimestampType(), True),
    StructField("delay_seconds",   LongType(),      True),
])

QUARANTINE_SCHEMA = StructType([
    StructField("cdr_id",            StringType(),    True),
    StructField("calling_number",    StringType(),    True),
    StructField("called_number",     StringType(),    True),
    StructField("sta_datetime",      StringType(),    True),
    StructField("call_duration",     LongType(),      True),
    StructField("charge_type",       StringType(),    True),
    StructField("call_cost",         DoubleType(),    True),
    StructField("cell_id",           StringType(),    True),
    StructField("ingest_time",       TimestampType(), True),
    StructField("quarantine_reason", StringType(),    True),
])


# ── Helpers ───────────────────────────────────────────────────────
def init_delta_table_if_not_exists(spark, path, schema, partition_cols=None):
    from delta.tables import DeltaTable
    if not DeltaTable.isDeltaTable(spark, path):
        print(f"[*] Khởi tạo Delta table rỗng tại: {path}")
        writer = (
            spark.createDataFrame([], schema)
            .write.format("delta").mode("overwrite")
        )
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        writer.save(path)
        print(f"[✓] Đã tạo _delta_log tại: {path}")
    else:
        print(f"[✓] Delta table đã tồn tại: {path}")


def ensure_hive_tables(spark):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {HIVE_DB}")
    tables = [
        ("silver_cdr",      SILVER_PATH),
        ("silver_cdr_late", SILVER_LATE_PATH),
        ("quarantine_cdr",  QUARANTINE_PATH),
    ]
    for tbl, path in tables:
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {HIVE_DB}.{tbl}
            USING DELTA LOCATION '{path}'
        """)
    print("[✓] Hive tables đã đăng ký:")
    for tbl, path in tables:
        print(f"    {HIVE_DB}.{tbl:<20} → {path}")


# ── Main ──────────────────────────────────────────────────────────
def main():
    spark = (
        SparkSession.builder
        .appName("silver_cdr_transform")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("[*] Silver CDR job khởi động (Delta Lake + Hive)...")

    # ── BƯỚC 1: Khởi tạo Delta tables ────────────────────────────
    init_delta_table_if_not_exists(
        spark, SILVER_PATH, SILVER_SCHEMA,
        partition_cols=["event_date", "charge_type"],
    )
    init_delta_table_if_not_exists(
        spark, SILVER_LATE_PATH, SILVER_LATE_SCHEMA,
        partition_cols=["event_date", "charge_type"],
    )
    init_delta_table_if_not_exists(spark, QUARANTINE_PATH, QUARANTINE_SCHEMA)

    # ── BƯỚC 2: Đăng ký Hive ─────────────────────────────────────
    ensure_hive_tables(spark)

    # ── BƯỚC 3: Đọc Bronze — 1 lần duy nhất ─────────────────────
    # FIX timezone: sta_datetime là giờ GMT+7, cần convert sang UTC
    # trước khi tính delay_seconds để tránh delay âm ~25200s
    bronze_df = (
        spark.readStream
        .table(f"{HIVE_DB}.bronze_cdr")
        .withColumn("event_time",
            to_timestamp(col("sta_datetime"), "yyyy-MM-dd HH:mm:ss")
            # Giữ nguyên local time — generator dùng datetime.now() local
            # khiến delay_seconds = 25200+ → toàn bộ vào quarantine
        )
        .withColumn("processing_time", current_timestamp())
        .withWatermark("event_time", WATERMARK_DURATION)
    )

    # classified_df = source stream cho foreachBatch
    # delay_seconds được tính trong write_batch() với current_timestamp()
    # tại thời điểm batch thực sự chạy — chính xác hơn tính ở stream level
    classified_df = bronze_df

    def write_batch(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return

        # Tính lại các cột transform trong batch (batch_df là static DF)
        from pyspark.sql.functions import (
            unix_timestamp as _unix_ts, current_timestamp as _cur_ts,
            abs as _abs, date_format as _dfmt, lit as _lit,
        )

        enriched = (
            batch_df
            .withColumn("processing_time", _cur_ts())
            .withColumn("delay_seconds",
                _unix_ts("processing_time") - _unix_ts("event_time"))
        )

        _req_null = (
            col("event_time").isNull() | col("cdr_id").isNull() |
            col("calling_number").isNull() | col("called_number").isNull() |
            col("cell_id").isNull()
        )
        _req_ok = (
            col("event_time").isNotNull() & col("cdr_id").isNotNull() &
            col("calling_number").isNotNull() & col("called_number").isNotNull() &
            col("cell_id").isNotNull()
        )

        invalid    = enriched.filter(_req_null).withColumn("quarantine_reason", _lit("null_required_fields"))
        valid      = enriched.filter(_req_ok)
        beyond_sla = valid.filter(col("delay_seconds") > LATE_SLA_SECONDS).withColumn("quarantine_reason", _lit("late_beyond_sla"))
        ontime     = valid.filter(col("delay_seconds") <= WATERMARK_SECONDS)
        late       = valid.filter((col("delay_seconds") > WATERMARK_SECONDS) & (col("delay_seconds") <= LATE_SLA_SECONDS))

        def _tf(df):
            return (
                df
                .withColumn("is_refund", col("charge_type").isin("sms_rf", "msc_rf").cast(BooleanType()))
                .withColumn("call_cost_abs", spark_abs(col("call_cost")))
                .withColumn("event_date", date_format(col("event_time"), "yyyy-MM-dd"))
            )

        _BASE = ["cdr_id","calling_number","called_number","event_time","sta_datetime",
                 "call_duration","charge_type","call_cost","call_cost_abs","is_refund",
                 "cell_id","ingest_time","event_date"]
        _QCOLS = ["cdr_id","calling_number","called_number","sta_datetime","call_duration",
                  "charge_type","call_cost","cell_id","ingest_time","quarantine_reason"]

        # Ghi silver on-time
        _tf(ontime).select(*_BASE).write             .format("delta").mode("append")             .option("mergeSchema", "true")             .partitionBy("event_date", "charge_type")             .save(SILVER_PATH)

        # Ghi silver late
        _tf(late).select(*_BASE, "processing_time", "delay_seconds").write             .format("delta").mode("append")             .option("mergeSchema", "true")             .partitionBy("event_date", "charge_type")             .save(SILVER_LATE_PATH)

        # Ghi quarantine (invalid + beyond_sla)
        quar = invalid.select(*_QCOLS).unionByName(beyond_sla.select(*_QCOLS))
        quar.write.format("delta").mode("append").save(QUARANTINE_PATH)

        # Log counts
        n_on = ontime.count(); n_late = late.count()
        n_inv = invalid.count(); n_bey = beyond_sla.count()
        print(f"[batch {batch_id}] on-time={n_on} | late={n_late} | invalid={n_inv} | beyond_sla={n_bey}")

    # classified_df đã có event_time + watermark — dùng làm source duy nhất
    query = (
        classified_df.writeStream
        .option("checkpointLocation", CHECKPOINT_SILVER)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .outputMode("append")
        .foreachBatch(write_batch)
        .start()
    )

    print(f"[✓] Silver CDR streaming đang chạy, trigger mỗi {TRIGGER_INTERVAL}")
    print(f"[*] Đọc từ : {HIVE_DB}.bronze_cdr")
    print(f"[*] Ghi vào: silver_cdr       (on-time  ≤ {WATERMARK_SECONDS}s)")
    print(f"            silver_cdr_late   (late/SLA ≤ {LATE_SLA_SECONDS}s)")
    print(f"            quarantine_cdr    (lỗi data + late > {LATE_SLA_SECONDS}s)")
    print(f"[*] Watermark : {WATERMARK_DURATION}")
    query.awaitTermination()


if __name__ == "__main__":
    main()