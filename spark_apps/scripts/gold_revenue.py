"""
gold_revenue.py — Layer Gold (Revenue Aggregation)
===================================================
Đọc từ  : telecom.silver_cdr      — on-time stream
          telecom.silver_cdr_late — late data batch (foreachBatch)
Ghi vào : telecom.gold_revenue_5m  — doanh thu 5 phút
          telecom.gold_revenue_15m — doanh thu 15 phút

Thiết kế late data:
─────────────────────────────────────────────────────────
  silver_cdr (on-time)
      │
      ▼ tumbling window 5m / 15m
      │ groupBy(window, charge_type)
      │ agg(revenue, volume, refund)
      │
      ▼ foreachBatch
          ├─ MERGE vào gold_revenue_5m  (upsert đúng window_start)
          └─ MERGE vào gold_revenue_15m (upsert đúng window_start)

  silver_cdr_late (late, batch read mỗi trigger)
      │
      ▼ foreachBatch — đọc lại silver_cdr_late từ Delta
          │ groupBy(event_date_hour_window, charge_type)
          │ agg tương tự on-time
          │
          ├─ MERGE INTO gold_revenue_5m  WHERE window_start = đúng window cũ
          └─ MERGE INTO gold_revenue_15m WHERE window_start = đúng window cũ

Tại sao late data không dùng Structured Streaming?
  silver_cdr_late có event_time cũ (3-9 phút trước) → watermark của
  Gold stream đã advance qua → Spark drop record trước khi aggregate.
  Dùng batch read + MERGE là cách duy nhất đảm bảo ghi đúng window cũ.
─────────────────────────────────────────────────────────

Chạy: spark-submit /opt/spark_apps/scripts/gold_revenue.py
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, window, sum as spark_sum, count as spark_count,
    round as spark_round, lit, current_timestamp,
    date_format, max as spark_max, when,
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType, TimestampType,
)
from delta.tables import DeltaTable

# ── Paths ──────────────────────────────────────────────────────────
GOLD_5M_PATH       = "s3a://lakehouse/gold/revenue_5m"
GOLD_15M_PATH      = "s3a://lakehouse/gold/revenue_15m"
CHECKPOINT_5M      = "s3a://lakehouse/_checkpoints/gold_revenue_5m"
CHECKPOINT_15M     = "s3a://lakehouse/_checkpoints/gold_revenue_15m"

# ── Tuning ─────────────────────────────────────────────────────────
TRIGGER_INTERVAL   = "3 minutes"    # test: 3m | prod: 5m
WATERMARK_DURATION = "5 minutes"    # khớp với silver watermark
HIVE_DB            = "telecom"

# ── Gold Schema ────────────────────────────────────────────────────
# Dùng chung cho cả 5m và 15m, chỉ khác window size
GOLD_SCHEMA = StructType([
    StructField("window_start",    TimestampType(), False),  # mốc đầu window
    StructField("window_end",      TimestampType(), False),  # mốc cuối window
    StructField("event_date",      StringType(),    False),  # partition key: yyyy-MM-dd
    StructField("charge_type",     StringType(),    False),  # partition key
    StructField("total_revenue",   DoubleType(),    True),   # tổng cước (đã abs)
    StructField("total_volume",    LongType(),      True),   # số lượng CDR
    StructField("total_refund",    DoubleType(),    True),   # tổng hoàn tiền
    StructField("net_revenue",     DoubleType(),    True),   # total_revenue - total_refund
    StructField("late_revenue",    DoubleType(),    True),   # phần doanh thu từ late data
    StructField("late_volume",     LongType(),      True),   # số CDR đến trễ
    StructField("updated_at",      TimestampType(), True),   # lần cuối MERGE
    StructField("is_late_adjusted",StringType(),    True),   # "Y" nếu đã có late merge
])


# ── Helpers ────────────────────────────────────────────────────────
def init_gold_table(spark, path, schema):
    if not DeltaTable.isDeltaTable(spark, path):
        print(f"[*] Khởi tạo Gold table: {path}")
        (
            spark.createDataFrame([], schema)
            .write.format("delta").mode("overwrite")
            .partitionBy("event_date", "charge_type")
            .save(path)
        )
        print(f"[✓] Đã tạo: {path}")
    else:
        print(f"[✓] Đã tồn tại: {path}")


def ensure_hive(spark):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {HIVE_DB}")
    for tbl, path in [
        ("gold_revenue_5m",  GOLD_5M_PATH),
        ("gold_revenue_15m", GOLD_15M_PATH),
    ]:
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {HIVE_DB}.{tbl}
            USING DELTA LOCATION '{path}'
        """)
    print("[✓] Hive: gold_revenue_5m, gold_revenue_15m đã đăng ký")


def aggregate_window(df: DataFrame, window_duration: str) -> DataFrame:
    """
    Aggregate CDR theo tumbling window.
    Trả về DataFrame với các cột revenue/volume/refund theo window + charge_type.
    """
    return (
        df
        .groupBy(
            window(col("event_time"), window_duration),
            col("charge_type"),
        )
        .agg(
            spark_round(spark_sum(
                when(~col("is_refund"), col("call_cost_abs")).otherwise(lit(0.0))
            ), 2).alias("total_revenue"),

            spark_count("cdr_id").alias("total_volume"),

            spark_round(spark_sum(
                when(col("is_refund"), col("call_cost_abs")).otherwise(lit(0.0))
            ), 2).alias("total_refund"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            date_format(col("window.start"), "yyyy-MM-dd").alias("event_date"),
            col("charge_type"),
            col("total_revenue"),
            col("total_volume"),
            col("total_refund"),
            spark_round(col("total_revenue") - col("total_refund"), 2).alias("net_revenue"),
            lit(0.0).cast(DoubleType()).alias("late_revenue"),
            lit(0).cast(LongType()).alias("late_volume"),
            current_timestamp().alias("updated_at"),
            lit("N").alias("is_late_adjusted"),
        )
    )


def merge_into_gold(spark, agg_df: DataFrame, gold_path: str, source_label: str):
    """
    MERGE agg_df vào Gold Delta table.

    Logic:
    - Nếu window chưa tồn tại → INSERT (on-time hoặc late đến trước)
    - Nếu window đã tồn tại + đây là on-time data → UPDATE các metric chính
    - Nếu window đã tồn tại + đây là late data → UPDATE cộng dồn late_revenue,
      giữ nguyên total_revenue on-time, cập nhật net_revenue

    source_label: "ontime" | "late"
    """
    if agg_df.rdd.isEmpty():
        return

    if not DeltaTable.isDeltaTable(spark, gold_path):
        agg_df.write.format("delta") \
            .partitionBy("event_date", "charge_type") \
            .mode("append").save(gold_path)
        return

    gold_tbl = DeltaTable.forPath(spark, gold_path)

    if source_label == "ontime":
        # On-time: upsert toàn bộ metric, giữ late_* nếu đã có
        (
            gold_tbl.alias("tgt")
            .merge(
                agg_df.alias("src"),
                "tgt.window_start = src.window_start AND tgt.charge_type = src.charge_type"
            )
            .whenMatchedUpdate(set={
                "total_revenue":  "src.total_revenue",
                "total_volume":   "src.total_volume",
                "total_refund":   "src.total_refund",
                # net_revenue = on-time revenue - refund + late_revenue đã cộng dồn trước
                "net_revenue":    "src.net_revenue + tgt.late_revenue",
                "updated_at":     "src.updated_at",
                # Giữ nguyên late_* đã ghi trước đó
                "late_revenue":   "tgt.late_revenue",
                "late_volume":    "tgt.late_volume",
                "is_late_adjusted": "tgt.is_late_adjusted",
            })
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:  # late
        # Late data: CHỈ cộng dồn vào late_revenue, late_volume
        # Không ghi đè total_revenue (giữ nguyên số liệu on-time)
        # net_revenue = total_revenue (on-time) - total_refund + late_revenue (mới)
        late_update = agg_df.select(
            "window_start", "charge_type",
            col("total_revenue").alias("late_rev_delta"),
            col("total_volume").alias("late_vol_delta"),
        )

        (
            gold_tbl.alias("tgt")
            .merge(
                late_update.alias("src"),
                "tgt.window_start = src.window_start AND tgt.charge_type = src.charge_type"
            )
            .whenMatchedUpdate(set={
                # Cộng dồn late vào đúng window cũ
                "late_revenue":     "tgt.late_revenue + src.late_rev_delta",
                "late_volume":      "tgt.late_volume  + src.late_vol_delta",
                # Cập nhật net_revenue để phản ánh late data mới
                "net_revenue":      "tgt.total_revenue - tgt.total_refund + tgt.late_revenue + src.late_rev_delta",
                "updated_at":       "current_timestamp()",
                "is_late_adjusted": "lit('Y')",
            })
            .whenNotMatchedInsertAll()  # window chưa có on-time data → insert late trước
            .execute()
        )
        n = late_update.count()
        print(f"[LATE MERGE] {gold_path.split('/')[-1]}: cộng dồn {n} windows")


def process_late_data(spark, gold_path: str, window_duration: str, batch_id: int):
    """
    Đọc silver_cdr_late dưới dạng batch, aggregate theo window_duration,
    rồi MERGE vào đúng window cũ trong Gold.

    Tại sao batch read?
    silver_cdr_late có event_time cũ (3-9 phút trước). Nếu dùng streaming,
    Gold watermark đã advance → record bị drop trước khi aggregate.
    Batch read bypass watermark, aggregate trực tiếp trên event_time thực.
    """
    try:
        late_df = spark.read.table(f"{HIVE_DB}.silver_cdr_late")
    except Exception as e:
        print(f"[WARN] silver_cdr_late chưa có data: {e}")
        return

    if late_df.rdd.isEmpty():
        return

    # Aggregate late data theo đúng window cũ của chúng
    late_agg = (
        late_df
        .groupBy(
            window(col("event_time"), window_duration),
            col("charge_type"),
        )
        .agg(
            spark_round(spark_sum(
                when(~col("is_refund"), col("call_cost_abs")).otherwise(lit(0.0))
            ), 2).alias("total_revenue"),
            spark_count("cdr_id").alias("total_volume"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            date_format(col("window.start"), "yyyy-MM-dd").alias("event_date"),
            col("charge_type"),
            col("total_revenue"),
            col("total_volume"),
        )
    )

    merge_into_gold(spark, late_agg, gold_path, source_label="late")


def make_batch_handler(spark, gold_path: str, window_duration: str):
    """
    Factory trả về foreachBatch handler cho một Gold table.
    Mỗi batch:
      1. Aggregate on-time data trong batch → MERGE vào Gold
      2. Đọc toàn bộ silver_cdr_late → aggregate → MERGE vào đúng window cũ
    """
    def handler(batch_df: DataFrame, batch_id: int):
        if batch_df.rdd.isEmpty():
            print(f"[batch {batch_id}] {window_duration} — không có on-time data")
        else:
            # On-time: aggregate batch hiện tại
            agg = aggregate_window(batch_df, window_duration)
            merge_into_gold(spark, agg, gold_path, source_label="ontime")
            n = agg.count()
            print(f"[batch {batch_id}] {window_duration} on-time: MERGE {n} windows")

        # Late data: luôn chạy mỗi batch để kịp thời cộng dồn
        process_late_data(spark, gold_path, window_duration, batch_id)

    return handler


# ── Main ───────────────────────────────────────────────────────────
def main():
    spark = (
        SparkSession.builder
        .appName("gold_revenue")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("[*] Gold Revenue job khởi động...")

    # ── Bước 1: Khởi tạo tables ──────────────────────────────────
    init_gold_table(spark, GOLD_5M_PATH,  GOLD_SCHEMA)
    init_gold_table(spark, GOLD_15M_PATH, GOLD_SCHEMA)
    ensure_hive(spark)

    # ── Bước 2: Đọc silver_cdr (on-time) ─────────────────────────
    # Chỉ đọc silver_cdr — on-time data có event_time gần now
    # silver_cdr_late được đọc riêng dạng batch trong foreachBatch
    silver_stream = (
        spark.readStream
        .table(f"{HIVE_DB}.silver_cdr")
        .withWatermark("event_time", WATERMARK_DURATION)
    )

    # ── Bước 3: 2 streaming query — 5m và 15m ────────────────────
    # Mỗi query dùng foreachBatch để:
    #   a) MERGE on-time aggregate vào Gold
    #   b) Đọc batch silver_cdr_late + MERGE vào đúng window cũ
    query_5m = (
        silver_stream.writeStream
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_5M)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .foreachBatch(make_batch_handler(spark, GOLD_5M_PATH,  "5 minutes"))
        .start()
    )

    query_15m = (
        silver_stream.writeStream
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_15M)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .foreachBatch(make_batch_handler(spark, GOLD_15M_PATH, "15 minutes"))
        .start()
    )

    print(f"[✓] Gold Revenue streaming đang chạy")
    print(f"[*] On-time  : silver_cdr → MERGE gold_5m + gold_15m")
    print(f"[*] Late data: silver_cdr_late (batch) → MERGE đúng window cũ")
    print(f"[*] Trigger  : mỗi {TRIGGER_INTERVAL}")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()