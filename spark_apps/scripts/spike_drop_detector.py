"""
spike_drop_detector.py — Spike/Drop Detection Job (Silver → Alerts)
====================================================================
Đọc từ  : telecom.silver_cdr (on-time, đã clean)
Ghi vào : telecom.alerts (Delta table riêng)

Changelog:
- [FIX #1] Sửa join timestamp: thay .cast("long") - 5*60 → expr INTERVAL
           Lý do: cast("long") trả về nanoseconds, trừ 300 cho kết quả sai hoàn toàn
- [FIX #2] Snapshot dùng mode("append") thay vì mode("overwrite")
           Lý do: overwrite xóa prev mỗi batch → không bao giờ có dữ liệu để so sánh
- [FIX #3] Lag join đồng bộ với WINDOW_DURATION thay vì hardcode 5 phút
           Lý do: window 1m nhưng lag 5m → bỏ qua 4 window giữa
- [FIX #4] Snapshot được ghi TRƯỚC khi join để batch đầu tiên không bị skip
- [FIX #5] Thêm vacuum snapshot định kỳ để tránh phình bộ nhớ
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, window, sum as spark_sum, count as spark_count,
    when, lit, current_timestamp, round as spark_round,
    concat_ws, sha2, expr,                              # [FIX #1] thêm expr
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType, TimestampType,
)
from delta.tables import DeltaTable

# ── Paths ─────────────────────────────────────────────────────────────────────
ALERTS_PATH       = "s3a://lakehouse/alerts/cdr"
CHECKPOINT_ALERTS = "s3a://lakehouse/_checkpoints/spike_drop_detector"
SNAPSHOT_PATH     = "s3a://lakehouse/_internal/window_snapshot/cdr"

# ── Tuning ────────────────────────────────────────────────────────────────────
TRIGGER_INTERVAL   = "3 minutes"   # test: 3m  | prod: 60s
WATERMARK_DURATION = "5 minutes"   # test: 5m  | prod: 2 minutes
WINDOW_DURATION    = "1 minute"    # test: 1m  | prod: 5 minutes
SPIKE_THRESHOLD    = 0.05          # +30%
DROP_THRESHOLD     = 0.05         # -30%

# Ngưỡng tuyệt đối để tránh False Positive lúc thấp điểm
MIN_VOLUME_THRESHOLD  = 5         # Phải có ít nhất 50 cuộc gọi mới tính % lệch
MIN_REVENUE_THRESHOLD = 50.0      # Phải có ít nhất 500 cước mới tính % lệch

SNAPSHOT_RETAIN_WINDOWS = 2        # Chỉ cần prev + cur là đủ

# Parse WINDOW_DURATION → giây (dùng cho prune)
_wm = __import__('re').match(r'(\d+)\s*minutes?', WINDOW_DURATION)
WINDOW_SECONDS = int(_wm.group(1)) * 60 if _wm else int(WINDOW_DURATION.split()[0])

HIVE_DB = "telecom"

# ── Alert schema ──────────────────────────────────────────────────────────────
ALERTS_SCHEMA = StructType([
    StructField("alert_id",         StringType(),    False),
    StructField("window_start",     TimestampType(), False),
    StructField("window_end",       TimestampType(), False),
    StructField("charge_type",      StringType(),    False),
    StructField("alert_type",       StringType(),    False),
    StructField("metric",           StringType(),    False),
    StructField("current_value",    DoubleType(),    True),
    StructField("previous_value",   DoubleType(),    True),
    StructField("pct_change",       DoubleType(),    True),
    StructField("detected_at",      TimestampType(), True),
])


def init_alerts_table(spark):
    if not DeltaTable.isDeltaTable(spark, ALERTS_PATH):
        print(f"[*] Khởi tạo alerts table tại: {ALERTS_PATH}")
        (
            spark.createDataFrame([], ALERTS_SCHEMA)
            .write.format("delta").mode("overwrite")
            .partitionBy("alert_type")
            .save(ALERTS_PATH)
        )
        print(f"[✓] Đã tạo _delta_log tại: {ALERTS_PATH}")


def register_hive(spark):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {HIVE_DB}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {HIVE_DB}.alerts
        USING DELTA LOCATION '{ALERTS_PATH}'
    """)
    print(f"[✓] Hive table đã đăng ký: {HIVE_DB}.alerts → {ALERTS_PATH}")


def detect_and_write(batch_df: DataFrame, batch_id: int, spark: SparkSession):
    if batch_df.rdd.isEmpty():
        print(f"[batch {batch_id}] Không có dữ liệu, bỏ qua.")
        return

    # ── [FIX #4] Ghi snapshot TRƯỚC để batch đầu tiên có dữ liệu ──────────────
    # Dùng append để giữ lại các window cũ cho join
    (
        batch_df.write
        .format("delta")
        .mode("append")                                 # [FIX #2] append, không overwrite
        .option("mergeSchema", "true")
        .save(SNAPSHOT_PATH)
    )

    # Prune snapshot: chỉ giữ 2 window gần nhất per charge_type
    # Dùng MERGE thay vì vacuum (vacuum(0) throw lỗi retention < 168h)
    if DeltaTable.isDeltaTable(spark, SNAPSHOT_PATH):
        try:
            snap_tbl = DeltaTable.forPath(spark, SNAPSHOT_PATH)
            # Xóa row cũ hơn prev window (chỉ cần cur + prev)
            snap_tbl.delete(
                col("window_start") < expr(
                    f"current_timestamp() - INTERVAL {SNAPSHOT_RETAIN_WINDOWS + 1} * {WINDOW_SECONDS} SECONDS"
                )
            )
        except Exception as e:
            print(f"[WARN] Prune snapshot không ảnh hưởng logic: {e}")

    # ── 1. Đọc snapshot (bao gồm cả batch hiện tại vừa append) ────────────────
    try:
        snapshot_df = spark.read.format("delta").load(SNAPSHOT_PATH)
    except Exception as e:
        print(f"[batch {batch_id}] Chưa có snapshot, bỏ qua detect: {e}")
        return

    # ── 2. Join tìm window liền trước ─────────────────────────────────────────
    # [FIX #1] Dùng expr INTERVAL thay vì cast("long") - N*60
    # [FIX #3] Lag khớp với WINDOW_DURATION thay vì hardcode 5 phút
    current_df = batch_df.alias("cur")
    prev_df    = snapshot_df.alias("prev")

    # Parse WINDOW_DURATION sang giây để tránh SQL INTERVAL syntax fragile
    # "1 minute" → 60, "5 minutes" → 300
    import re as _re
    _m = _re.match(r"(\d+)\s*minutes?", WINDOW_DURATION)
    _window_sec = int(_m.group(1)) * 60 if _m else int(_re.match(r"(\d+)", WINDOW_DURATION).group(1))

    compared_df = current_df.join(
        prev_df,
        on=(
            (col("cur.charge_type") == col("prev.charge_type")) &
            (col("prev.window_start") == expr(
                f"cur.window_start - INTERVAL {_window_sec} SECONDS"
            ))
        ),
        how="left"
    )

    # ── 3. Tính toán % lệch ───────────────────────────────────────────────────
    detected_df = compared_df.select(
        col("cur.window_start"), col("cur.window_end"), col("cur.charge_type"),
        col("cur.total_revenue").alias("cur_revenue"),
        col("prev.total_revenue").alias("prev_revenue"),
        col("cur.total_volume").alias("cur_volume"),
        col("prev.total_volume").alias("prev_volume"),
    ).withColumn(
        "revenue_pct_change",
        when(
            col("prev_revenue").isNotNull() & (col("prev_revenue") != 0),
            spark_round((col("cur_revenue") - col("prev_revenue")) / col("prev_revenue") * 100, 2)
        ).otherwise(lit(None).cast(DoubleType()))
    ).withColumn(
        "volume_pct_change",
        when(
            col("prev_volume").isNotNull() & (col("prev_volume") != 0),
            spark_round((col("cur_volume") - col("prev_volume")) / col("prev_volume") * 100, 2)
        ).otherwise(lit(None).cast(DoubleType()))
    )

    spike_pct = SPIKE_THRESHOLD * 100
    drop_pct  = -DROP_THRESHOLD * 100
    now_ts    = current_timestamp()

    def _build_alert_df(metric: str, cur_col: str, prev_col: str, pct_col: str, min_threshold: float):
        return (
            detected_df
            .filter(col(pct_col).isNotNull())
            .filter(
                (col(cur_col) >= min_threshold) | (col(prev_col) >= min_threshold)
            )
            .filter(
                (col(pct_col) > spike_pct) | (col(pct_col) < drop_pct)
            )
            .withColumn("alert_type", when(col(pct_col) > spike_pct, lit("SPIKE")).otherwise(lit("DROP")))
            .withColumn("metric",         lit(metric))
            .withColumn("current_value",  col(cur_col).cast(DoubleType()))
            .withColumn("previous_value", col(prev_col).cast(DoubleType()))
            .withColumn("pct_change",     col(pct_col))
            .withColumn("detected_at",    now_ts)
            .withColumn("alert_id",
                sha2(concat_ws("|",
                    col("window_start").cast("string"),
                    col("charge_type"),
                    lit(metric),
                    col("alert_type"),
                ), 256)
            )
            .select(
                "alert_id", "window_start", "window_end", "charge_type",
                "alert_type", "metric", "current_value", "previous_value",
                "pct_change", "detected_at",
            )
        )

    revenue_alerts = _build_alert_df("revenue", "cur_revenue", "prev_revenue", "revenue_pct_change", MIN_REVENUE_THRESHOLD)
    volume_alerts  = _build_alert_df("volume",  "cur_volume",  "prev_volume",  "volume_pct_change",  MIN_VOLUME_THRESHOLD)

    alerts_df   = revenue_alerts.unionByName(volume_alerts)
    alert_count = alerts_df.count()

    # ── 4. Ghi Alert (Merge — idempotent) ─────────────────────────────────────
    if alert_count > 0:
        if DeltaTable.isDeltaTable(spark, ALERTS_PATH):
            delta_tbl = DeltaTable.forPath(spark, ALERTS_PATH)
            (
                delta_tbl.alias("tgt")
                .merge(alerts_df.alias("src"), "tgt.alert_id = src.alert_id")
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            alerts_df.write.format("delta").partitionBy("alert_type").save(ALERTS_PATH)

        print(f"\n[batch {batch_id}] {'='*56}")
        print(f"  ⚡ Phát hiện {alert_count} alert(s):")
        alerts_df.select("alert_type", "metric", "charge_type", "window_start", "pct_change").show(truncate=False)
    else:
        print(f"[batch {batch_id}] Không có alert (prev_match={snapshot_df.count()} rows trong snapshot).")


def main():
    spark = SparkSession.builder.appName("spike_drop_detector").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    init_alerts_table(spark)
    register_hive(spark)

    silver_stream = (
        spark.readStream
        .table(f"{HIVE_DB}.silver_cdr")
        .withWatermark("event_time", WATERMARK_DURATION)
    )

    windowed_df = (
        silver_stream
        .groupBy(
            window(col("event_time"), WINDOW_DURATION),
            col("charge_type"),
        )
        .agg(
            spark_round(spark_sum("call_cost_abs"), 2).alias("total_revenue"),
            spark_count("cdr_id").alias("total_volume"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("charge_type"),
            col("total_revenue"),
            col("total_volume"),
        )
    )

    alert_query = (
        windowed_df.writeStream
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_ALERTS)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .foreachBatch(lambda df, bid: detect_and_write(df, bid, spark))
        .start()
    )

    print(f"[✓] Spike/Drop Detector đang chạy")
    print(f"[*] Watermark : {WATERMARK_DURATION} | Window: {WINDOW_DURATION}")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()