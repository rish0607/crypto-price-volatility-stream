"""Watermarked event-time windows and spike detection using Spark Structured Streaming."""
import os

import psycopg
from pyspark.sql import SparkSession, functions as F, types as T

BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "market-ticks")
DLQ_TOPIC = f"{TOPIC}-dlq"
CLEAN_TOPIC = f"{TOPIC}-clean"
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://market:market@localhost:5432/market")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark-checkpoint/market-windows")
WATERMARK = os.getenv("WATERMARK_DELAY", "20 seconds")
WINDOW = os.getenv("WINDOW_DURATION", "1 minute")
SLIDE = os.getenv("WINDOW_SLIDE", "10 seconds")
SPIKE_THRESHOLD = float(os.getenv("SPIKE_THRESHOLD_PCT", "1.5"))
SCHEMA = T.StructType([
    T.StructField("symbol", T.StringType()), T.StructField("trade_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()), T.StructField("price", T.DoubleType()),
])


def save_windows(batch, batch_id: int) -> None:
    rows = batch.collect()
    if not rows:
        return
    sql = """INSERT INTO market_windows
      (window_start, window_end, symbol, trade_count, avg_price, min_price, max_price, last_price, volatility_pct, is_spike)
      VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
      ON CONFLICT (window_start, window_end, symbol) DO UPDATE SET
        trade_count=EXCLUDED.trade_count, avg_price=EXCLUDED.avg_price,
        min_price=EXCLUDED.min_price, max_price=EXCLUDED.max_price,
        last_price=EXCLUDED.last_price, volatility_pct=EXCLUDED.volatility_pct,
        is_spike=EXCLUDED.is_spike, updated_at=now()"""
    with psycopg.connect(DATABASE_URL) as conn, conn.cursor() as cur:
        cur.executemany(sql, [(r.window_start, r.window_end, r.symbol, r.trade_count,
            r.avg_price, r.min_price, r.max_price, r.last_price, r.volatility_pct, r.is_spike) for r in rows])
        conn.commit()
    print(f"batch={batch_id} upserted {len(rows)} windows", flush=True)


def save_bad_records(batch, batch_id: int) -> None:
    rows = batch.collect()
    if not rows:
        return
    with psycopg.connect(DATABASE_URL) as conn, conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO dead_letter_events (kafka_topic,kafka_partition,kafka_offset,raw_value,error)
               VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            [(r.topic, r.partition, r.offset, r.raw_value, r.error) for r in rows],
        )
        conn.commit()
    print(f"batch={batch_id} recorded {len(rows)} malformed events", flush=True)


def main() -> None:
    spark = SparkSession.builder.appName("crypto-price-volatility").config("spark.sql.shuffle.partitions", "2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKERS)
              .option("subscribe", f"{TOPIC},{DLQ_TOPIC}").option("startingOffsets", "earliest")
              .option("failOnDataLoss", "false").load())
    decoded = source.select("topic", "partition", "offset", F.col("value").cast("string").alias("raw_value"))
    decoded = decoded.withColumn("parsed", F.from_json("raw_value", SCHEMA))
    bad = decoded.filter(
        F.col("parsed").isNull() | F.col("parsed.symbol").isNull() | F.col("parsed.trade_id").isNull() |
        F.col("parsed.event_time").isNull() | F.col("parsed.price").isNull() | (F.col("parsed.price") <= 0)
    ).select("topic", "partition", "offset", "raw_value", F.lit("invalid JSON or required field/price").alias("error"))
    bad_query = bad.writeStream.foreachBatch(save_bad_records).option("checkpointLocation", CHECKPOINT_DIR + "-dlq").queryName("malformed-event-writer").start()

    good = decoded.filter(F.col("parsed").isNotNull()).select("parsed.*").filter(
        F.col("symbol").isNotNull() & F.col("trade_id").isNotNull() & F.col("event_time").isNotNull() &
        F.col("price").isNotNull() & (F.col("price") > 0)
    )
    deduped = good.withWatermark("event_time", WATERMARK).dropDuplicatesWithinWatermark(["symbol", "trade_id"])
    clean_records = deduped.select(
        F.concat_ws(":", "symbol", "trade_id").cast("string").alias("key"),
        F.to_json(F.struct("symbol", "trade_id", "event_time", "price")).cast("string").alias("value"),
    )
    dedupe_query = (clean_records.writeStream.format("kafka").outputMode("append")
                    .option("kafka.bootstrap.servers", BROKERS).option("topic", CLEAN_TOPIC)
                    .option("checkpointLocation", CHECKPOINT_DIR + "-dedupe")
                    .queryName("trade-deduplication").start())

    clean_source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKERS)
                    .option("subscribe", CLEAN_TOPIC).option("startingOffsets", "earliest")
                    .option("failOnDataLoss", "false").load())
    clean = clean_source.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("event"))
    clean = clean.select("event.*").filter(F.col("event_time").isNotNull())
    clean = clean.withWatermark("event_time", WATERMARK)
    windows = clean.groupBy(F.window("event_time", WINDOW, SLIDE), "symbol").agg(
        F.count("*").alias("trade_count"), F.avg("price").alias("avg_price"),
        F.min("price").alias("min_price"), F.max("price").alias("max_price"),
        F.max_by("price", "event_time").alias("last_price"),
    ).withColumn("volatility_pct", (F.col("max_price") - F.col("min_price")) / F.col("avg_price") * 100)
    windows = windows.withColumn("is_spike", F.col("volatility_pct") >= F.lit(SPIKE_THRESHOLD)).select(
        F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
        "symbol", "trade_count", "avg_price", "min_price", "max_price", "last_price", "volatility_pct", "is_spike",
    )
    window_query = (windows.writeStream.outputMode("append").foreachBatch(save_windows)
                    .option("checkpointLocation", CHECKPOINT_DIR).queryName("crypto-market-windows").start())
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
