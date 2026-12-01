#!/usr/bin/env python3
"""Part II consumer: Spark Structured Streaming  Kafka -> transformations -> MongoDB.

Pipeline
  Kafka topic (JSON order events, same schema as Part I)
    -> from_json with explicit schema (malformed JSON detected, not crashed on)
    -> Query A  "dead_letter": malformed messages kept for inspection
    -> cleaning (same rules as Part I) + event-time parsing
    -> watermark + dropDuplicates(event_id)  (bounded-state de-duplication)
    -> derived columns + stream-static join (category -> department)
    -> Query B  "orders":            upsert each valid order by event_id
    -> Query C  "sales_by_minute":   1-min tumbling windows per department
    -> Query D  "region_activity_5m": 5-min windows sliding every 1 min per region

Every query writes with foreachBatch + the MongoDB Spark Connector (10.x),
upserting on a deterministic _id, so re-processing a micro-batch after a
failure overwrites the same documents (idempotent sink).

Configuration is read from environment variables (see docker-compose.yml);
no credentials live in the code.
"""

from __future__ import annotations

import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-orders")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "5000")
MONGO_URI = os.environ.get("MONGO_URI")  # required, never hard-coded
MONGO_DB = os.getenv("MONGO_DB", "ecommerce")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "5 seconds")
WATERMARK = os.getenv("WATERMARK_DELAY", "2 minutes")
HIGH_VALUE_THRESHOLD = float(os.getenv("HIGH_VALUE_THRESHOLD", "30000"))

# Same contract as event_schema.json / Part I (without the technical _corrupt_record).
EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_timestamp", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("product_name", T.StringType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("unit_price", T.DoubleType()),
    T.StructField("discount_pct", T.DoubleType()),
    T.StructField("payment_method", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("region", T.StringType()),
    T.StructField("order_status", T.StringType()),
    T.StructField("device", T.StringType()),
    T.StructField("source_app", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),  # filled by from_json for malformed JSON
])

# Static dimension used for the stream-static join (same mapping as Part I).
CATEGORY_DEPARTMENTS = [
    ("electronics", "Technology"), ("home", "Home & Kitchen"), ("clothing", "Fashion"),
    ("beauty", "Personal Care"), ("sports", "Sports & Outdoors"), ("grocery", "Grocery"),
    ("books", "Media"), ("toys", "Toys & Games"), ("automotive", "Automotive"),
    ("office_supplies", "Office Supplies"), ("jewelry", "Accessories"), ("pet_supplies", "Pets"),
]


# --------------------------------------------------------------------------- #
# Sink helper
# --------------------------------------------------------------------------- #
def write_to_mongo(df: DataFrame, collection: str, operation: str = "replace") -> None:
    """Write one micro-batch to MongoDB.

    operation="replace": upsert-by-_id (replaces the whole document, inserts if
    absent). The DataFrame MUST carry an `_id` column. Write concern is
    majority + journaled so an acknowledged write survives a node restart.
    operation="insert": plain append (not used: a replayed batch would hit
    duplicate-key errors, so dead letters are upserted by offset hash instead).
    """
    writer = (
        df.write.format("mongodb")
        .mode("append")
        .option("connection.uri", MONGO_URI)
        .option("database", MONGO_DB)
        .option("collection", collection)
        .option("writeConcern.w", "majority")
        .option("writeConcern.journal", "true")
        .option("operationType", operation)
    )
    if operation == "replace":
        writer = writer.option("idFieldList", "_id").option("upsertDocument", "true")
    writer.save()


def make_batch_writer(collection: str, operation: str = "replace"):
    def _write(batch_df: DataFrame, batch_id: int) -> None:
        # Cache: the batch is used for both the count and the write.
        batch_df.persist()
        try:
            n = batch_df.count()
            if n:
                write_to_mongo(batch_df, collection, operation)
            print(f"[batch {batch_id}] {collection}: wrote {n} rows", flush=True)
        finally:
            batch_df.unpersist()

    return _write


# --------------------------------------------------------------------------- #
# Transformations
# --------------------------------------------------------------------------- #
def read_kafka(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_value"),
            F.col("topic"), F.col("partition"), F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )


def parse(raw: DataFrame) -> DataFrame:
    """JSON -> columns. from_json returns NULL for malformed JSON (PERMISSIVE)."""
    return raw.withColumn(
        "data",
        F.from_json(
            "raw_value", EVENT_SCHEMA,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ),
    )


def dead_letters(parsed: DataFrame) -> DataFrame:
    """Messages that are not valid JSON objects, or fail mandatory-field validation."""
    d = F.col("data")
    invalid = (
        d.isNull() | d["_corrupt_record"].isNotNull() | d["event_id"].isNull() | d["event_timestamp"].isNull()
        | d["customer_id"].isNull() | d["product_id"].isNull() | d["category"].isNull()
        | d["region"].isNull() | d["quantity"].isNull() | (d["quantity"] <= 0)
        | d["unit_price"].isNull() | (d["unit_price"] < 0)
        | d["discount_pct"].isNull() | ~d["discount_pct"].between(0.0, 0.50)
        | F.to_timestamp(d["event_timestamp"], "yyyy-MM-dd'T'HH:mm:ss'Z'").isNull()
    )
    return (
        parsed.filter(invalid)
        .select(
            F.sha2(F.concat_ws("|", "topic", "partition", "offset"), 256).alias("_id"),
            F.col("raw_value"),
            F.when(F.col("data").isNull() | F.col("data._corrupt_record").isNotNull(), F.lit("malformed_json"))
            .otherwise(F.lit("failed_validation")).alias("reason"),
            "topic", "partition", "offset", "kafka_timestamp",
            F.current_timestamp().alias("ingested_at"),
        )
    )


def valid_orders(spark: SparkSession, parsed: DataFrame) -> DataFrame:
    """Cleaning + event time + de-duplication + derivations + static join."""
    d = F.col("data")
    flat = parsed.select("data.*", "kafka_timestamp").drop("_corrupt_record")

    cleaned = (
        flat.filter(d["event_id"].isNotNull() & d["customer_id"].isNotNull()
                    & d["product_id"].isNotNull() & d["category"].isNotNull()
                    & d["region"].isNotNull() & d["event_timestamp"].isNotNull())
        .filter(F.col("quantity").isNotNull() & (F.col("quantity") > 0))
        .filter(F.col("unit_price").isNotNull() & (F.col("unit_price") >= 0))
        .filter(F.col("discount_pct").isNotNull() & F.col("discount_pct").between(0.0, 0.50))
        .withColumn("event_ts", F.to_timestamp("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        .filter(F.col("event_ts").isNotNull())
    )

    # Watermark first, then de-duplicate: Spark keeps dedup state only for
    # events newer than (max event_ts - WATERMARK), so state does not grow forever.
    deduped = (
        cleaned.withWatermark("event_ts", WATERMARK)
        .dropDuplicates(["event_id", "event_ts"])
    )

    derived = (
        deduped
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("discount_amount", F.round(F.col("gross_amount") * F.col("discount_pct"), 2))
        .withColumn("net_amount", F.round(F.col("gross_amount") - F.col("discount_amount"), 2))
        .withColumn("is_high_value", F.col("net_amount") >= F.lit(HIGH_VALUE_THRESHOLD))
        .withColumn("order_date", F.to_date("event_ts"))
        .withColumn("order_hour", F.hour("event_ts"))
    )

    category_dim = spark.createDataFrame(CATEGORY_DEPARTMENTS, ["category", "department"])
    return (
        derived.join(F.broadcast(category_dim), on="category", how="left")  # stream-static join
        .withColumn("department", F.coalesce("department", F.lit("Other")))
    )


def orders_documents(orders: DataFrame) -> DataFrame:
    """Shape the `orders` collection: one document per order, _id = event_id."""
    return orders.select(
        F.col("event_id").alias("_id"),
        "event_id", F.col("event_ts").alias("event_timestamp"),
        "customer_id", "product_id", "product_name", "category", "department",
        "quantity", "unit_price", "discount_pct",
        "gross_amount", "discount_amount", "net_amount", "is_high_value",
        "payment_method", "city", "region", "order_status", "device",
        "order_date", "order_hour",
        F.struct("kafka_timestamp").alias("meta"),
        F.current_timestamp().alias("processed_at"),
    )


def sales_by_minute(orders: DataFrame) -> DataFrame:
    """Per-minute, per-department KPIs over COMPLETED orders (tumbling window)."""
    agg = (
        orders.filter(F.col("order_status") == "COMPLETED")
        .groupBy(F.window("event_ts", "1 minute").alias("w"), "department")
        .agg(
            F.count(F.lit(1)).alias("orders"),
            F.sum("quantity").alias("units"),
            F.round(F.sum("net_amount"), 2).alias("revenue"),
            F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
            F.round(F.max("net_amount"), 2).alias("max_order_value"),
            F.approx_count_distinct("customer_id").alias("unique_customers"),
            F.sum(F.col("is_high_value").cast("int")).alias("high_value_orders"),
        )
    )
    return agg.select(
        F.concat_ws("|", F.date_format("w.start", "yyyy-MM-dd'T'HH:mm:ss"), "department").alias("_id"),
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
        "department", "orders", "units", "revenue", "avg_order_value",
        "max_order_value", "unique_customers", "high_value_orders",
        F.current_timestamp().alias("updated_at"),
    )


def region_activity_5m(orders: DataFrame) -> DataFrame:
    """5-minute windows sliding every minute per region, with a cancellation rate."""
    agg = (
        orders.groupBy(F.window("event_ts", "5 minutes", "1 minute").alias("w"), "region")
        .agg(
            F.count(F.lit(1)).alias("orders"),
            F.sum(F.when(F.col("order_status") == "COMPLETED", 1).otherwise(0)).alias("completed"),
            F.sum(F.when(F.col("order_status") == "CANCELLED", 1).otherwise(0)).alias("cancelled"),
            F.sum(F.when(F.col("order_status") == "RETURNED", 1).otherwise(0)).alias("returned"),
            F.round(F.sum(F.when(F.col("order_status") == "COMPLETED", F.col("net_amount")).otherwise(0.0)), 2)
            .alias("revenue"),
        )
        .withColumn("cancellation_rate", F.round(F.col("cancelled") / F.col("orders"), 4))
    )
    return agg.select(
        F.concat_ws("|", F.date_format("w.start", "yyyy-MM-dd'T'HH:mm:ss"), "region").alias("_id"),
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
        "region", "orders", "completed", "cancelled", "returned", "revenue", "cancellation_rate",
        F.current_timestamp().alias("updated_at"),
    )


# --------------------------------------------------------------------------- #
# Wiring
# --------------------------------------------------------------------------- #
def start_query(df: DataFrame, name: str, collection: str, mode: str, operation: str = "replace"):
    return (
        df.writeStream
        .queryName(name)
        .outputMode(mode)
        .foreachBatch(make_batch_writer(collection, operation))
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{name}")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


def main() -> None:
    if not MONGO_URI:
        sys.exit("MONGO_URI is not set. Provide it via the environment (see .env.example).")

    spark = (
        SparkSession.builder.appName("FinalProject-Part2-Streaming-Consumer")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    parsed = parse(read_kafka(spark))
    orders = valid_orders(spark, parsed)

    queries = [
        start_query(dead_letters(parsed), "dead_letter", "dead_letter", "append"),
        start_query(orders_documents(orders), "orders", "orders", "append"),
        start_query(sales_by_minute(orders), "sales_by_minute", "sales_by_minute", "update"),
        start_query(region_activity_5m(orders), "region_activity_5m", "region_activity_5m", "update"),
    ]
    print("Streaming queries started: " + ", ".join(q.name for q in queries), flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
