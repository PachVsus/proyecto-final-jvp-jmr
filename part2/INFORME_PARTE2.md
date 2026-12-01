# Big Data Engineering — Final Project, Part II
## Structured Streaming with PySpark: Kafka → Spark → MongoDB

ITESO — Procesamiento de Datos Masivos

> DRAFT. Remaining **[TODO]** item: final review of the Neo4j-vs-MongoDB argument in Section 1.

---

## 1. Introduction

**Team members**

| Name | Student ID |
|---|---|
| Jesus Vargas Pacheco | 750962 |
| Jose Manuel Montero Ruiz | 739487 |

**Problem statement.** An online store emits order events continuously. Operations needs, with
seconds of latency, (a) a clean, de-duplicated record of every order, (b) revenue and order KPIs per
department and per minute, (c) the cancellation rate per region over a short sliding horizon, and
(d) visibility of malformed events instead of silently losing them. Part I solved the historical
(batch) version of this problem on ≥30 GB of data; Part II processes the **same event schema**
as a live stream.

**Data produced.** JSON order events, one per Kafka message, with the 15 fields defined in Part I
(`event_id`, `event_timestamp`, `customer_id`, `product_id`, `category`, `product_name`, `quantity`,
`unit_price`, `discount_pct`, `payment_method`, `city`, `region`, `order_status`, `device`,
`source_app`). The Kafka message key is `event_id`.

**Architecture**

![High-level architecture of the streaming pipeline](evidence/01_architecture.png)

*Figure 1. Part I dataset → Python producer → Kafka topic `ecommerce-orders` (3 partitions) → Spark Structured Streaming consumer → MongoDB collections (`orders`, `sales_by_minute`, `region_activity_5m`, `dead_letter`), queried with aggregation pipelines and Mongo Express.*

The stack runs locally with Docker Compose (Kafka, MongoDB, Mongo Express and the Spark consumer):

![Containers of the stack running](evidence/02_docker_ps.png)

*Figure 2. `docker ps` showing the four project containers up (`p2-kafka`, `p2-mongo`, `p2-mongo-express`, `p2-consumer`).*

**Technologies and rationale**

| Technology | Why |
|---|---|
| Apache Kafka (KRaft, single broker in Docker) | De-facto standard durable log; partitions + offsets give replayability and the exact source `readStream.format("kafka")` expects. |
| PySpark Structured Streaming 3.5 | Same API/skills as Part I (SparkSession, DataFrame transformations); adds event-time windows, watermarks and stateful de-duplication. |
| MongoDB 7 + mongo-spark-connector 10.x | Order events are already JSON documents, so they persist without relational mapping. Windowed aggregates are also naturally documents. `replace` with `idFieldList` gives idempotent upserts, which is exactly what `foreachBatch` needs (a micro-batch can be re-executed after a failure). Aggregation pipelines provide the validation queries. |
| Docker Compose | One-command reproducible stack on any laptop. |

**Why MongoDB instead of Neo4j.** The relationships in this dataset (customer → product) are not
the analysis focus; the questions asked are per-order records and time-window aggregates, which are
document/aggregation workloads. A graph model would add Cypher/graph design effort without answering
these questions better. [TODO: adjust if the team prefers a different argument.]

---

## 2. Producer Application

File: `part2/producer/producer.py`. Pull Request: <https://github.com/PachVsus/proyecto-final-jvp-jmr/pull/1>
(contains the producer, the consumer, the validation scripts and the Docker Compose stack).

- Reads the Part I JSON Lines files (or generates events with the same schema) and sends **one Kafka
  message per event** to topic `ecommerce-orders`; key = `event_id` so all messages for one event go
  to the same partition.
- Reliability: `acks=all`, `enable.idempotence=true`, LZ4 compression, delivery callbacks counted.
- Rate control (`--rate`, drift-free scheduling) to simulate a live source.
- `--restamp` rewrites `event_timestamp` to the current time. Part I timestamps cover the last
  365 days; with an event-time watermark they would all be dropped as late data.
- Fault injection for the demo: `--duplicate-ratio` (exact re-sends) and `--corrupt-ratio`
  (truncated JSON). Malformed lines already present in the Part I data are forwarded untouched.

```bash
python producer/producer.py --input sample_data/sample_orders.jsonl --rate 20 --corrupt-ratio 0.01
```

Observed result (final run, `--rate 20 --max-events 600 --corrupt-ratio 0.02`):
`Done. sent=600 delivered=600 failed=0`.

![Producer terminal output](evidence/03_producer.png)

*Figure 3. Producer sending 600 messages to `ecommerce-orders` at 20 msg/s with 2 % injected malformed messages; every message was acknowledged (`failed=0`).*

---

## 3. Consumer Application

File: `part2/consumer/streaming_consumer.py`

**Source.** `spark.readStream.format("kafka")` with `subscribe`, `startingOffsets`,
`maxOffsetsPerTrigger` (back-pressure) and `failOnDataLoss=false`. `value` is cast to string.

**Parsing.** `from_json` with an explicit schema in PERMISSIVE mode and `columnNameOfCorruptRecord`
(same technique as Part I). Malformed or invalid messages go to `dead_letter` with a reason
(`malformed_json` or `failed_validation`), keeping their Kafka topic/partition/offset.

**Transformations on the unbounded DataFrame**

| # | Technique | Detail |
|---|---|---|
| 1 | Cleaning | Mandatory-field, quantity > 0, price ≥ 0, discount in [0, 0.5], valid timestamp (same rules as Part I). |
| 2 | Event time + watermark | `event_ts` parsed from `event_timestamp`; `withWatermark("event_ts", "2 minutes")`. |
| 3 | Stateful de-duplication | `dropDuplicates(["event_id", "event_ts"])` after the watermark, so state is bounded and expires. |
| 4 | Column derivation | `gross_amount`, `discount_amount`, `net_amount`, `is_high_value`, `order_date`, `order_hour`. |
| 5 | Stream-static join | Broadcast join with the category→department dimension (same mapping as Part I). |
| 6 | Tumbling window aggregation | `window(event_ts, "1 minute")` × department: orders, units, revenue, avg/max ticket, `approx_count_distinct(customer_id)`, high-value orders (COMPLETED only). Output mode `update`. |
| 7 | Sliding window aggregation | `window(event_ts, "5 minutes", "1 minute")` × region: orders, completed/cancelled/returned, revenue, cancellation rate. Output mode `update`. |

`approx_count_distinct` is used because exact `countDistinct` is not supported in streaming aggregations.

**Four independent streaming queries** (each with its own checkpoint under `CHECKPOINT_DIR`):
`orders` (append), `sales_by_minute` (update), `region_activity_5m` (update), `dead_letter` (append),
all with `trigger(processingTime="5 seconds")`.

Run (inside Docker, Spark 3.5.3):
```bash
spark-submit --master local[2] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 \
  streaming_consumer.py
```
![Consumer micro-batch log](evidence/04_consumer_log.png)

*Figure 4. Consumer log (filtered to the `[batch N]` lines) while the producer was running: each 5-second micro-batch upserts rows into `orders`, `sales_by_minute` and `region_activity_5m`, and writes rejected messages to `dead_letter`. The last batches show `wrote 0 rows` after the producer finished.*

The connector also prints `WARN ... Converting duplicated key ... into CaseInsensitiveStringMap`; this only means that the MongoDB connector merges write options that differ in letter case, and it does not affect the data.

---

## 4. Data Persistence (MongoDB)

**Connector.** MongoDB Spark Connector 10.4.1 (`format("mongodb")`), written from `foreachBatch`.

**Collection schema**

| Collection | `_id` | Main fields |
|---|---|---|
| `orders` | `event_id` | all event fields, `department`, `gross_amount`, `discount_amount`, `net_amount`, `is_high_value`, `order_date`, `order_hour`, `meta.kafka_timestamp`, `processed_at` |
| `sales_by_minute` | `window_start\|department` | `window_start/end`, `department`, `orders`, `units`, `revenue`, `avg_order_value`, `max_order_value`, `unique_customers`, `high_value_orders`, `updated_at` |
| `region_activity_5m` | `window_start\|region` | `window_start/end`, `region`, `orders`, `completed`, `cancelled`, `returned`, `revenue`, `cancellation_rate`, `updated_at` |
| `dead_letter` | sha256(topic, partition, offset) | `raw_value`, `reason`, `topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at` |

**Upsert and write concern.** `operationType=replace`, `idFieldList=_id`, `upsertDocument=true`;
`writeConcern.w=majority`, `writeConcern.journal=true`. Because `_id` is deterministic, replaying a
micro-batch or receiving an update-mode window again overwrites the same document instead of creating a duplicate.

**Credential management.** The connection string is read from the `MONGO_URI` environment variable,
assembled by Docker Compose from a git-ignored `.env` file (template: `.env.example`). The
application exits if it is missing; no secret is in the source code or the repository.
MongoDB runs with authentication enabled (root user created from `.env`).

**Validation queries** (`part2/validation/validate_mongo.py`), e.g. revenue by department:
```js
db.orders.aggregate([
  { $match: { order_status: "COMPLETED" } },
  { $group: { _id: "$department", orders: { $sum: 1 }, revenue: { $sum: "$net_amount" },
              avg_ticket: { $avg: "$net_amount" } } },
  { $sort: { revenue: -1 } }
])
```
Local test result (final run, after several producer executions): 2,119 documents in `orders`,
48 in `sales_by_minute`, 260 in `region_activity_5m`, 62 in `dead_letter`
(32 `failed_validation`, 30 `malformed_json`); duplicates did not create extra `orders` documents.
![Mongo Express: collections of the ecommerce database](evidence/05_mongo_express_collections.png)

*Figure 5. Mongo Express showing the four collections created by the streaming job in database `ecommerce`.*

![Document in orders](evidence/06_mongo_orders_document.png)

*Figure 6. A persisted document in `orders` (`_id` = `event_id`) with the derived fields and the department added by the join.*

![Document in dead_letter](evidence/07_mongo_dead_letter_document.png)

*Figure 7. A truncated message stored in `dead_letter` with `reason: malformed_json` and its Kafka partition and offset.*

Output of the validation script (`validate_mongo.py`), which runs aggregation pipelines over the persisted data:

![Aggregation output, sections 1 and 2](evidence/08_validation_sections_1_2.png)

*Figure 8. Document counts per collection and revenue by department (aggregation over `orders`).*

![Aggregation output, section 3](evidence/09_validation_section_3.png)

*Figure 9. Latest per-minute windows from `sales_by_minute`.*

![Aggregation output, sections 4 and 5](evidence/10_validation_sections_4_5.png)

*Figure 10. Cancellation rate by region from the 5-minute sliding windows, and dead letters grouped by reason.*

---

## 5. Presentation (live demo plan)

1. `docker compose up -d` (Kafka, MongoDB, Mongo Express) and start the consumer; show `Streaming queries started`.
2. Run the producer at 20 msg/s with `--corrupt-ratio 0.02`.
3. Show the consumer log: micro-batches writing rows.
4. Show Mongo Express / mongosh: `orders` count growing in real time; `sales_by_minute` windows updating.
5. Run `validate_mongo.py` to show aggregations over data that has just been consumed; show `dead_letter`.
6. Explain: watermark/de-dup, idempotent upsert, back-pressure.

---

## Reproducibility and limitations

- Tested locally with Docker (Kafka 3.9.0, MongoDB 7, Spark 3.5.3 with `local[2]`). The consumer was not run on an EMR cluster.
- The producer re-stamps timestamps by default; the original Part I timestamps are not preserved in live mode.
- Single-broker Kafka and standalone MongoDB are for the demo; `replication-factor 1`.
