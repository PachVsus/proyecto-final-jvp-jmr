# Ingeniería de Big Data — Proyecto Final, Parte II
## Structured Streaming con PySpark: Kafka → Spark → MongoDB

ITESO — Procesamiento de Datos Masivos

> BORRADOR. Los puntos marcados como **[PENDIENTE]** requieren datos o evidencia reales del equipo
> (matrícula, enlace del PR, capturas). No insertar capturas simuladas.
> Nota: la rúbrica indica que el PDF entregable debe estar **en inglés**; esta versión es de apoyo
> para estudio y exposición. La versión para entregar es `INFORME_PARTE2.md`.

---

## 1. Introducción

**Integrantes del equipo**

| Nombre | Matrícula |
|---|---|
| Jesus Vargas Pacheco | 750962 |
| Jose Manuel Montero Ruiz | [PENDIENTE] |

**Planteamiento del problema.** Una tienda en línea emite eventos de pedidos de forma continua.
Operaciones necesita, con latencia de segundos: (a) un registro limpio y sin duplicados de cada
pedido, (b) indicadores de ingresos y pedidos por departamento y por minuto, (c) la tasa de
cancelación por región en un horizonte corto deslizante, y (d) visibilidad de los eventos
malformados en lugar de perderlos en silencio. La Parte I resolvió la versión histórica (batch) de
este problema con ≥30 GB de datos; la Parte II procesa el **mismo esquema de eventos** como un
flujo en vivo.

**Datos producidos.** Eventos JSON de pedidos, uno por mensaje de Kafka, con los 15 campos definidos
en la Parte I (`event_id`, `event_timestamp`, `customer_id`, `product_id`, `category`,
`product_name`, `quantity`, `unit_price`, `discount_pct`, `payment_method`, `city`, `region`,
`order_status`, `device`, `source_app`). La llave del mensaje de Kafka es `event_id`.

**Arquitectura**

```mermaid
flowchart LR
    P[Dataset de la Parte I<br/>JSON Lines] --> PR[Productor<br/>Python + confluent-kafka]
    PR -->|1 mensaje / evento, key=event_id| K[(Tópico Kafka<br/>ecommerce-orders<br/>3 particiones)]
    K --> S[Spark Structured Streaming<br/>consumidor PySpark]
    S -->|foreachBatch upsert| M1[(MongoDB<br/>orders)]
    S -->|foreachBatch upsert| M2[(MongoDB<br/>sales_by_minute)]
    S -->|foreachBatch upsert| M3[(MongoDB<br/>region_activity_5m)]
    S -->|foreachBatch| M4[(MongoDB<br/>dead_letter)]
    M1 & M2 & M3 & M4 --> V[Consultas de agregación<br/>Mongo Express]
```
*[PENDIENTE: exportar este diagrama como imagen para el PDF.]*

**Tecnologías y justificación**

| Tecnología | Por qué |
|---|---|
| Apache Kafka (KRaft, un solo broker en Docker) | Estándar de facto como log durable; las particiones y offsets permiten reprocesar y es la fuente exacta que espera `readStream.format("kafka")`. |
| PySpark Structured Streaming 3.5 | Misma API y conocimientos de la Parte I (SparkSession, transformaciones de DataFrame); agrega ventanas por tiempo de evento, watermarks y deduplicación con estado. |
| MongoDB 7 + mongo-spark-connector 10.x | Los eventos ya son documentos JSON, así que se persisten sin mapeo relacional; los agregados por ventana también son naturalmente documentos. `replace` con `idFieldList` da upserts idempotentes, justo lo que necesita `foreachBatch` (un micro-batch puede reejecutarse tras una falla). Los pipelines de agregación sirven como consultas de validación. |
| Docker Compose | Entorno reproducible con un solo comando en cualquier laptop. |

**Por qué MongoDB y no Neo4j.** Las relaciones del dataset (cliente → producto) no son el foco del
análisis; las preguntas son registros por pedido y agregados por ventana de tiempo, que son cargas
de trabajo de documentos y agregaciones. Un modelo de grafos añadiría esfuerzo de diseño y de Cypher
sin responder mejor estas preguntas. [PENDIENTE: ajustar si el equipo prefiere otro argumento.]

---

## 2. Aplicación Productora

Archivo: `part2/producer/producer.py`. Pull Request: <https://github.com/PachVsus/proyecto-final-jvp-jmr/pull/1>
(contiene el productor, el consumidor, los scripts de validación y el stack de Docker Compose).

- Lee los archivos JSON Lines de la Parte I (o genera eventos con el mismo esquema) y envía **un
  mensaje de Kafka por evento** al tópico `ecommerce-orders`; llave = `event_id`, de modo que todos
  los mensajes de un mismo evento caen en la misma partición.
- Confiabilidad: `acks=all`, `enable.idempotence=true`, compresión LZ4, conteo de confirmaciones de entrega.
- Control de tasa (`--rate`, programación sin deriva) para simular una fuente en vivo.
- `--restamp` reescribe `event_timestamp` a la hora actual. Las marcas de tiempo de la Parte I cubren
  los últimos 365 días; con un watermark por tiempo de evento serían descartadas como datos tardíos.
- Inyección de fallas para la demo: `--duplicate-ratio` (reenvíos idénticos) y `--corrupt-ratio`
  (JSON truncado). Las líneas malformadas que ya trae la Parte I se reenvían sin modificar.

```bash
python producer/producer.py --input sample_data/sample_orders.jsonl --rate 20 --corrupt-ratio 0.01
```

Resultado observado (corrida final, `--rate 20 --max-events 600 --corrupt-ratio 0.02`):
`Done. sent=600 delivered=600 failed=0`. **[PENDIENTE: captura de la terminal del productor.]**

---

## 3. Aplicación Consumidora

Archivo: `part2/consumer/streaming_consumer.py`

**Fuente.** `spark.readStream.format("kafka")` con `subscribe`, `startingOffsets`,
`maxOffsetsPerTrigger` (control de contrapresión) y `failOnDataLoss=false`. El campo `value` se
convierte a string.

**Parseo.** `from_json` con esquema explícito en modo PERMISSIVE y `columnNameOfCorruptRecord`
(misma técnica de la Parte I). Los mensajes malformados o inválidos van a `dead_letter` con un motivo
(`malformed_json` o `failed_validation`), conservando su tópico, partición y offset de Kafka.

**Transformaciones sobre el DataFrame sin límite (unbounded)**

| # | Técnica | Detalle |
|---|---|---|
| 1 | Limpieza | Campos obligatorios, quantity > 0, precio ≥ 0, descuento en [0, 0.5], marca de tiempo válida (mismas reglas de la Parte I). |
| 2 | Tiempo de evento + watermark | `event_ts` se obtiene de `event_timestamp`; `withWatermark("event_ts", "2 minutes")`. |
| 3 | Deduplicación con estado | `dropDuplicates(["event_id", "event_ts"])` después del watermark, de modo que el estado está acotado y expira. |
| 4 | Derivación de columnas | `gross_amount`, `discount_amount`, `net_amount`, `is_high_value`, `order_date`, `order_hour`. |
| 5 | Join stream-estático | Join con broadcast contra la dimensión categoría→departamento (mismo mapeo de la Parte I). |
| 6 | Agregación por ventana tumbling | `window(event_ts, "1 minute")` × departamento: pedidos, unidades, ingresos, ticket promedio/máximo, `approx_count_distinct(customer_id)`, pedidos de alto valor (solo COMPLETED). Modo de salida `update`. |
| 7 | Agregación por ventana deslizante | `window(event_ts, "5 minutes", "1 minute")` × región: pedidos, completados/cancelados/devueltos, ingresos, tasa de cancelación. Modo de salida `update`. |

Se usa `approx_count_distinct` porque `countDistinct` exacto no está soportado en agregaciones de streaming.

**Cuatro queries de streaming independientes** (cada una con su propio checkpoint en `CHECKPOINT_DIR`):
`orders` (append), `sales_by_minute` (update), `region_activity_5m` (update) y `dead_letter` (append),
todas con `trigger(processingTime="5 seconds")`.

Ejecución (dentro de Docker, Spark 3.5.3):
```bash
spark-submit --master local[2] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 \
  streaming_consumer.py
```
**[PENDIENTE: captura de las líneas de log de micro-batches `[batch N] orders: wrote K rows` y/o de la pestaña Structured Streaming de Spark UI.]**

---

## 4. Persistencia de Datos (MongoDB)

**Conector.** MongoDB Spark Connector 10.4.1 (`format("mongodb")`), escribiendo desde `foreachBatch`.

**Esquema de colecciones**

| Colección | `_id` | Campos principales |
|---|---|---|
| `orders` | `event_id` | todos los campos del evento, `department`, `gross_amount`, `discount_amount`, `net_amount`, `is_high_value`, `order_date`, `order_hour`, `meta.kafka_timestamp`, `processed_at` |
| `sales_by_minute` | `window_start\|department` | `window_start/end`, `department`, `orders`, `units`, `revenue`, `avg_order_value`, `max_order_value`, `unique_customers`, `high_value_orders`, `updated_at` |
| `region_activity_5m` | `window_start\|region` | `window_start/end`, `region`, `orders`, `completed`, `cancelled`, `returned`, `revenue`, `cancellation_rate`, `updated_at` |
| `dead_letter` | sha256(topic, partition, offset) | `raw_value`, `reason`, `topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at` |

**Upsert y write concern.** `operationType=replace`, `idFieldList=_id`, `upsertDocument=true`;
`writeConcern.w=majority`, `writeConcern.journal=true`. Como el `_id` es determinista, reprocesar un
micro-batch o recibir de nuevo una ventana en modo update sobrescribe el mismo documento en lugar de
crear un duplicado.

**Manejo de credenciales.** La cadena de conexión se lee de la variable de entorno `MONGO_URI`,
armada por Docker Compose a partir de un archivo `.env` ignorado por git (plantilla: `.env.example`).
La aplicación termina si falta; no hay secretos en el código ni en el repositorio. MongoDB corre con
autenticación habilitada (usuario root creado desde `.env`).

**Consultas de validación** (`part2/validation/validate_mongo.py`), por ejemplo ingresos por departamento:
```js
db.orders.aggregate([
  { $match: { order_status: "COMPLETED" } },
  { $group: { _id: "$department", orders: { $sum: 1 }, revenue: { $sum: "$net_amount" },
              avg_ticket: { $avg: "$net_amount" } } },
  { $sort: { revenue: -1 } }
])
```
Resultado de la prueba local (corrida final, tras varias ejecuciones del productor): 2,119
documentos en `orders`, 48 en `sales_by_minute`, 260 en `region_activity_5m`, 62 en `dead_letter`
(32 `failed_validation`, 30 `malformed_json`); los duplicados no crearon documentos extra en `orders`.
**[PENDIENTE: captura de Mongo Express y de la salida de las agregaciones de la corrida final.]**

---

## 5. Presentación (plan de la demo en vivo)

1. `docker compose up -d` (Kafka, MongoDB, Mongo Express) e iniciar el consumidor; mostrar `Streaming queries started`.
2. Ejecutar el productor a 20 msg/s con `--corrupt-ratio 0.02`.
3. Mostrar el log del consumidor: micro-batches escribiendo filas.
4. Mostrar Mongo Express / mongosh: el conteo de `orders` creciendo en tiempo real; las ventanas de `sales_by_minute` actualizándose.
5. Ejecutar `validate_mongo.py` para mostrar agregaciones sobre datos recién consumidos; mostrar `dead_letter`.
6. Explicar: watermark/deduplicación, upsert idempotente, contrapresión.

---

## Reproducibilidad y limitaciones

- Probado localmente con Docker (Kafka 3.9.0, MongoDB 7, Spark 3.5.3 con `local[2]`). El consumidor no se ejecutó en un clúster EMR.
- El productor reescribe las marcas de tiempo por defecto; las originales de la Parte I no se conservan en modo en vivo.
- Kafka de un solo broker y MongoDB standalone son para la demo; `replication-factor 1`.
