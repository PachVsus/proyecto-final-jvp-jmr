# Parte II — Structured Streaming (Kafka → Spark → MongoDB)

```
producer.py ──► Kafka topic ecommerce-orders ──► Spark Structured Streaming ──► MongoDB
 (Parte I data)        (3 particiones)            (streaming_consumer.py)        orders
                                                                                 sales_by_minute
                                                                                 region_activity_5m
                                                                                 dead_letter
```

## Requisitos
Docker Desktop, Python 3.10+ (solo para el productor y la validación).

## Puesta en marcha

```powershell
cd part2
copy .env.example .env            # edita MONGO_PASSWORD
docker compose up -d kafka kafka-init mongo mongo-express
docker compose --profile consumer up -d consumer
docker logs -f p2-consumer        # espera "Streaming queries started"

py -m venv .venv ; .\.venv\Scripts\Activate.ps1
pip install -r producer\requirements.txt -r validation\requirements.txt
python producer\producer.py --input sample_data\sample_orders.jsonl --rate 20 --corrupt-ratio 0.01
python validation\validate_mongo.py
```

- Mongo Express (UI para capturas): http://localhost:8081
- Para repetir la demo desde cero: `docker compose down -v` (borra datos y checkpoints).
- Para reprocesar el tópico completo: `STARTING_OFFSETS=earliest` en `.env` **y** checkpoints limpios.

## Productor (`producer/producer.py`)
- Lee JSONL de la Parte I (archivo o carpeta) y envía **un mensaje por línea** (key = `event_id`).
  Sin `--input` genera eventos con el mismo esquema.
- `--restamp` (por defecto): reescribe `event_timestamp` a "ahora". Los datos de la Parte I
  abarcan 365 días; con watermark serían descartados como tardíos.
- `--duplicate-ratio` reenvía mensajes idénticos (prueba la deduplicación);
  `--corrupt-ratio` envía JSON truncado (prueba el dead-letter). Las líneas corruptas del archivo
  de la Parte I también se reenvían tal cual.
- `acks=all` + `enable.idempotence=true`.
- Para datos reales de S3: `aws s3 cp s3://BUCKET/final-project/raw/ecommerce_orders/part-00000.json .`
  y pasar el archivo a `--input`.

## Consumidor (`consumer/streaming_consumer.py`)
| Query | Modo | Qué hace | Colección (`_id`) |
|---|---|---|---|
| `orders` | append | Limpieza, event time, watermark 2 min + `dropDuplicates`, columnas derivadas, join estático categoría→departamento | `orders` (`event_id`) |
| `sales_by_minute` | update | Ventana tumbling 1 min por departamento (órdenes COMPLETED) | `sales_by_minute` (`window_start|department`) |
| `region_activity_5m` | update | Ventana deslizante 5 min / 1 min por región, tasa de cancelación | `region_activity_5m` (`window_start|region`) |
| `dead_letter` | append | JSON malformado o que no pasa validación | `dead_letter` (hash de topic/partition/offset) |

Todas escriben con `foreachBatch` y el MongoDB Spark Connector 10.x usando `operationType=replace`,
`idFieldList=_id` (upsert) y `writeConcern.w=majority`, `journal=true`. Un micro-batch reintentado
sobrescribe los mismos documentos (sink idempotente).

Credenciales: solo por variables de entorno (`.env`, ignorado por git); el código falla si falta `MONGO_URI`.

## Validación
`python validation/validate_mongo.py` ejecuta pipelines de agregación; también puedes usar mongosh:

```powershell
docker exec -it p2-mongo mongosh -u spark_app -p <password> --authenticationDatabase admin ecommerce
```
```js
db.orders.aggregate([
  {$match: {order_status: "COMPLETED"}},
  {$group: {_id: "$department", revenue: {$sum: "$net_amount"}, orders: {$sum: 1}}},
  {$sort: {revenue: -1}}
])
```

## Demo en vivo (guion de ~5 min)
1. Terminal 1: `docker logs -f p2-consumer` (mostrar los `[batch N] ... wrote K rows`).
2. Terminal 2: `python producer\producer.py --rate 20 --corrupt-ratio 0.02`.
3. Navegador: Mongo Express → `ecommerce.orders` y refrescar mientras crece el conteo.
4. Terminal 3: `python validation\validate_mongo.py` (agregaciones sobre datos recién consumidos).
5. Mostrar `dead_letter` (mensajes truncados) y cómo los duplicados no aumentan `orders`.

## Nota sobre el repo de la Parte I
Varios archivos de la Parte I tienen contenido que no corresponde al nombre (p. ej. `event_schema.json`
contiene 1200 líneas de datos, `part-00000.json` contiene `generate_dataset.py`,
`s3_bucket_policy_template.json` contiene `spark_batch_pipeline.py`). La muestra se copió a
`sample_data/sample_orders.jsonl`. Conviene corregirlo antes del Pull Request.
