#!/usr/bin/env python3
"""Kafka producer for Part II: replays the Part I e-commerce order events.

Each line of the Part I JSON Lines dataset becomes ONE Kafka message (value =
the JSON text, key = event_id) so the stream has exactly the same shape as the
batch data. If no input file is given, events with the same schema are
generated on the fly (same logic and value domains as Part I's generator).

Why --restamp (on by default): Part I spreads event_timestamp over the past
365 days. A streaming job with a watermark would treat those as hopelessly
late data and drop them, so the producer rewrites event_timestamp to "now" to
simulate a live feed. Use --no-restamp to keep the original timestamps.

Examples
  python producer.py --input ../sample_data/sample_orders.jsonl --rate 20
  python producer.py --rate 50 --max-events 5000 --corrupt-ratio 0.01
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional

from confluent_kafka import Producer

# Value domains copied from Part I's generate_dataset.py.
REGIONS_MX = [
    "Aguascalientes", "Baja California", "Chihuahua", "Ciudad de México",
    "Coahuila", "Estado de México", "Guanajuato", "Jalisco", "Michoacán",
    "Nuevo León", "Puebla", "Querétaro", "Quintana Roo", "San Luis Potosí",
    "Sinaloa", "Sonora", "Tabasco", "Tamaulipas", "Veracruz", "Yucatán",
]
CATEGORIES = [
    "electronics", "home", "clothing", "beauty", "sports", "grocery",
    "books", "toys", "automotive", "office_supplies", "jewelry", "pet_supplies",
]
PAYMENT_METHODS = ["credit_card", "debit_card", "cash", "bank_transfer", "digital_wallet"]
ORDER_STATUSES = ["COMPLETED", "PENDING", "CANCELLED", "RETURNED"]
ORDER_STATUS_WEIGHTS = [80, 10, 7, 3]
DEVICES = ["web", "android", "ios", "tablet"]
CITIES = ["Guadalajara", "Monterrey", "Ciudad de México", "Puebla", "Querétaro",
          "Mérida", "Tijuana", "León", "Toluca", "Cancún"]
PRODUCT_NAMES = ["audífonos inalámbricos", "mesa de centro", "playera deportiva",
                 "crema hidratante", "balón de futbol", "café molido", "novela de misterio",
                 "set de bloques", "kit de herramientas", "libreta ejecutiva",
                 "collar de plata", "arnés para perro"]

_running = True


def _stop(*_args) -> None:
    global _running
    _running = False


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_event(index: int, rng: random.Random) -> dict:
    return {
        "event_id": f"EVT-LIVE-{int(time.time())}-{index:08d}",
        "event_timestamp": utc_now_iso(),
        "customer_id": f"CUST-{rng.randrange(100000, 999999)}",
        "product_id": f"PROD-{rng.randrange(10000, 99999)}",
        "category": rng.choice(CATEGORIES),
        "product_name": rng.choice(PRODUCT_NAMES),
        "quantity": rng.randint(1, 8),
        "unit_price": round(rng.uniform(10.0, 20000.0), 2),
        "discount_pct": round(rng.uniform(0.0, 0.35), 2),
        "payment_method": rng.choice(PAYMENT_METHODS),
        "city": rng.choice(CITIES),
        "region": rng.choice(REGIONS_MX),
        "order_status": rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS, k=1)[0],
        "device": rng.choice(DEVICES),
        "source_app": "ecommerce-orders",
    }


def iter_file_lines(paths: list[Path], loop: bool) -> Iterator[str]:
    """Yield raw lines from the given JSONL files, optionally forever."""
    while True:
        for path in paths:
            with path.open("r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        yield line
        if not loop:
            return


def resolve_inputs(spec: str) -> list[Path]:
    path = Path(spec)
    if path.is_dir():
        files = sorted(p for p in path.iterdir() if p.is_file() and p.suffix in {".json", ".jsonl"})
    else:
        files = [path]
    if not files or not all(f.exists() for f in files):
        sys.exit(f"Input not found: {spec}")
    return files


def build_messages(args: argparse.Namespace, rng: random.Random) -> Iterator[tuple[Optional[str], str]]:
    """Yield (key, value) pairs. Malformed lines are forwarded untouched (key=None)."""
    sequence = 0
    if args.input:
        lines = iter_file_lines(resolve_inputs(args.input), args.loop)
    else:
        lines = None

    while True:
        sequence += 1
        if lines is None:
            event = generate_event(sequence, rng)
            raw = None
        else:
            raw = next(lines, None)
            if raw is None:
                return
            try:
                event = json.loads(raw)
            except json.JSONDecodeError:
                # Part I injected malformed lines on purpose: forward them so the
                # consumer's dead-letter path is exercised.
                yield None, raw
                continue

        if args.restamp:
            event["event_timestamp"] = utc_now_iso()
        if args.loop and args.input:
            # Replaying the same file would repeat event_ids; make them unique
            # per pass unless the user wants duplicates (--duplicate-ratio).
            event["event_id"] = f"{event['event_id']}-r{sequence}"

        value = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
        if rng.random() < args.corrupt_ratio:
            yield None, value[: max(10, len(value) // 2)]  # truncated JSON
            continue
        yield event["event_id"], value
        if rng.random() < args.duplicate_ratio:
            yield event["event_id"], value  # exact duplicate (same event_id)


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay Part I order events into a Kafka topic.")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "ecommerce-orders"))
    parser.add_argument("--input", help="JSONL file or directory from Part I. Omit to generate events.")
    parser.add_argument("--rate", type=float, default=10.0, help="Messages per second (0 = as fast as possible).")
    parser.add_argument("--max-events", type=int, default=0, help="Stop after N messages (0 = unlimited).")
    parser.add_argument("--loop", action="store_true", help="Restart the input file when it ends.")
    parser.add_argument("--restamp", action=argparse.BooleanOptionalAction, default=True,
                        help="Rewrite event_timestamp to the current UTC time (default: on).")
    parser.add_argument("--duplicate-ratio", type=float, default=0.02,
                        help="Probability of re-sending a message to test de-duplication.")
    parser.add_argument("--corrupt-ratio", type=float, default=0.0,
                        help="Probability of sending a truncated JSON message.")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    rng = random.Random(args.seed)
    producer = Producer({
        "bootstrap.servers": args.bootstrap_servers,
        "client.id": "ecommerce-orders-producer",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "compression.type": "lz4",
    })

    delivered = failed = 0

    def on_delivery(err, _msg) -> None:
        nonlocal delivered, failed
        if err is not None:
            failed += 1
            print(f"delivery failed: {err}", file=sys.stderr)
        else:
            delivered += 1

    sent = 0
    started = time.monotonic()
    print(f"Producing to topic '{args.topic}' on {args.bootstrap_servers} "
          f"(rate={args.rate}/s, restamp={args.restamp}). Ctrl+C to stop.")

    for key, value in build_messages(args, rng):
        if not _running or (args.max_events and sent >= args.max_events):
            break
        producer.produce(args.topic, key=key, value=value, on_delivery=on_delivery)
        producer.poll(0)
        sent += 1
        if sent % 100 == 0:
            print(f"sent={sent} delivered={delivered} failed={failed}")
        if args.rate > 0:
            # Sleep until the schedule says the next message is due (no drift).
            due = started + sent / args.rate
            delay = due - time.monotonic()
            if delay > 0:
                time.sleep(delay)

    producer.flush(30)
    print(f"Done. sent={sent} delivered={delivered} failed={failed}")


if __name__ == "__main__":
    main()
