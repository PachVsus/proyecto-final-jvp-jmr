#!/usr/bin/env python3
"""Validate the MongoDB sink with aggregation pipelines (Part II, Section 4).

Reads the persisted collections and prints:
  1. document counts per collection
  2. revenue ranking by department (aggregation over `orders`)
  3. latest per-minute windows (`sales_by_minute`)
  4. regions with the highest cancellation rate (`region_activity_5m`)
  5. dead-letter breakdown by reason

Credentials come from MONGO_URI (default reads the same .env values as docker-compose).
  python validate_mongo.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from pprint import pprint

from pymongo import MongoClient


def load_env() -> None:
    env = Path(__file__).resolve().parent.parent / ".env"
    if env.exists():
        for line in env.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")
    load_env()
    uri = os.getenv("MONGO_URI") or (
        f"mongodb://{os.environ['MONGO_USER']}:{os.environ['MONGO_PASSWORD']}@localhost:27017/?authSource=admin"
    )
    db = MongoClient(uri)[os.getenv("MONGO_DB", "ecommerce")]

    print("== 1. Document counts ==")
    for name in ("orders", "sales_by_minute", "region_activity_5m", "dead_letter"):
        print(f"{name:20s} {db[name].count_documents({})}")

    print("\n== 2. Revenue by department (COMPLETED orders) ==")
    pprint(list(db.orders.aggregate([
        {"$match": {"order_status": "COMPLETED"}},
        {"$group": {"_id": "$department",
                    "orders": {"$sum": 1},
                    "revenue": {"$sum": "$net_amount"},
                    "avg_ticket": {"$avg": "$net_amount"},
                    "high_value": {"$sum": {"$cond": ["$is_high_value", 1, 0]}}}},
        {"$project": {"orders": 1, "high_value": 1,
                      "revenue": {"$round": ["$revenue", 2]},
                      "avg_ticket": {"$round": ["$avg_ticket", 2]}}},
        {"$sort": {"revenue": -1}},
        {"$limit": 5},
    ])))

    print("\n== 3. Last 5 per-minute windows (all departments) ==")
    pprint(list(db.sales_by_minute.aggregate([
        {"$group": {"_id": "$window_start", "orders": {"$sum": "$orders"},
                    "revenue": {"$sum": "$revenue"}}},
        {"$sort": {"_id": -1}},
        {"$limit": 5},
    ])))

    # Sliding windows overlap (each event lands in 5 windows), so absolute sums
    # are inflated; the ratio cancelled/orders is unaffected, so only it is shown.
    print("\n== 4. Regions by cancellation rate (5-min sliding windows) ==")
    pprint(list(db.region_activity_5m.aggregate([
        {"$group": {"_id": "$region", "windows": {"$sum": 1},
                    "orders": {"$sum": "$orders"}, "cancelled": {"$sum": "$cancelled"}}},
        {"$match": {"orders": {"$gte": 20}}},
        {"$project": {"windows": 1,
                      "cancel_rate": {"$round": [{"$divide": ["$cancelled", "$orders"]}, 4]}}},
        {"$sort": {"cancel_rate": -1}},
        {"$limit": 5},
    ])))

    print("\n== 5. Dead letters by reason ==")
    pprint(list(db.dead_letter.aggregate([
        {"$group": {"_id": "$reason", "messages": {"$sum": 1}}},
        {"$sort": {"messages": -1}},
    ])))


if __name__ == "__main__":
    main()
