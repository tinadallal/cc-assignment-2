#!/usr/bin/env python3
"""Generate a synthetic sales CSV for the pipeline.

    python3 data/generate.py                 # 5,000 rows -> data/sales.csv
    python3 data/generate.py --rows 100000 --out /tmp/big.csv --seed 7

Seeded, so the same arguments always produce the same file. About 0.5% of rows are
deliberately malformed (empty quantity, non-numeric price, missing region) so the
pipeline's validation has something to count. Standard library only.
"""
import argparse
import csv
import random
from datetime import date, timedelta

REGIONS = {
    "Europe": ["Spain", "France", "Germany", "Italy", "Portugal"],
    "North America": ["United States", "Canada", "Mexico"],
    "Asia": ["Japan", "India", "Singapore", "South Korea"],
    "South America": ["Brazil", "Argentina", "Chile"],
    "Africa": ["Morocco", "Kenya", "South Africa"],
}
PRODUCTS = {
    "Electronics": {"Laptop": 899.0, "Headphones": 79.0, "Monitor": 229.0, "Keyboard": 49.0},
    "Home": {"Coffee maker": 69.0, "Desk lamp": 29.0, "Office chair": 179.0},
    "Books": {"Cloud Computing 101": 39.0, "Python Basics": 29.0, "Data Pipelines": 45.0},
    "Sports": {"Running shoes": 99.0, "Yoga mat": 25.0, "Water bottle": 15.0},
}
CHANNELS = ["online", "store", "partner"]
FIELDS = ["order_id", "order_date", "region", "country", "category", "product",
          "unit_price", "quantity", "channel"]


def rows(n: int, seed: int):
    rng = random.Random(seed)
    start = date(2026, 1, 1)
    for i in range(1, n + 1):
        region = rng.choice(list(REGIONS))
        category = rng.choice(list(PRODUCTS))
        product, price = rng.choice(list(PRODUCTS[category].items()))
        row = {
            "order_id": f"ORD-{i:07d}",
            "order_date": str(start + timedelta(days=rng.randrange(330))),
            "region": region,
            "country": rng.choice(REGIONS[region]),
            "category": category,
            "product": product,
            "unit_price": f"{price * rng.uniform(0.9, 1.1):.2f}",
            "quantity": str(rng.randint(1, 5)),
            "channel": rng.choice(CHANNELS),
        }
        if rng.random() < 0.005:                       # inject a malformed record
            broken = rng.choice(["quantity", "unit_price", "region"])
            row[broken] = {"quantity": "", "unit_price": "n/a", "region": ""}[broken]
        yield row


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=5000)
    p.add_argument("--seed", type=int, default=2026)
    p.add_argument("--out", default="data/sales.csv")
    a = p.parse_args()
    with open(a.out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows(a.rows, a.seed))
    print(f"wrote {a.rows} rows to {a.out}")


if __name__ == "__main__":
    main()
