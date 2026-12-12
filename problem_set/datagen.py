"""Deterministic test data for the problem set. The same seed gives the same data.

Run directly to look at the files the autograder uses:
    python /workspace/problem_set/datagen.py --seed 8 --out /tmp/ps8_data
"""
import argparse
import csv
import random
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

COLUMNS = ["transaction_id", "customer_id", "amount", "currency", "status",
           "event_time", "updated_at"]
DAYS = 14
START = datetime(2026, 10, 1)


def _row(rng, number):
    event = START + timedelta(seconds=rng.randrange(DAYS * 86400))
    currency = rng.choice(["USD", "KHR"])
    amount = rng.uniform(2, 800) if currency == "USD" else rng.uniform(8000, 3000000)
    return {
        "transaction_id": f"T{number:05d}",
        "customer_id": f"C{rng.randint(1, 80):04d}",
        "amount": f"{amount:.2f}",
        "currency": currency,
        "status": rng.choice(["SUCCESS", "SUCCESS", "SUCCESS", "FAILED", "PENDING"]),
        "event_time": f"{event:%Y-%m-%d %H:%M:%S}",
        "updated_at": f"{event + timedelta(minutes=5):%Y-%m-%d %H:%M:%S}",
    }


def _shift(row, minutes, status):
    moved = datetime.fromisoformat(row["updated_at"]) + timedelta(minutes=minutes)
    return {**row, "updated_at": f"{moved:%Y-%m-%d %H:%M:%S}", "status": status}


def _bad_rows(rng, first):
    """(row, expected reason). Includes rows that break several rules at once."""
    changes = [
        ({"transaction_id": ""}, "MISSING_ID"),
        ({"customer_id": "   "}, "MISSING_ID"),
        ({"customer_id": "", "amount": "-5"}, "MISSING_ID"),
        ({"amount": "0"}, "BAD_AMOUNT"),
        ({"amount": "-12.50"}, "BAD_AMOUNT"),
        ({"amount": "N/A", "currency": "???"}, "BAD_AMOUNT"),
        ({"amount": ""}, "BAD_AMOUNT"),
        ({"currency": "THB"}, "BAD_CURRENCY"),
        ({"currency": ""}, "BAD_CURRENCY"),
        ({"event_time": "not-a-date"}, "BAD_TIMESTAMP"),
        ({"updated_at": ""}, "BAD_TIMESTAMP"),
    ]
    return [({**_row(rng, first + i), **c}, reason) for i, (c, reason) in enumerate(changes)]


def generate(seed):
    """Two deliveries, the FX rates, and the expected reject reasons for delivery 1."""
    rng = random.Random(seed)
    base = [_row(rng, i) for i in range(1, 401)]
    bad = _bad_rows(rng, 90001)

    # Delivery 1: untidy but valid text, exact duplicates, and bad rows.
    first = [dict(r) for r in base]
    for row in rng.sample(first, 40):
        row["currency"] = f" {row['currency'].lower()} "
        row["status"] = row["status"].lower()
    first += [dict(r) for r in rng.sample(first, 10)] + [r for r, _ in bad]
    rng.shuffle(first)

    # Delivery 2 has a new column. It brings new rows, updates (two versions of
    # some), and stale versions that arrive late and must be ignored.
    pending = [r for r in base if r["status"] == "PENDING"]
    settled = [r for r in base if r["status"] != "PENDING"]
    second = [_row(rng, i) for i in range(401, 501)]
    for i, row in enumerate(pending):
        final = _shift(row, 60, rng.choice(["SUCCESS", "FAILED"]))
        second.append(final)
        if i % 3 == 0:
            second.append(_shift(row, 30, "PENDING"))
    second += [_shift(r, -3, "PENDING") for r in rng.sample(settled, 25)]
    rng.shuffle(second)
    for row in second:
        row["channel"] = rng.choice(["APP", "WEB", "BRANCH"])

    # No rate is published on some days; day one always has a rate.
    gaps = set(rng.sample(range(1, DAYS), 5))
    fx = [((START + timedelta(days=d)).date(), Decimal(rng.randint(40000, 41500)) / 10)
          for d in range(DAYS) if d not in gaps]
    return {"batch1": first, "batch2": second, "fx": fx, "bad": bad}


def write_csv(path, rows, columns):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, columns)
        writer.writeheader()
        writer.writerows(rows)


def write_files(data, out):
    out = Path(out)
    write_csv(out / "batch1.csv", data["batch1"], COLUMNS)
    write_csv(out / "batch2.csv", data["batch2"], COLUMNS + ["channel"])
    write_csv(out / "fx.csv", [{"rate_date": d, "khr_per_usd": r} for d, r in data["fx"]],
              ["rate_date", "khr_per_usd"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=8)
    parser.add_argument("--out", default="/tmp/ps8_data")
    args = parser.parse_args()
    write_files(generate(args.seed), args.out)
    print(f"Wrote batch1.csv, batch2.csv and fx.csv to {args.out}")
