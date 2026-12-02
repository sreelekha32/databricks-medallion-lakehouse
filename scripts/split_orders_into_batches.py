"""Split olist_orders_dataset.csv into N batches ordered by purchase time.

Used to demonstrate incremental ingestion: upload batches one at a time to the
orders folder in the Unity Catalog volume and re-run the pipeline. Auto Loader
only reads files it has not seen before.

Usage:
    python3 scripts/split_orders_into_batches.py <orders_csv> [n_batches] [out_dir]
"""
import csv
import sys
from pathlib import Path


def main() -> None:
    src = Path(sys.argv[1])
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    out = Path(sys.argv[3]) if len(sys.argv) > 3 else Path("data/batches")
    out.mkdir(parents=True, exist_ok=True)

    with src.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = sorted(reader, key=lambda r: r["order_purchase_timestamp"])

    size = -(-len(rows) // n)  # ceiling division
    for i in range(n):
        chunk = rows[i * size:(i + 1) * size]
        path = out / f"olist_orders_batch_{i + 1}.csv"
        with path.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=header)
            w.writeheader()
            w.writerows(chunk)
        print(f"{path}: {len(chunk)} rows "
              f"({chunk[0]['order_purchase_timestamp'][:10]} to {chunk[-1]['order_purchase_timestamp'][:10]})")


if __name__ == "__main__":
    main()
