# Databricks Medallion Lakehouse

An incremental Bronze → Silver → Gold pipeline on Databricks using Auto Loader and
Delta Live Tables, built on the public Olist e-commerce dataset.

> **Status:** first full run succeeded on Databricks Free Edition (serverless, "Refresh all"):
> 15 tables, 0 errors, 0 warnings, all expectations met.

## First run results

| Gold table | Rows |
|---|---|
| `dim_customer` | ~99K |
| `dim_product` | ~33K |
| `dim_seller` | ~3.1K |
| `dim_date` | 634 |
| `fact_order_items` | ~113K |
| `kpi_monthly_revenue` | 23 (months) |
| `kpi_delivery_performance_by_state` | 27 (states) |

## Screenshots

Pipeline graph (Bronze → Silver → Gold, all tables succeeded):

![Pipeline graph](docs/pipeline-graph.png)

Run details: Auto Loader sources, streaming tables (Bronze/Silver) and materialized views (Gold):

![Pipeline run details](docs/pipeline-run-details.png)

All 19 tables with durations, output record counts and expectations (0 errors, 0 warnings):

![Pipeline tables](docs/pipeline-tables.png)

Data quality expectations on `silver_orders`: 99,441 rows written, 0 dropped:

![Data quality expectations](docs/data-quality-expectations.png)

Final counts after loading all three batches:

![Final counts](docs/final-counts.png)

Gold KPI query: delivery performance by state (`kpi_delivery_performance_by_state`):

![KPI delivery by state](docs/kpi-delivery-by-state.png)

## Architecture

```
CSV files (UC volume)
   │  Auto Loader (cloudFiles, incremental)
   ▼
BRONZE  bronze_*            raw strings + _ingested_at, _source_file
   │  DLT: typing, dedupe, expectations (drop / warn)
   ▼
SILVER  silver_*            clean, typed, validated
   │  DLT: joins, star schema, KPIs
   ▼
GOLD    dim_*, fact_order_items, kpi_*
```

## Data model (Gold)

- `fact_order_items`: one row per order item (price, freight, days_to_deliver, is_late)
- `dim_customer`, `dim_seller`, `dim_product`, `dim_date`
- `kpi_monthly_revenue`, `kpi_delivery_performance_by_state`

## Repository layout

```
pipelines/   bronze.py, silver.py, gold.py   (DLT pipeline source)
data/        dataset instructions (files not committed)
docs/        diagrams and design notes
tests/       pipeline logic tests (planned)
```

## Setup

1. Create a free Databricks workspace and a Unity Catalog schema.
2. Create a volume and upload the Olist CSVs (see [data/README.md](data/README.md)).
3. Create a DLT pipeline with the three files in `pipelines/` as source and set the
   configuration key `source_path` to the volume path.
4. Run the pipeline. Then add more files and run again to see incremental behavior.

## Data quality

Rules are declared as DLT expectations in `silver.py` and `gold.py`. Violations are recorded
in the pipeline event log, which Project 2 (data quality framework) will build on.

## Incremental ingestion demo

`scripts/split_orders_into_batches.py` splits the orders file into 3 batches by purchase date
(~33K orders each). Upload them one at a time into the orders folder of the volume and re-run
the pipeline: Auto Loader reads only the new file, and `fact_order_items` grows with each batch.

```
python3 scripts/split_orders_into_batches.py path/to/olist_orders_dataset.csv 3
```

| After batch | Orders loaded | `fact_order_items` rows |
|---|---|---|
| 1 (after full refresh) | 33,147 | 37,325 |
| 2 (normal run) | 66,294 | 74,942 |
| 3 (normal run) | 99,441 | 112,650 |

Final totals match the original single-file load (99,441 orders / 112,650 fact rows), so
the incremental loads add up exactly to the full dataset.

**Idempotency check:** before the demo, batch 1 was uploaded on top of the already-loaded
full file. `bronze_orders` read ~33K rows, but `silver_orders` added 0 new rows because
`dropDuplicates(["order_id"])` removed the repeats. Re-delivered files do not create duplicates
in Silver.

## Roadmap

- [x] First successful run
- [x] Screenshots of pipeline graph and KPI results in docs/
- [ ] SCD Type 2 on customers/sellers with simulated change batches (`APPLY CHANGES`)
- [ ] Databricks Workflow job + schedule
- [ ] Unit tests for transformation logic
- [x] Measured incremental-load results (see above)
- [x] `silver_orders` expectations: 99,441 written, 0 dropped (Olist orders are clean)
- [ ] Check dropped rows on the other Silver tables
