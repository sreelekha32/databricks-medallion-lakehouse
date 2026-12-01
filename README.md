# Databricks Medallion Lakehouse

An incremental Bronze → Silver → Gold pipeline on Databricks using Auto Loader and
Delta Live Tables, built on the public Olist e-commerce dataset.

> **Status:** code scaffolded, not yet run on a workspace. Results and screenshots will be
> added after the first successful pipeline run.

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

## Roadmap

- [ ] First successful run + screenshots
- [ ] SCD Type 2 on customers/sellers with simulated change batches (`APPLY CHANGES`)
- [ ] Databricks Workflow job + schedule
- [ ] Unit tests for transformation logic
- [ ] Measured results (row counts, runtime, rows dropped by expectations)
