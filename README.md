# Databricks Medallion Template

A production-shaped starting point for **Medallion-architecture ETL on Databricks**: Bronze → Silver → Gold, with built-in **data-quality gates** and **quarantine** for failing records.

Built to be forked, not just read: clone it, point it at your sources, and you have a working lakehouse pipeline skeleton in under an hour.

## What's inside

| Layer | Purpose | Key files |
|---|---|---|
| **Bronze** | Raw, immutable landing of source data (append-only) | `src/medallion/ingest.py` |
| **Silver** | Cleaned, typed, de-duplicated; quality-gated | `src/medallion/transform.py`, `src/medallion/quality.py` |
| **Gold** | Business-ready aggregates / marts | `src/medallion/transform.py` |
| **Quarantine** | Records that fail quality checks are *captured*, not dropped silently | `src/medallion/quality.py` |

## Quality gates

Every Silver load runs a `QualityGate` with pluggable rules:

- `row_count_delta(max_drop_pct)` — source vs. loaded volume reconciliation
- `null_check(columns, max_null_pct)` — reject tables landing with unexpected nulls
- `freshness(max_lag_hours)` — reject stale feeds
- `unique_key(column)` — de-dupe on natural keys (last-write-wins)

Failing records land in a `*_quarantine` table so you can inspect **what** failed instead of guessing.

## Quickstart (Databricks workspace)

1. **Attach** this repo to a Databricks workspace (Workspace → Repositories → clone `https://github.com/atharva9631/databricks-medallion-template`).
2. Create an empty Python library and point it at `src/` (the package lives in `src/medallion`, the standard src layout — so `import medallion` resolves).
3. In a notebook:

```python
from medallion import config, ingest, transform, quality

cfg = config.LakehouseConfig(
    catalog="main",
    bronze="bronze",
    silver="silver",
    gold="gold",
    source_csv_path="dbfs:/mnt/raw/orders.csv",
    order_date_col="order_date",
    quality=quality.QualityGate().row_count_delta(5.0).null_check(["customer_id"], 0.0),
)

ingest.load_bronze(spark, cfg)
transform.build_silver(spark, cfg)
transform.build_gold(spark, cfg)
```

That's a complete Bronze → Silver (quality-gated) → Gold run. Swap `source_csv_path` for a Delta table, parquet directory, or mount and the rest of the shape holds.

## Run the tests locally

The quality-gate tests are pure Python — no Spark, no Databricks. Two ways to run them:

```bash
# Option A: no install at all. pyproject.toml sets `pythonpath = ["src"]`
# for pytest, so `import medallion` resolves straight from the checkout.
pip install pytest
python -m pytest -v

# Option B: install the package the way CI would, including the test extra.
pip install -e ".[test]"
python -m pytest -v
```

## Design notes

- **Delta Lake is the only hard dependency at runtime** (bundled with Databricks; for local dev, use Spark + CSV/Parquet — the package degrades gracefully).
- **Append-only Bronze** means you never lose the raw record; Silver is the layer you *rebuild*, not repair.
- The gate API is deliberately boring: stack rules, call `evaluate`, act on `gate.passed`. No framework magic.

## License

MIT — fork it, strip the attribution, make it yours.
