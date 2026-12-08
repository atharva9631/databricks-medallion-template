"""Silver and Gold layers.

Silver: de-duplicate on the natural key (last-write-wins), drop rows that
fail the configured null gate into a quarantine table, and land a clean,
typed, *rebuildable* table.

Gold: business marts — here a `revenue_by_day` example. Replace freely;
the shape (read Silver, aggregate, overwrite) is the point.
"""

from __future__ import annotations

from typing import Optional

from .config import LakehouseConfig
from .ingest import _delta_write


def build_silver(spark, cfg, table: str = "raw") -> dict[str, str]:
    """Bronze -> Silver + quarantine. Returns table names actually written."""
    bronze = spark.table(f"{cfg._qname('bronze')}.{table}")
    null_cols = cfg.quality.null_checked_columns()
    predicate = cfg.quality.build_null_predicate(null_cols)

    if predicate is not None:
        clean = bronze.filter(predicate)
        dirty = bronze.filter(f"NOT ({predicate})")
    else:
        clean, dirty = bronze, None

    # Last-write-wins de-dupe: keep the row with the LATEST _loaded_at per key.
    # ORDER BY DESC so row_number() = 1 is the newest batch; two batches landing
    # at the same timestamp are broken by the source path for determinism.
    from pyspark.sql.functions import row_number, desc
    from pyspark.sql.window import Window

    window = Window.partitionBy(cfg.unique_key).orderBy(
        [desc("_loaded_at"), desc("_source")]
    )
    clean = (
        clean.withColumn("_rn", row_number().over(window))
        .filter("_rn = 1")
        .drop("_rn")
    )

    silver_table = f"{cfg._qname('silver')}.{table}_clean"
    _delta_write(clean, silver_table, mode="overwrite")

    quarantined = False
    quarantine_table: Optional[str] = None
    if dirty is not None:
        quarantine_table = f"{cfg._qname('silver')}.{table}_quarantine"
        quarantined = dirty.count() > 0
        if quarantined:
            _delta_write(dirty, quarantine_table, mode="append")

    return {
        "silver": silver_table,
        "quarantine": quarantine_table,
        "quarantined": "true" if quarantined else "false",
    }


def build_gold(spark, cfg, source: str = "raw") -> str:
    """Silver -> Gold: daily revenue mart (example, replace with your marts)."""
    from pyspark.sql import functions as F

    clean = spark.table(f"{cfg._qname('silver')}.{source}_clean")

    # Tolerate missing numeric columns so the template still runs on minimal
    # sample data; the intent is `sum(amount)` per day.
    has_amount = "amount" in clean.columns

    gold = (
        clean.withColumn("day", F.to_date(F.col(cfg.order_date_col)))
        .groupBy(F.col("day"))
        .agg(
            F.sum(F.col("amount")).alias("revenue") if has_amount else F.count("*").alias("revenue")
        )
    )

    gold_table = f"{cfg._qname('gold')}.{source}_revenue_by_day"
    _delta_write(gold, gold_table, mode="overwrite")
    return gold_table
