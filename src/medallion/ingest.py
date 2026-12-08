"""Bronze layer: raw, append-only landing.

Golden rule of Bronze — *we never lose the raw record*. Everything is
APPEND-only; Silver is where we clean, and Gold where we aggregate. If a
source file changes, we append a new landing batch, we don't rewrite history.
"""

from __future__ import annotations

from datetime import datetime, timezone


def _delta_write(df, table: str, mode: str) -> None:
    """Write via Delta when available; fall back to parquet otherwise.

    Databricks workspaces always have Delta. The fallback only fires in
    local dev with plain PySpark. The failure check looks at the message,
    not the exception type — Spark raises many different error classes for
    a missing format, so a `except Exception` + message match is the
    portable pattern.
    """
    try:
        df.write.format("delta").mode(mode).saveAsTable(table)
        return
    except Exception as e:
        if "delta" in str(e).lower():
            df.write.format("parquet").mode(mode).saveAsTable(table)
        else:
            raise


def load_bronze(spark, cfg, table: str = "raw") -> str:
    """Land `cfg.source_csv_path` into `bronze.<table>` (append).

    Adds two audit columns so downstream layers can tell batches apart:
      - `_loaded_at`: wall-clock time this batch hit Bronze
      - `_source`:    the source URI, for lineage

    Returns the fully-qualified Bronze table name.
    """
    from pyspark.sql.functions import lit, current_timestamp

    fmt = cfg.source_format
    reader = spark.read.format(fmt).option("header", "true")
    if fmt == "csv":
        reader = reader.option("inferSchema", "true")
    src = reader.load(cfg.source_csv_path)

    src = src.withColumn("_loaded_at", current_timestamp()).withColumn(
        "_source", lit(cfg.source_csv_path)
    )

    fq_table = f"{cfg._qname('bronze')}.{table}"
    _delta_write(src, fq_table, mode="append")
    return fq_table


def bronze_row_count(spark, cfg, table: str = "raw") -> int:
    """Row count after landing — feeds the gate's row_count_delta rule."""
    return spark.table(f"{cfg._qname('bronze')}.{table}").count()


def last_loaded_at(spark, cfg, table: str = "raw") -> datetime:
    """When the newest batch landed. Useful for 'did today's feed arrive?'."""
    from pyspark.sql.functions import max as spark_max

    row = (
        spark.table(f"{cfg._qname('bronze')}.{table}")
        .select(spark_max("_loaded_at"))
        .first()
    )
    return row[0] if row else datetime.now(timezone.utc)
