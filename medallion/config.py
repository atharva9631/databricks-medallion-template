"""Configuration object that threads through every layer.

A single, explicit dataclass beats scattered globals in a notebook:
each run reads from one `LakehouseConfig`, and swapping sources or
catalogs is a one-line change instead of a grep-and-replace.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from typing import Any

from .quality import QualityGate


@dataclass
class LakehouseConfig:
    """Describes where each layer lives and how sources are read.

    `catalog` + `bronze/silver/gold` are Databricks 3-tier schema names.
    For local dev you can set `catalog=""` and use `spark.catalog`-style
    unqualified table names — the helpers accept both.
    """

    catalog: str = "main"
    bronze: str = "bronze"
    silver: str = "silver"
    gold: str = "gold"

    #: Raw source to land in Bronze. Any URI Spark can read:
    #: "dbfs:/mnt/raw/orders.csv", "s3://bucket/orders/", "file:///tmp/o.csv".
    source_csv_path: str = ""
    source_format: str = "csv"

    #: Column holding the business timestamp, used by the freshness gate.
    order_date_col: str = "order_date"

    #: Natural key used for Silver de-duplication (last-write-wins).
    unique_key: str = "order_id"

    #: Optional gate to apply to the Bronze->Silver handoff.
    quality: QualityGate = field(default_factory=QualityGate)

    #: Tags to attach to every write (useful for lineage dashboards).
    run_tags: dict[str, Any] = field(default_factory=dict)

    def _qname(self, layer: str) -> str:
        """Qualified name `catalog.layer.table`, tolerating empty catalog."""
        return f"{self.catalog}.{layer}" if self.catalog else layer
