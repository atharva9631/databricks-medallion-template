"""Medallion-architecture ETL toolkit for Databricks / Spark.

Bronze (raw landing) -> Silver (cleaned, quality-gated) -> Gold (marts),
with quarantine for records that fail quality checks.

See README.md for the full quickstart.
"""

from .config import LakehouseConfig
from .ingest import load_bronze
from .transform import build_silver, build_gold
from .quality import QualityGate, Quarantined

__all__ = [
    "LakehouseConfig",
    "load_bronze",
    "build_silver",
    "build_gold",
    "QualityGate",
    "Quarantined",
]
