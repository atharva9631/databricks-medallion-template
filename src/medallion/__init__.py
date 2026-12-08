"""Medallion-architecture ETL toolkit for Databricks / Spark.

Bronze (raw landing) -> Silver (cleaned, quality-gated) -> Gold (marts),
with quarantine for records that fail quality checks.

See README.md for the full quickstart.
"""

from .config import LakehouseConfig
from .ingest import load_bronze
from .quality import QualityGate
from .transform import build_gold, build_silver

__all__ = [
    "LakehouseConfig",
    "load_bronze",
    "build_silver",
    "build_gold",
    "QualityGate",
]
