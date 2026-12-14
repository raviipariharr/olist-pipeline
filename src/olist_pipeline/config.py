"""Central configuration. Everything is path-driven so the same code runs locally and on Databricks."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# Statuses that count as realised revenue in the Gold layer.
REVENUE_STATUSES: tuple[str, ...] = ("delivered",)

VALID_ORDER_STATUSES: tuple[str, ...] = (
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "unavailable",
    "canceled",
)


@dataclass(frozen=True)
class Settings:
    raw_dir: Path
    base_dir: Path
    table_format: str = "delta"  # "delta" in real runs; "parquet" for local tests without Maven access

    @classmethod
    def from_env(cls, base_dir: str | None = None, table_format: str | None = None) -> Settings:
        base = Path(base_dir or os.getenv("OLIST_BASE_DIR", "data"))
        raw = Path(os.getenv("OLIST_RAW_DIR", str(base / "raw")))
        fmt = table_format or os.getenv("OLIST_TABLE_FORMAT", "delta")
        return cls(raw_dir=raw, base_dir=base, table_format=fmt)

    def table_path(self, layer: str, name: str) -> str:
        """Path of a table inside a layer, e.g. table_path('silver', 'orders')."""
        return str(self.base_dir / layer / name)

    def quarantine_path(self, name: str) -> str:
        return str(self.base_dir / "silver" / "_quarantine" / name)

    @property
    def lineage_path(self) -> str:
        return str(self.base_dir / "bronze" / "_ingestion_log")
