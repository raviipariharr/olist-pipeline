"""Extraction: locate, validate, fingerprint and read the raw Olist CSV files."""

from __future__ import annotations

import hashlib
import logging
import subprocess
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

# logical table name -> source file name
SOURCE_FILES: dict[str, str] = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


class MissingSourceError(FileNotFoundError):
    pass


def download_olist(raw_dir: Path) -> None:
    """Download the dataset with the Kaggle CLI (needs ~/.kaggle/kaggle.json)."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [
            "kaggle", "datasets", "download", "-d", "olistbr/brazilian-ecommerce",
            "-p", str(raw_dir), "--unzip",
        ],
        check=True,
    )


def list_source_files(raw_dir: Path) -> dict[str, Path]:
    """Map logical table name -> path for every expected file. Raises if any is missing."""
    raw_dir = Path(raw_dir)
    found = {name: raw_dir / fname for name, fname in SOURCE_FILES.items()}
    missing = [str(p) for p in found.values() if not p.is_file()]
    if missing:
        raise MissingSourceError(f"Missing source files: {missing}")
    return found


def file_checksum(path: Path, chunk_size: int = 1 << 20) -> str:
    """SHA-256 of a file. Stored in Bronze so every row can be traced to an exact source version."""
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_raw_csv(spark: SparkSession, path: Path) -> DataFrame:
    """Read a CSV with every column as string: Bronze must not interpret the source.

    multiLine/escape are required because review comments contain newlines and quotes.
    """
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("multiLine", True)
        .option("quote", '"')
        .option("escape", '"')
        .csv(str(path))
    )
