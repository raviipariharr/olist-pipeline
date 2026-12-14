"""Bronze layer: raw data, unmodified, plus ingestion metadata and a lineage log."""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from olist_pipeline.config import Settings
from olist_pipeline.extract import file_checksum, list_source_files, read_raw_csv
from olist_pipeline.io import read_table, write_table

logger = logging.getLogger(__name__)

LINEAGE_SCHEMA = StructType(
    [
        StructField("batch_id", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("source_file", StringType(), False),
        StructField("source_checksum", StringType(), False),
        StructField("row_count", LongType(), False),
        StructField("ingested_at", TimestampType(), False),
    ]
)

META_COLUMNS = ["_ingested_at", "_source_file", "_source_checksum", "_batch_id"]


def run_bronze(spark: SparkSession, settings: Settings, batch_id: str | None = None) -> list[dict]:
    """Ingest all source CSVs. Full-refresh per table, so re-running is idempotent.

    Returns one lineage record per table (also appended to the _ingestion_log table).
    """
    batch_id = batch_id or uuid.uuid4().hex
    sources = list_source_files(settings.raw_dir)
    records: list[dict] = []

    for name, path in sources.items():
        checksum = file_checksum(path)
        df = (
            read_raw_csv(spark, path)
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(path.name))
            .withColumn("_source_checksum", F.lit(checksum))
            .withColumn("_batch_id", F.lit(batch_id))
        )
        target = settings.table_path("bronze", name)
        write_table(df, target, settings.table_format)
        row_count = read_table(spark, target, settings.table_format).count()
        records.append(
            {
                "batch_id": batch_id,
                "table_name": name,
                "source_file": path.name,
                "source_checksum": checksum,
                "row_count": row_count,
                "ingested_at": datetime.now(timezone.utc),
            }
        )
        logger.info("bronze.%s: %d rows from %s", name, row_count, path.name)

    log_df = spark.createDataFrame(records, schema=LINEAGE_SCHEMA)
    write_table(log_df, settings.lineage_path, settings.table_format, mode="append")
    return records
