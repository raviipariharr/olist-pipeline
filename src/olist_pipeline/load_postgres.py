"""Publish Gold marts and the two enriched Silver tables to PostgreSQL for SQL analytics."""

from __future__ import annotations

import logging
import os

from pyspark.sql import SparkSession

from olist_pipeline.config import Settings
from olist_pipeline.gold import GOLD_TABLES
from olist_pipeline.io import read_table

logger = logging.getLogger(__name__)

SCHEMA = "analytics"
# (layer, table, target name in Postgres)
PUBLISHED = [("silver", "orders_enriched", "orders_enriched"),
             ("silver", "order_items_enriched", "order_items_enriched")] + [
    ("gold", t, f"gold_{t}") for t in GOLD_TABLES
]


def load_to_postgres(spark: SparkSession, settings: Settings, database_url: str | None = None) -> None:
    from sqlalchemy import create_engine, text

    url = database_url or os.environ["DATABASE_URL"]
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))

    for layer, table, target in PUBLISHED:
        df = read_table(spark, settings.table_path(layer, table), settings.table_format)
        df = df.select([c for c in df.columns if not c.startswith("_")])  # drop pipeline metadata
        pdf = df.toPandas()
        pdf.to_sql(target, engine, schema=SCHEMA, if_exists="replace", index=False,
                   chunksize=10_000, method="multi")
        logger.info("loaded %s.%s (%d rows)", SCHEMA, target, len(pdf))
