"""CLI entry point:  python -m olist_pipeline.run --stage all"""

from __future__ import annotations

import argparse
import json
import logging

from olist_pipeline.bronze import run_bronze
from olist_pipeline.config import Settings
from olist_pipeline.gold import run_gold
from olist_pipeline.silver import run_silver
from olist_pipeline.spark_session import get_spark

STAGES = ["bronze", "silver", "gold", "load"]


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Olist medallion pipeline")
    p.add_argument("--stage", choices=STAGES + ["all"], default="all",
                   help="'all' runs bronze, silver and gold (load to Postgres is separate)")
    p.add_argument("--base-dir", default=None)
    p.add_argument("--format", dest="fmt", default=None, choices=["delta", "parquet"])
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env(args.base_dir, args.fmt)
    spark = get_spark(table_format=settings.table_format)
    spark.sparkContext.setLogLevel("WARN")

    todo = ["bronze", "silver", "gold"] if args.stage == "all" else [args.stage]
    if "bronze" in todo:
        run_bronze(spark, settings)
    if "silver" in todo:
        print(json.dumps(run_silver(spark, settings), indent=2))
    if "gold" in todo:
        print(json.dumps(run_gold(spark, settings), indent=2))
    if "load" in todo:
        from olist_pipeline.load_postgres import load_to_postgres

        load_to_postgres(spark, settings)


if __name__ == "__main__":
    main()
