import pandas as pd

from olist_pipeline.bronze import META_COLUMNS, run_bronze
from olist_pipeline.extract import SOURCE_FILES, list_source_files
from olist_pipeline.io import read_table


def test_bronze_preserves_rows_and_adds_metadata(spark, settings):
    run_bronze(spark, settings, batch_id="b1")
    sources = list_source_files(settings.raw_dir)
    for name, path in sources.items():
        df = read_table(spark, settings.table_path("bronze", name), "parquet")
        assert df.count() == len(pd.read_csv(path)), name
        assert set(META_COLUMNS) <= set(df.columns)
        assert df.select("_batch_id").distinct().collect()[0][0] == "b1"


def test_bronze_is_idempotent_and_logs_lineage(spark, settings):
    run_bronze(spark, settings, batch_id="b1")
    run_bronze(spark, settings, batch_id="b2")
    orders = read_table(spark, settings.table_path("bronze", "orders"), "parquet")
    assert orders.count() == len(pd.read_csv(list_source_files(settings.raw_dir)["orders"]))
    log = read_table(spark, settings.lineage_path, "parquet")
    assert log.count() == 2 * len(SOURCE_FILES)  # append-only audit trail
    assert {r[0] for r in log.select("batch_id").distinct().collect()} == {"b1", "b2"}
