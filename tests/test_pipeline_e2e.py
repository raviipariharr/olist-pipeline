"""End-to-end: Bronze -> Silver -> Gold, reconciled against an independent pandas calculation."""

import pandas as pd

from olist_pipeline.io import read_table


def test_full_pipeline_reconciles_with_pandas(spark, built_lake):
    settings, stats = built_lake

    # deliberate dirt in the sample data was caught, not silently lost
    assert stats["order_items"]["quarantined_rows"] == 1      # negative price
    assert stats["orders"]["quarantined_rows"] == 1           # weird status
    assert stats["order_items"]["bronze_rows"] > stats["order_items"]["silver_rows"] + 1  # + duplicate
    assert stats["order_reviews"]["bronze_rows"] == stats["order_reviews"]["silver_rows"] + 1

    # independent calculation straight from the raw CSVs
    raw = settings.raw_dir
    orders = pd.read_csv(raw / "olist_orders_dataset.csv")
    items = pd.read_csv(raw / "olist_order_items_dataset.csv")
    items = items.drop_duplicates(["order_id", "order_item_id"])
    items = items[items["price"] >= 0]
    delivered = orders[orders["order_status"] == "delivered"][["order_id"]]
    merged = items.merge(delivered, on="order_id")
    expected_revenue = round(merged["price"].sum(), 2)
    expected_orders = merged["order_id"].nunique()

    kpi = read_table(spark, settings.table_path("gold", "kpi_summary"), "parquet").collect()[0]
    assert abs(kpi["total_revenue"] - expected_revenue) < 0.01
    assert kpi["total_orders"] == expected_orders
    assert abs(kpi["average_order_value"] - round(expected_revenue / expected_orders, 2)) < 0.01

    monthly = read_table(spark, settings.table_path("gold", "monthly_sales"), "parquet")
    assert abs(monthly.agg({"revenue": "sum"}).collect()[0][0] - expected_revenue) < 0.05
    sellers = read_table(spark, settings.table_path("gold", "seller_performance"), "parquet")
    assert abs(sellers.agg({"revenue": "sum"}).collect()[0][0] - expected_revenue) < 0.05
