"""Gold layer: business-ready marts.

Metric definitions (documented because every analyst will ask):
  * Revenue        = SUM(item price) of orders whose status is in REVENUE_STATUSES (delivered).
                     Freight is reported separately, never mixed into revenue.
  * Order          = distinct order_id.
  * AOV            = revenue / number of orders.
  * Repeat customer= customer_unique_id with more than one qualifying order.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from olist_pipeline.config import REVENUE_STATUSES, Settings
from olist_pipeline.io import read_table, write_table
from olist_pipeline.quality import assert_non_empty, assert_not_null, assert_unique


def _eligible(items: DataFrame) -> DataFrame:
    return items.filter(F.col("order_status").isin(*REVENUE_STATUSES))


def build_monthly_sales(items: DataFrame) -> DataFrame:
    return (
        _eligible(items)
        .groupBy("purchase_month")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count("*").alias("items_sold"),
            F.round(F.sum("price"), 2).alias("revenue"),
            F.round(F.sum("freight_value"), 2).alias("freight"),
        )
        .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2))
        .orderBy("purchase_month")
    )


def build_top_products(items: DataFrame) -> DataFrame:
    agg = (
        _eligible(items)
        .groupBy("product_id", "product_category")
        .agg(
            F.count("*").alias("units_sold"),
            F.countDistinct("order_id").alias("orders"),
            F.round(F.sum("price"), 2).alias("revenue"),
        )
    )
    w = Window.orderBy(F.col("revenue").desc(), F.col("product_id"))
    return agg.withColumn("revenue_rank", F.row_number().over(w)).orderBy("revenue_rank")


def build_category_sales(items: DataFrame) -> DataFrame:
    agg = (
        _eligible(items)
        .groupBy("product_category")
        .agg(
            F.count("*").alias("units_sold"),
            F.countDistinct("order_id").alias("orders"),
            F.sum("price").alias("revenue_raw"),
        )
    )
    total = F.sum("revenue_raw").over(Window.partitionBy())
    return (
        agg.withColumn("revenue", F.round("revenue_raw", 2))
        .withColumn("revenue_share", F.round(F.col("revenue_raw") / total, 4))
        .drop("revenue_raw")
        .orderBy(F.col("revenue").desc())
    )


def build_customer_patterns(items: DataFrame) -> DataFrame:
    order_level = (
        _eligible(items)
        .groupBy("customer_unique_id", "order_id")
        .agg(
            F.sum("price").alias("order_value"),
            F.min("order_purchase_timestamp").alias("purchased_at"),
            F.min("customer_state").alias("customer_state"),
        )
    )
    return (
        order_level.groupBy("customer_unique_id")
        .agg(
            F.min("customer_state").alias("customer_state"),
            F.count("*").alias("total_orders"),
            F.round(F.sum("order_value"), 2).alias("total_spent"),
            F.round(F.avg("order_value"), 2).alias("avg_order_value"),
            F.min("purchased_at").alias("first_order_at"),
            F.max("purchased_at").alias("last_order_at"),
        )
        .withColumn("active_days", F.datediff("last_order_at", "first_order_at"))
        .withColumn("is_repeat_customer", F.col("total_orders") > 1)
    )


def build_seller_performance(items: DataFrame) -> DataFrame:
    per_seller_order = (
        _eligible(items)
        .groupBy("seller_id", "seller_city", "seller_state", "order_id")
        .agg(
            F.sum("price").alias("revenue"),
            F.count("*").alias("items"),
            F.min("avg_review_score").alias("review_score"),
            F.min("delivery_days").alias("delivery_days"),
            F.max(F.col("is_late").cast("int")).alias("is_late"),
        )
    )
    agg = per_seller_order.groupBy("seller_id", "seller_city", "seller_state").agg(
        F.count("*").alias("orders"),
        F.sum("items").alias("items_sold"),
        F.round(F.sum("revenue"), 2).alias("revenue"),
        F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days"),
        F.round(F.avg("is_late"), 4).alias("late_delivery_rate"),
    )
    w = Window.orderBy(F.col("revenue").desc(), F.col("seller_id"))
    return agg.withColumn("revenue_rank", F.row_number().over(w)).orderBy("revenue_rank")


def build_kpi_summary(spark: SparkSession, items: DataFrame, customers: DataFrame) -> DataFrame:
    elig = _eligible(items)
    totals = elig.agg(
        F.round(F.sum("price"), 2).alias("total_revenue"),
        F.round(F.sum("freight_value"), 2).alias("total_freight"),
        F.countDistinct("order_id").alias("total_orders"),
    ).collect()[0]
    n_customers = customers.count()
    n_repeat = customers.filter("is_repeat_customer").count()
    revenue, orders = totals["total_revenue"], totals["total_orders"]
    row = [
        (
            float(revenue or 0.0),
            float(totals["total_freight"] or 0.0),
            int(orders),
            round(float(revenue) / orders, 2) if orders else 0.0,
            int(n_customers),
            round(n_repeat / n_customers, 4) if n_customers else 0.0,
        )
    ]
    cols = [
        "total_revenue",
        "total_freight",
        "total_orders",
        "average_order_value",
        "total_customers",
        "repeat_customer_rate",
    ]
    return spark.createDataFrame(row, cols)


GOLD_TABLES = [
    "monthly_sales",
    "top_products",
    "category_sales",
    "customer_patterns",
    "seller_performance",
    "kpi_summary",
]


def run_gold(spark: SparkSession, settings: Settings) -> dict[str, int]:
    fmt = settings.table_format
    items = read_table(spark, settings.table_path("silver", "order_items_enriched"), fmt)
    assert_non_empty(items, "silver.order_items_enriched")

    marts = {
        "monthly_sales": build_monthly_sales(items),
        "top_products": build_top_products(items),
        "category_sales": build_category_sales(items),
        "customer_patterns": build_customer_patterns(items),
        "seller_performance": build_seller_performance(items),
    }
    # Fail fast on grain violations before publishing anything.
    assert_unique(marts["monthly_sales"], ["purchase_month"], "gold.monthly_sales")
    assert_unique(marts["top_products"], ["product_id"], "gold.top_products")
    assert_unique(marts["customer_patterns"], ["customer_unique_id"], "gold.customer_patterns")
    assert_unique(marts["seller_performance"], ["seller_id"], "gold.seller_performance")
    assert_not_null(marts["monthly_sales"], ["purchase_month", "revenue"], "gold.monthly_sales")

    counts: dict[str, int] = {}
    for name, df in marts.items():
        write_table(df, settings.table_path("gold", name), fmt)
        counts[name] = read_table(spark, settings.table_path("gold", name), fmt).count()

    customers = read_table(spark, settings.table_path("gold", "customer_patterns"), fmt)
    kpi = build_kpi_summary(spark, items, customers)
    write_table(kpi, settings.table_path("gold", "kpi_summary"), fmt)
    counts["kpi_summary"] = 1
    return counts
