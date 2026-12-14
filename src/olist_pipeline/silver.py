"""Silver layer: typed, cleaned, de-duplicated, validated and joined data.

Each clean_* function is pure (DataFrame in -> (valid, quarantine) out) so it is unit-testable.
Bad rows are quarantined with the names of the failed rules, never silently dropped.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from olist_pipeline.bronze import META_COLUMNS
from olist_pipeline.config import VALID_ORDER_STATUSES, Settings
from olist_pipeline.io import read_table, write_table
from olist_pipeline.quality import assert_non_empty, assert_unique, split_valid_invalid

logger = logging.getLogger(__name__)

VALID_PAYMENT_TYPES = ("credit_card", "boleto", "voucher", "debit_card", "not_defined")


# ----------------------------------------------------------------------------- helpers
def trim_strings(df: DataFrame) -> DataFrame:
    """Trim whitespace on all string columns; empty strings become NULL."""
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string" and field.name not in META_COLUMNS:
            c = F.trim(F.col(field.name))
            df = df.withColumn(field.name, F.when(c == "", None).otherwise(c))
    return df


def dedupe_by_key(df: DataFrame, keys: list[str], order_by: list | None = None) -> DataFrame:
    """Keep exactly one row per key. Deterministic: explicit ordering, then a row hash tie-break."""
    data_cols = [c for c in df.columns if c not in META_COLUMNS]
    row_hash = F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in data_cols]), 256)
    ordering = (order_by or []) + [row_hash.asc()]
    w = Window.partitionBy(*keys).orderBy(*ordering)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _with_processed_at(df: DataFrame) -> DataFrame:
    return df.withColumn("_processed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- per-table cleaning
def clean_orders(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = trim_strings(df)
    ts_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    for c in ts_cols:
        df = df.withColumn(c, F.to_timestamp(c))
    df = df.withColumn("order_status", F.lower("order_status"))
    delivered = F.col("order_delivered_customer_date")
    purchase = F.col("order_purchase_timestamp")
    rules = {
        "order_id_present": F.col("order_id").isNotNull(),
        "customer_id_present": F.col("customer_id").isNotNull(),
        "status_valid": F.col("order_status").isin(*VALID_ORDER_STATUSES),
        "purchase_ts_present": purchase.isNotNull(),
        "delivery_not_before_purchase": delivered.isNull() | (delivered >= purchase),
    }
    valid, invalid = split_valid_invalid(df, rules)
    return dedupe_by_key(valid, ["order_id"]), invalid


def clean_order_items(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = trim_strings(df)
    df = (
        df.withColumn("order_item_id", F.col("order_item_id").cast("int"))
        .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("freight_value", F.col("freight_value").cast("double"))
    )
    rules = {
        "order_id_present": F.col("order_id").isNotNull(),
        "item_id_present": F.col("order_item_id").isNotNull(),
        "product_id_present": F.col("product_id").isNotNull(),
        "seller_id_present": F.col("seller_id").isNotNull(),
        "price_non_negative": F.col("price") >= 0,
        "freight_non_negative": F.col("freight_value") >= 0,
    }
    valid, invalid = split_valid_invalid(df, rules)
    return dedupe_by_key(valid, ["order_id", "order_item_id"]), invalid


def clean_order_payments(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = trim_strings(df)
    df = (
        df.withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
        .withColumn("payment_installments", F.col("payment_installments").cast("int"))
        .withColumn("payment_value", F.col("payment_value").cast("double"))
        .withColumn("payment_type", F.lower("payment_type"))
    )
    rules = {
        "order_id_present": F.col("order_id").isNotNull(),
        "sequential_present": F.col("payment_sequential").isNotNull(),
        "payment_value_non_negative": F.col("payment_value") >= 0,
        "payment_type_valid": F.col("payment_type").isin(*VALID_PAYMENT_TYPES),
    }
    valid, invalid = split_valid_invalid(df, rules)
    return dedupe_by_key(valid, ["order_id", "payment_sequential"]), invalid


def clean_order_reviews(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = trim_strings(df)
    df = (
        df.withColumn("review_score", F.col("review_score").cast("int"))
        .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
        .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp"))
    )
    rules = {
        "review_id_present": F.col("review_id").isNotNull(),
        "order_id_present": F.col("order_id").isNotNull(),
        "score_in_1_5": F.col("review_score").between(1, 5),
    }
    valid, invalid = split_valid_invalid(df, rules)
    # Olist contains repeated (review_id, order_id) rows: keep the most recent answer.
    valid = dedupe_by_key(
        valid, ["review_id", "order_id"], order_by=[F.col("review_answer_timestamp").desc_nulls_last()]
    )
    return valid, invalid


def clean_customers(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = trim_strings(df)
    df = (
        df.withColumn("customer_city", F.lower("customer_city"))
        .withColumn("customer_state", F.upper("customer_state"))
    )
    rules = {
        "customer_id_present": F.col("customer_id").isNotNull(),
        "customer_unique_id_present": F.col("customer_unique_id").isNotNull(),
        "state_is_2_letters": F.length("customer_state") == 2,
    }
    valid, invalid = split_valid_invalid(df, rules)
    return dedupe_by_key(valid, ["customer_id"]), invalid


def clean_products(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = trim_strings(df)
    # The source has typos in two column names ("lenght"); fix them once, here.
    df = df.withColumnRenamed("product_name_lenght", "product_name_length").withColumnRenamed(
        "product_description_lenght", "product_description_length"
    )
    for c in ["product_name_length", "product_description_length", "product_photos_qty"]:
        df = df.withColumn(c, F.col(c).cast("int"))
    for c in ["product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
        df = df.withColumn(c, F.col(c).cast("double"))
    df = df.withColumn(
        "product_category_name", F.coalesce(F.col("product_category_name"), F.lit("unknown"))
    )
    rules = {
        "product_id_present": F.col("product_id").isNotNull(),
        "weight_non_negative": F.col("product_weight_g").isNull() | (F.col("product_weight_g") >= 0),
    }
    valid, invalid = split_valid_invalid(df, rules)
    return dedupe_by_key(valid, ["product_id"]), invalid


def clean_sellers(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = trim_strings(df)
    df = df.withColumn("seller_city", F.lower("seller_city")).withColumn(
        "seller_state", F.upper("seller_state")
    )
    rules = {"seller_id_present": F.col("seller_id").isNotNull()}
    valid, invalid = split_valid_invalid(df, rules)
    return dedupe_by_key(valid, ["seller_id"]), invalid


def clean_geolocation(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Source has many rows per zip prefix. Silver grain: one row per zip prefix."""
    df = trim_strings(df)
    df = df.withColumn("geolocation_lat", F.col("geolocation_lat").cast("double")).withColumn(
        "geolocation_lng", F.col("geolocation_lng").cast("double")
    )
    rules = {
        "zip_present": F.col("geolocation_zip_code_prefix").isNotNull(),
        "lat_in_range": F.col("geolocation_lat").between(-90, 90),
        "lng_in_range": F.col("geolocation_lng").between(-180, 180),
    }
    valid, invalid = split_valid_invalid(df, rules)
    agg = valid.groupBy("geolocation_zip_code_prefix").agg(
        F.avg("geolocation_lat").alias("lat"),
        F.avg("geolocation_lng").alias("lng"),
        F.min(F.lower("geolocation_city")).alias("city"),
        F.min(F.upper("geolocation_state")).alias("state"),
        F.max("_batch_id").alias("_batch_id"),
        F.max("_ingested_at").alias("_ingested_at"),
    )
    return agg, invalid


def clean_category_translation(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = trim_strings(df)
    rules = {
        "category_present": F.col("product_category_name").isNotNull(),
        "english_present": F.col("product_category_name_english").isNotNull(),
    }
    valid, invalid = split_valid_invalid(df, rules)
    return dedupe_by_key(valid, ["product_category_name"]), invalid


CLEANERS = {
    "orders": clean_orders,
    "order_items": clean_order_items,
    "order_payments": clean_order_payments,
    "order_reviews": clean_order_reviews,
    "customers": clean_customers,
    "products": clean_products,
    "sellers": clean_sellers,
    "geolocation": clean_geolocation,
    "category_translation": clean_category_translation,
}


# ----------------------------------------------------------------------------- joins
def build_orders_enriched(
    orders: DataFrame, customers: DataFrame, payments: DataFrame, reviews: DataFrame
) -> DataFrame:
    """One row per order. Payments and reviews are aggregated to order grain BEFORE joining,
    otherwise multi-payment / multi-review orders would fan out and inflate every sum."""
    payments_agg = payments.groupBy("order_id").agg(
        F.sum("payment_value").alias("total_payment_value"),
        F.count("*").alias("payment_count"),
        F.max("payment_installments").alias("max_installments"),
    )
    reviews_agg = reviews.groupBy("order_id").agg(
        F.avg("review_score").alias("avg_review_score"),
        F.count("*").alias("review_count"),
    )
    cust = customers.select("customer_id", "customer_unique_id", "customer_city", "customer_state")
    out = (
        orders.join(cust, "customer_id", "left")
        .join(payments_agg, "order_id", "left")
        .join(reviews_agg, "order_id", "left")
        .withColumn("purchase_month", F.date_trunc("month", "order_purchase_timestamp").cast("date"))
        .withColumn(
            "delivery_days",
            F.datediff("order_delivered_customer_date", "order_purchase_timestamp"),
        )
        .withColumn(
            "is_late",
            F.when(
                F.col("order_delivered_customer_date").isNull(), F.lit(None).cast("boolean")
            ).otherwise(
                F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date")
            ),
        )
    )
    assert_unique(out, ["order_id"], "silver.orders_enriched")
    return out


def build_order_items_enriched(
    items: DataFrame,
    orders_enriched: DataFrame,
    products: DataFrame,
    translation: DataFrame,
    sellers: DataFrame,
) -> DataFrame:
    """One row per order item with order, customer, product and seller context."""
    order_cols = orders_enriched.select(
        "order_id",
        "customer_unique_id",
        "customer_state",
        "order_status",
        "order_purchase_timestamp",
        "purchase_month",
        "delivery_days",
        "is_late",
        "avg_review_score",
    )
    prod = (
        products.join(translation, "product_category_name", "left")
        .withColumn(
            "product_category",
            F.coalesce("product_category_name_english", "product_category_name", F.lit("unknown")),
        )
        .select("product_id", "product_category")
    )
    sel = sellers.select("seller_id", "seller_city", "seller_state")

    orphans = items.join(order_cols.select("order_id"), "order_id", "left_anti").count()
    if orphans:
        logger.warning("%d order item(s) have no valid parent order and are excluded", orphans)

    out = (
        items.join(order_cols, "order_id", "inner")
        .join(prod, "product_id", "left")
        .join(sel, "seller_id", "left")
        .drop(*META_COLUMNS[1:3])
    )
    assert_unique(out, ["order_id", "order_item_id"], "silver.order_items_enriched")
    return out


# ----------------------------------------------------------------------------- orchestration
def run_silver(spark: SparkSession, settings: Settings) -> dict[str, dict[str, int]]:
    fmt = settings.table_format
    clean: dict[str, DataFrame] = {}
    stats: dict[str, dict[str, int]] = {}

    for name, fn in CLEANERS.items():
        bronze_df = read_table(spark, settings.table_path("bronze", name), fmt)
        valid, invalid = fn(bronze_df)
        valid = _with_processed_at(valid)
        write_table(valid, settings.table_path("silver", name), fmt)
        write_table(invalid, settings.quarantine_path(name), fmt)
        clean[name] = read_table(spark, settings.table_path("silver", name), fmt)
        stats[name] = {
            "bronze_rows": bronze_df.count(),
            "silver_rows": clean[name].count(),
            "quarantined_rows": read_table(spark, settings.quarantine_path(name), fmt).count(),
        }
        assert_non_empty(clean[name], f"silver.{name}")
        logger.info("silver.%s: %s", name, stats[name])

    orders_enriched = build_orders_enriched(
        clean["orders"], clean["customers"], clean["order_payments"], clean["order_reviews"]
    )
    write_table(orders_enriched, settings.table_path("silver", "orders_enriched"), fmt)
    oe = read_table(spark, settings.table_path("silver", "orders_enriched"), fmt)

    items_enriched = build_order_items_enriched(
        clean["order_items"], oe, clean["products"], clean["category_translation"], clean["sellers"]
    )
    write_table(items_enriched, settings.table_path("silver", "order_items_enriched"), fmt)
    return stats
