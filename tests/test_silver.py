from olist_pipeline.silver import (
    build_order_items_enriched,
    build_orders_enriched,
    clean_order_items,
    clean_order_reviews,
    clean_orders,
    clean_products,
)

META = ", _ingested_at string, _source_file string, _source_checksum string, _batch_id string"


def _df(spark, rows, schema):
    """Build a Bronze-shaped DataFrame: string columns plus pipeline metadata."""
    return spark.createDataFrame([tuple(r) + (None, None, None, "b") for r in rows], schema + META)


def test_clean_order_items_casts_dedupes_and_quarantines(spark):
    rows = [
        ("o1", "1", "p1", "s1", "2017-01-01 10:00:00", "10.50", "2.00"),
        ("o1", "1", "p1", "s1", "2017-01-01 10:00:00", "10.50", "2.00"),   # duplicate
        ("o2", "1", "p1", "s1", "2017-01-01 10:00:00", "-5", "2.00"),      # negative price
        ("o3", "1", "p1", "s1", "2017-01-01 10:00:00", "abc", "2.00"),     # not a number
    ]
    schema = ("order_id string, order_item_id string, product_id string, seller_id string, "
              "shipping_limit_date string, price string, freight_value string")
    valid, invalid = clean_order_items(_df(spark, rows, schema))
    assert valid.count() == 1
    row = valid.collect()[0]
    assert row["price"] == 10.5 and row["order_item_id"] == 1
    reasons = {r["order_id"]: r["_failed_rules"] for r in invalid.collect()}
    assert reasons["o2"] == ["price_non_negative"]
    assert "price_non_negative" in reasons["o3"]  # NULL after failed cast is a failure, not a pass


def test_clean_orders_flags_bad_status_and_time_travel(spark):
    schema = ("order_id string, customer_id string, order_status string, order_purchase_timestamp string, "
              "order_approved_at string, order_delivered_carrier_date string, "
              "order_delivered_customer_date string, order_estimated_delivery_date string")
    rows = [
        ("o1", "c1", " Delivered ", "2017-01-01 10:00:00", None, None, "2017-01-05 10:00:00", None),
        ("o2", "c2", "weird", "2017-01-01 10:00:00", None, None, None, None),
        ("o3", "c3", "delivered", "2017-01-10 10:00:00", None, None, "2017-01-05 10:00:00", None),
    ]
    valid, invalid = clean_orders(_df(spark, rows, schema))
    assert [r["order_id"] for r in valid.collect()] == ["o1"]
    assert valid.collect()[0]["order_status"] == "delivered"
    reasons = {r["order_id"]: r["_failed_rules"] for r in invalid.collect()}
    assert reasons["o2"] == ["status_valid"]
    assert reasons["o3"] == ["delivery_not_before_purchase"]


def test_clean_reviews_keeps_latest_per_review_order(spark):
    schema = ("review_id string, order_id string, review_score string, review_comment_title string, "
              "review_comment_message string, review_creation_date string, review_answer_timestamp string")
    rows = [
        ("r1", "o1", "3", None, "old", "2017-01-01 00:00:00", "2017-01-02 00:00:00"),
        ("r1", "o1", "5", None, "new", "2017-01-01 00:00:00", "2017-01-09 00:00:00"),
        ("r2", "o2", "9", None, None, "2017-01-01 00:00:00", "2017-01-02 00:00:00"),  # invalid score
    ]
    valid, invalid = clean_order_reviews(_df(spark, rows, schema))
    assert valid.count() == 1 and valid.collect()[0]["review_score"] == 5
    assert invalid.count() == 1


def test_clean_products_fixes_typos_and_fills_category(spark):
    schema = ("product_id string, product_category_name string, product_name_lenght string, "
              "product_description_lenght string, product_photos_qty string, product_weight_g string, "
              "product_length_cm string, product_height_cm string, product_width_cm string")
    rows = [("p1", None, "40", "300", "2", "500", "10", "10", "10")]
    valid, _ = clean_products(_df(spark, rows, schema))
    r = valid.collect()[0]
    assert r["product_category_name"] == "unknown"
    assert "product_name_length" in valid.columns and "product_name_lenght" not in valid.columns
    assert r["product_weight_g"] == 500.0


def test_enrichment_does_not_fan_out_on_multi_payment_orders(spark):
    orders = spark.createDataFrame(
        [("o1", "c1", "delivered")], "order_id string, customer_id string, order_status string"
    ).selectExpr("*", "timestamp'2017-01-01 00:00:00' as order_purchase_timestamp",
                 "timestamp'2017-01-05 00:00:00' as order_delivered_customer_date",
                 "timestamp'2017-01-10 00:00:00' as order_estimated_delivery_date")
    customers = spark.createDataFrame(
        [("c1", "u1", "sp", "SP")],
        "customer_id string, customer_unique_id string, customer_city string, customer_state string")
    payments = spark.createDataFrame(
        [("o1", 1, 3, 60.0), ("o1", 2, 1, 40.0)],
        "order_id string, payment_sequential int, payment_installments int, payment_value double")
    reviews = spark.createDataFrame(
        [("r1", "o1", 4), ("r2", "o1", 2)], "review_id string, order_id string, review_score int")

    oe = build_orders_enriched(orders, customers, payments, reviews)
    row = oe.collect()
    assert len(row) == 1
    assert row[0]["total_payment_value"] == 100.0 and row[0]["avg_review_score"] == 3.0
    assert row[0]["delivery_days"] == 4 and row[0]["is_late"] is False

    items = spark.createDataFrame(
        [("o1", 1, "p1", "s1", 25.0, 5.0), ("o1", 2, "p1", "s1", 75.0, 5.0)],
        "order_id string, order_item_id int, product_id string, seller_id string, price double, freight_value double")
    products = spark.createDataFrame([("p1", "telefonia")], "product_id string, product_category_name string")
    translation = spark.createDataFrame(
        [("telefonia", "telephony")], "product_category_name string, product_category_name_english string")
    sellers = spark.createDataFrame([("s1", "rio", "RJ")], "seller_id string, seller_city string, seller_state string")
    enriched = build_order_items_enriched(items, oe, products, translation, sellers)
    assert enriched.count() == 2
    assert enriched.agg({"price": "sum"}).collect()[0][0] == 100.0  # not 200.0
    assert enriched.collect()[0]["product_category"] == "telephony"
