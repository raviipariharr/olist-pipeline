import datetime as dt

from olist_pipeline.gold import (
    build_category_sales,
    build_customer_patterns,
    build_monthly_sales,
    build_seller_performance,
    build_top_products,
)

SCHEMA = ("order_id string, order_item_id int, product_id string, product_category string, "
          "seller_id string, seller_city string, seller_state string, customer_unique_id string, "
          "customer_state string, order_status string, order_purchase_timestamp timestamp, "
          "purchase_month date, delivery_days int, is_late boolean, avg_review_score double, "
          "price double, freight_value double")

T = dt.datetime
M1, M2 = dt.date(2017, 1, 1), dt.date(2017, 2, 1)


def items(spark):
    # Hand-computed fixture:
    #  o1 (u1, Jan, delivered): 100 + 50 = 150 revenue, s1
    #  o2 (u1, Feb, delivered): 200 revenue, s2
    #  o3 (u2, Jan, delivered): 50 revenue, s1
    #  o4 (u3, Jan, canceled): 999 -> must be excluded
    rows = [
        ("o1", 1, "pA", "toys", "s1", "rio", "RJ", "u1", "SP", "delivered", T(2017, 1, 5), M1, 5, False, 5.0, 100.0, 10.0),
        ("o1", 2, "pB", "toys", "s1", "rio", "RJ", "u1", "SP", "delivered", T(2017, 1, 5), M1, 5, False, 5.0, 50.0, 10.0),
        ("o2", 1, "pA", "toys", "s2", "sp", "SP", "u1", "SP", "delivered", T(2017, 2, 7), M2, 20, True, 1.0, 200.0, 20.0),
        ("o3", 1, "pC", "books", "s1", "rio", "RJ", "u2", "RJ", "delivered", T(2017, 1, 9), M1, 3, False, 3.0, 50.0, 5.0),
        ("o4", 1, "pC", "books", "s1", "rio", "RJ", "u3", "MG", "canceled", T(2017, 1, 9), M1, None, None, None, 999.0, 5.0),
    ]
    return spark.createDataFrame(rows, SCHEMA)


def test_monthly_sales_revenue_orders_and_aov(spark):
    out = {r["purchase_month"]: r for r in build_monthly_sales(items(spark)).collect()}
    assert out[M1]["revenue"] == 200.0 and out[M1]["orders"] == 2 and out[M1]["avg_order_value"] == 100.0
    assert out[M2]["revenue"] == 200.0 and out[M2]["orders"] == 1 and out[M2]["items_sold"] == 1


def test_top_products_ranked_by_revenue(spark):
    rows = build_top_products(items(spark)).collect()
    assert [(r["product_id"], r["revenue"], r["revenue_rank"]) for r in rows] == [
        ("pA", 300.0, 1), ("pB", 50.0, 2), ("pC", 50.0, 3)]


def test_category_share_sums_to_one(spark):
    rows = build_category_sales(items(spark)).collect()
    assert abs(sum(r["revenue_share"] for r in rows) - 1.0) < 1e-3
    assert rows[0]["product_category"] == "toys" and rows[0]["revenue"] == 350.0


def test_customer_patterns(spark):
    out = {r["customer_unique_id"]: r for r in build_customer_patterns(items(spark)).collect()}
    assert set(out) == {"u1", "u2"}  # u3 only has a canceled order
    assert out["u1"]["total_orders"] == 2 and out["u1"]["total_spent"] == 350.0
    assert out["u1"]["avg_order_value"] == 175.0 and out["u1"]["is_repeat_customer"] is True
    assert out["u2"]["is_repeat_customer"] is False


def test_seller_performance(spark):
    out = {r["seller_id"]: r for r in build_seller_performance(items(spark)).collect()}
    assert out["s1"]["orders"] == 2 and out["s1"]["revenue"] == 200.0 and out["s1"]["items_sold"] == 3
    assert out["s1"]["avg_review_score"] == 4.0 and out["s1"]["late_delivery_rate"] == 0.0
    assert out["s2"]["late_delivery_rate"] == 1.0
    assert out["s1"]["revenue_rank"] == 1 and out["s2"]["revenue_rank"] == 2
