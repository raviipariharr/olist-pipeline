"""Every query in sql/analytics.sql must execute against the real pipeline output.

DuckDB stands in for PostgreSQL here (same syntax for these queries); it is not a replacement
for running them on Postgres once via `make load`.
"""

import re
from pathlib import Path

import duckdb
import pytest

SQL_FILE = Path(__file__).resolve().parents[1] / "sql" / "analytics.sql"
GOLD = ["monthly_sales", "top_products", "category_sales", "customer_patterns",
        "seller_performance", "kpi_summary"]


def _queries():
    parts = re.split(r"^-- (Q\d+):", SQL_FILE.read_text(), flags=re.M)[1:]
    return [(label, body.split("\n", 1)[1]) for label, body in zip(parts[0::2], parts[1::2], strict=True)]


@pytest.fixture(scope="module")
def con(built_lake):
    settings, _ = built_lake
    base = settings.base_dir
    c = duckdb.connect()
    c.execute("CREATE SCHEMA analytics")
    tables = {"orders_enriched": "silver/orders_enriched",
              "order_items_enriched": "silver/order_items_enriched"}
    tables |= {f"gold_{t}": f"gold/{t}" for t in GOLD}
    for name, rel in tables.items():
        c.execute(f"CREATE TABLE analytics.{name} AS SELECT * FROM read_parquet('{base}/{rel}/*.parquet')")
    return c


def test_all_ten_queries_are_present():
    assert [q[0] for q in _queries()] == [f"Q{i}" for i in range(1, 11)]


@pytest.mark.parametrize("label,query", _queries())
def test_query_executes_and_returns_rows(con, label, query):
    assert len(con.execute(query).fetchall()) > 0, label


def test_repeat_and_one_time_revenue_sums_to_total(con):
    rows = dict(con.execute(
        "SELECT CASE WHEN is_repeat_customer THEN 'repeat' ELSE 'one_time' END, SUM(total_spent) "
        "FROM analytics.gold_customer_patterns GROUP BY 1").fetchall())
    total = con.execute("SELECT total_revenue FROM analytics.gold_kpi_summary").fetchone()[0]
    assert abs(sum(rows.values()) - total) < 0.05
