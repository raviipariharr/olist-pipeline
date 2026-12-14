"""Synthetic dataset with the exact Olist file/column layout, including deliberate dirt.

Used by tests and for demo runs when you have not downloaded the real dataset.
NOT a substitute for the real data: never quote insights computed from it.
"""

from __future__ import annotations

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

from olist_pipeline.extract import SOURCE_FILES

CATEGORIES = {
    "beleza_saude": "health_beauty", "informatica_acessorios": "computers_accessories",
    "cama_mesa_banho": "bed_bath_table", "esporte_lazer": "sports_leisure",
    "moveis_decoracao": "furniture_decor", "brinquedos": "toys",
    "relogios_presentes": "watches_gifts", "telefonia": "telephony",
}
STATES = ["SP", "RJ", "MG", "RS", "PR", "BA"]
FMT = "%Y-%m-%d %H:%M:%S"
COMMENTS = ["", "Great product", 'Arrived "late", but fine', "Line one\nline two, with comma"]


def _write(path: Path, header: list[str], rows: list[list]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, quoting=csv.QUOTE_MINIMAL)
        w.writerow(header)
        w.writerows(rows)


def generate_sample_dataset(out_dir: Path, n_orders: int = 500, seed: int = 42) -> None:
    rnd = random.Random(seed)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    f = lambda key: out_dir / SOURCE_FILES[key]  # noqa: E731

    # translation, sellers, products
    _write(f("category_translation"), ["product_category_name", "product_category_name_english"],
           [[k, v] for k, v in CATEGORIES.items()])
    sellers = [[f"s{i:03d}", str(1000 + i), f"city{i % 5}", rnd.choice(STATES)] for i in range(20)]
    _write(f("sellers"), ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"], sellers)

    products = []
    for i in range(60):
        cat = rnd.choice(list(CATEGORIES))
        products.append([f"p{i:03d}", "" if i == 7 else cat, rnd.randint(20, 60), rnd.randint(100, 900),
                         rnd.randint(1, 5), rnd.randint(100, 5000), rnd.randint(10, 50),
                         rnd.randint(5, 30), rnd.randint(10, 40)])
    _write(f("products"),
           ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght",
            "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm",
            "product_width_cm"], products)

    # geolocation: several rows per zip prefix
    geo = [[str(1000 + z), -23.5 + rnd.random(), -46.6 + rnd.random(), f"city{z % 5}", rnd.choice(STATES)]
           for z in range(30) for _ in range(3)]
    _write(f("geolocation"), ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
                              "geolocation_city", "geolocation_state"], geo)

    n_unique = max(10, int(n_orders * 0.8))
    customers, orders, items, payments, reviews = [], [], [], [], []
    start = datetime(2017, 1, 1)
    for i in range(n_orders):
        uid = f"u{rnd.randrange(n_unique):05d}"
        cid = f"c{i:06d}"
        state = rnd.choice(STATES)
        customers.append([cid, uid, str(1000 + rnd.randrange(30)), f"city{i % 5}", state.lower() if i == 3 else state])

        oid = f"o{i:06d}"
        purchase = start + timedelta(days=rnd.randint(0, 600), hours=rnd.randint(0, 23))
        status = rnd.choices(["delivered", "shipped", "canceled", "unavailable"], [0.9, 0.04, 0.05, 0.01])[0]
        estimated = purchase + timedelta(days=rnd.randint(10, 30))
        delivered = ""
        if status == "delivered":
            delivered = (purchase + timedelta(days=rnd.randint(3, 35))).strftime(FMT)
        approved = (purchase + timedelta(hours=1)).strftime(FMT)
        orders.append([oid, cid, status, purchase.strftime(FMT), approved, "", delivered, estimated.strftime(FMT)])

        total = 0.0
        for k in range(1, rnd.randint(1, 3) + 1):
            price = round(rnd.uniform(10, 300), 2)
            freight = round(rnd.uniform(5, 40), 2)
            total += price + freight
            items.append([oid, k, rnd.choice(products)[0], rnd.choice(sellers)[0],
                          (purchase + timedelta(days=3)).strftime(FMT), price, freight])

        n_pay = rnd.choice([1, 1, 2])  # multi-payment orders exercise the fan-out guard
        for s in range(1, n_pay + 1):
            payments.append([oid, s, rnd.choice(["credit_card", "boleto", "voucher"]),
                             rnd.randint(1, 6), round(total / n_pay, 2)])
        reviews.append([f"r{i:06d}", oid, rnd.randint(1, 5), "", rnd.choice(COMMENTS),
                        (purchase + timedelta(days=20)).strftime(FMT),
                        (purchase + timedelta(days=22)).strftime(FMT)])

    # ---- deliberate dirt -------------------------------------------------------------
    items.append(list(items[0]))                                     # exact duplicate row
    items.append(["o000001", 99, "p001", "s001", "2017-02-01 10:00:00", -5.0, 10.0])  # negative price
    orders.append(["o_weird", "c000001", "weird_status", "2017-03-01 10:00:00", "", "", "", ""])
    reviews.append(list(reviews[0]))                                 # duplicate review row

    _write(f("customers"), ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                            "customer_city", "customer_state"], customers)
    _write(f("orders"), ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                         "order_approved_at", "order_delivered_carrier_date",
                         "order_delivered_customer_date", "order_estimated_delivery_date"], orders)
    _write(f("order_items"), ["order_id", "order_item_id", "product_id", "seller_id",
                              "shipping_limit_date", "price", "freight_value"], items)
    _write(f("order_payments"), ["order_id", "payment_sequential", "payment_type",
                                 "payment_installments", "payment_value"], payments)
    _write(f("order_reviews"), ["review_id", "order_id", "review_score", "review_comment_title",
                                "review_comment_message", "review_creation_date",
                                "review_answer_timestamp"], reviews)
