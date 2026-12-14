# Data model

## Source tables and grain

| Table | Grain | Key |
|---|---|---|
| customers | one row per **order's** customer record | `customer_id` (per order); `customer_unique_id` identifies the person |
| orders | one row per order | `order_id` |
| order_items | one row per item in an order | (`order_id`, `order_item_id`) |
| order_payments | one row per payment instalment/method | (`order_id`, `payment_sequential`) |
| order_reviews | one row per review per order (duplicates exist) | (`review_id`, `order_id`) |
| products | one row per product | `product_id` |
| sellers | one row per seller | `seller_id` |
| geolocation | many rows per zip prefix (no unique key) | none; Silver collapses to one row per prefix |
| category_translation | Portuguese → English category | `product_category_name` |

## Relationships

```mermaid
erDiagram
    customers ||--o{ orders : "customer_id"
    orders ||--|{ order_items : "order_id"
    orders ||--o{ order_payments : "order_id"
    orders ||--o{ order_reviews : "order_id"
    products ||--o{ order_items : "product_id"
    sellers ||--o{ order_items : "seller_id"
    category_translation ||--o{ products : "product_category_name"
```

## Why fan-out matters

`order_items` and `order_payments` are both many-per-order. Joining them directly multiplies rows
(2 items x 2 payments = 4 rows), which inflates `SUM(price)`. This pipeline aggregates payments and
reviews to order grain before joining, and asserts uniqueness of the result
(see `test_enrichment_does_not_fan_out_on_multi_payment_orders`).
