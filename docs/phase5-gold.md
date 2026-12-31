# Phase 5: Gold Business Analytics

## Purpose

Create reporting-ready Delta tables from the Silver sales data.

Notebook:

```text
notebooks/03_gold_aggregation.py
```

## Gold tables

| Table | Purpose |
|---|---|
| `workspace.default.gold_sales_summary` | Total revenue and order count |
| `workspace.default.gold_sales_by_region` | Revenue and orders by region |
| `workspace.default.gold_sales_by_category` | Revenue and orders by category |
| `workspace.default.gold_monthly_sales` | Monthly revenue trend |
| `workspace.default.gold_top_products` | Top ten products by revenue |

Replace `workspace.default` with the actual catalog and schema.

## Execute in Databricks

1. Import or sync `notebooks/03_gold_aggregation.py`.
2. Attach a Unity-Catalog-compatible cluster.
3. Set catalog and schema widgets.
4. Run the Bronze, Silver, and Gold notebooks in order.

Example widgets:

```text
catalog_name = workspace
schema_name = default
```

## Verify in SQL

```sql
SELECT *
FROM workspace.default.gold_sales_summary;

SELECT *
FROM workspace.default.gold_sales_by_region
ORDER BY total_revenue DESC;

SELECT *
FROM workspace.default.gold_sales_by_category
ORDER BY total_revenue DESC;

SELECT *
FROM workspace.default.gold_monthly_sales
ORDER BY sales_month;

SELECT *
FROM workspace.default.gold_top_products
ORDER BY total_revenue DESC
LIMIT 10;
```

The equivalent project-wide query file is:

```text
sql/analytics_queries.sql
```

## Revenue reconciliation

The Gold notebook fails if:

- Summary revenue differs from Silver revenue
- Region revenue differs from Silver revenue
- Category revenue differs from Silver revenue
- Monthly revenue differs from Silver revenue

## Expected behavior

The exact values depend on valid Silver records. Verification should confirm:

- Gold summary has one row
- Region/category tables contain unique groups
- Monthly table has one row per `yyyy-MM` month
- Top-products table contains no more than ten rows
- Gold and Silver revenue totals match
