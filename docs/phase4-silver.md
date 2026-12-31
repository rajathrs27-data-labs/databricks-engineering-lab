# Phase 4: Silver Data Cleaning

## Purpose

Convert Bronze's raw string values into a clean, typed, deduplicated Silver
table. Invalid records are written to a quarantine table rather than silently
deleted.

Notebook:

```text
notebooks/02_silver_transformation.py
```

## Transformation steps

1. Read `workspace.default.bronze_sales`.
2. Trim text columns.
3. Replace missing descriptive values with `UNKNOWN`.
4. Standardize category and region to title case.
5. Deduplicate by `order_id`, retaining the most recent Bronze row.
6. Parse `order_date` using `yyyy-MM-dd`.
7. Cast quantity to integer.
8. Cast unit price to `DECIMAL(12,2)`.
9. Calculate `total_amount`.
10. Quarantine invalid and duplicate rows.
11. Write Silver and quarantine Delta tables.

## Execution

1. Import or sync `notebooks/02_silver_transformation.py`.
2. Attach the same Unity-Catalog-compatible cluster.
3. Set the catalog and schema widgets.
4. Run all cells after the Bronze table exists.

Example widgets:

```text
catalog_name = workspace
schema_name = default
```

## Expected output

The exact counts depend on the source file. The repository sample has:

- 100 Bronze records
- Duplicate order rows
- 2 missing customer IDs
- 1 invalid date
- 1 negative quantity
- 1 zero unit price

The sample should produce a clean Silver count lower than the Bronze count and
a quarantine count greater than zero.

## Verify in SQL

```sql
SELECT COUNT(*) AS silver_count
FROM workspace.default.silver_sales;

SELECT COUNT(*) AS quarantine_count
FROM workspace.default.silver_sales_quarantine;

SELECT *
FROM workspace.default.silver_sales
LIMIT 20;

SELECT *
FROM workspace.default.silver_sales_quarantine
LIMIT 20;

SELECT order_id, COUNT(*) AS row_count
FROM workspace.default.silver_sales
GROUP BY order_id
HAVING COUNT(*) > 1;
```

The duplicate query should return no rows.

## Validation checks

The notebook fails if Silver contains:

- A null or blank order ID
- A null order date
- A null or non-positive quantity
- A null or non-positive unit price
- An incorrect `total_amount`
- Duplicate order IDs

## Null handling

- Missing `customer_id`: `UNKNOWN`
- Missing `product_name`: `UNKNOWN`
- Missing `category`: `Uncategorized`
- Missing `region`: `Unknown`
- Missing or invalid order ID, date, quantity, price, or product ID: quarantine

## Common errors

### Bronze table not found

Run `01_bronze_ingestion.py` first.

### Duplicate order IDs are not removed

Confirm that `order_id` is trimmed before the window deduplication.

### Invalid dates become null

This is expected for values not in `yyyy-MM-dd` format. They are quarantined.

### Quarantine union fails

Both DataFrames must retain compatible column names. The union uses
`allowMissingColumns=true` for beginner-friendly schema differences.
