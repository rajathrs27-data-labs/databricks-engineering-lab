# Phase 3: Bronze Ingestion

## What is implemented

The Bronze notebook:

1. Reads configuration from notebook widgets.
2. Checks that the Unity Catalog Volume and source file exist.
3. Applies an explicit schema.
4. Reads the CSV without inferring or changing source types.
5. Adds ingestion timestamp and source file metadata.
6. Writes the raw snapshot to a Delta table.
7. Compares the DataFrame and table counts.

Notebook:

```text
notebooks/01_bronze_ingestion.py
```

## Explicit Bronze schema

All source columns are intentionally read as strings. This preserves source
values until the Silver layer performs validated conversions.

## Execute in Databricks

1. Import or sync `notebooks/01_bronze_ingestion.py`.
2. Attach a Unity-Catalog-compatible cluster.
3. Verify or replace the widget values.
4. Run all notebook cells.

Example widget values:

```text
catalog_name = workspace
schema_name = default
volume_name = raw_data
source_filename = sales_data.csv
```

## Expected output

For the local sample file:

```text
Bronze input record count: 100
Bronze table record count: 100
Record-count validation: PASSED
```

The workspace may display `100` or a lower count if the uploaded file differs.
Do not use the sample count as a guarantee; always compare the actual source
and table counts.

## Verify in SQL

```sql
SELECT COUNT(*) AS bronze_row_count
FROM workspace.default.bronze_sales;

SELECT *
FROM workspace.default.bronze_sales
LIMIT 20;

SELECT COUNT(*) AS missing_order_ids
FROM workspace.default.bronze_sales
WHERE order_id IS NULL OR TRIM(order_id) = '';
```

## Important behavior

The Bronze table preserves:

- Duplicate order rows
- Missing customer IDs
- Invalid dates
- Negative quantities
- Zero prices
- Mixed capitalization

This is deliberate. Bronze is the raw ingested zone; Silver owns cleaning and
quarantine.

## Repeatable execution

The notebook uses Delta `overwrite` mode for this complete source snapshot.
Running it again against the same file should produce the same source row count.
The ingestion timestamp will change on each run.

For append-based historical ingestion, use a load or batch identifier and
merge or append the rows instead.

## Common errors

### Source CSV not found

- Confirm the exact Volume path
- Confirm the filename is `sales_data.csv`
- Confirm `READ VOLUME`
- Recheck the `catalog_name`, `schema_name`, and `volume_name` widgets

### Missing required columns

Compare the CSV header with:

```text
order_id, order_date, customer_id, product_id, product_name,
category, quantity, unit_price, region
```

### Table creation permission denied

Confirm `CREATE TABLE`, `USE CATALOG`, `USE SCHEMA`, and `MODIFY` permissions.

### Incorrect data types

The raw schema uses strings. This is intentional for Bronze. Data conversion
belongs in the Silver notebook.
