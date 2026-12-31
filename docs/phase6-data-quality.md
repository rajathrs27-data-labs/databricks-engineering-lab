# Phase 6: Data Quality and Testing

## Purpose

Provide centralized validation for the source file and every pipeline layer.

Validation script:

```text
tests/data_quality_checks.py
```

## Run in Databricks

1. Run `01_bronze_ingestion.py`.
2. Run `02_silver_transformation.py`.
3. Run `03_gold_aggregation.py`.
4. Import or sync `tests/data_quality_checks.py`.
5. Set catalog, schema, Volume, and filename widgets.
6. Run all cells.

Example widgets:

```text
catalog_name = workspace
schema_name = default
volume_name = raw_data
source_filename = sales_data.csv
```

## Checks performed

- Source Volume and CSV exist
- Required Bronze columns exist
- Bronze is not empty
- Silver is not empty
- Silver order IDs are present
- Silver order dates are valid
- Quantity is positive
- Unit price is positive
- `total_amount` equals quantity multiplied by unit price
- Silver has no duplicate order IDs
- Quarantine is available and populated for the sample input
- Gold summary revenue reconciles to Silver
- Gold region, category, and monthly revenue reconcile to Silver
- Gold top-products result contains at most ten rows

## Expected sample result

The result depends on the actual source file, but the sample should return:

```text
ALL DATA-QUALITY CHECKS PASSED
```

The script does not fail because the sample includes invalid source values.
Those values should be quarantined in Silver rather than remain in Silver.

## Layer count verification

```sql
SELECT 'bronze' AS layer, COUNT(*) AS row_count
FROM workspace.default.bronze_sales
UNION ALL
SELECT 'silver', COUNT(*)
FROM workspace.default.silver_sales
UNION ALL
SELECT 'quarantine', COUNT(*)
FROM workspace.default.silver_sales_quarantine;
```

Counts across Bronze, Silver, and quarantine may not sum exactly because
duplicate quarantine logic and valid Bronze/invalid Bronze classification can
overlap. Investigate counts instead of assuming a fixed sum.

## SQL quality checks

```sql
SELECT COUNT(*) AS missing_order_ids
FROM workspace.default.silver_sales
WHERE order_id IS NULL OR TRIM(order_id) = '';

SELECT order_id, COUNT(*) AS duplicate_count
FROM workspace.default.silver_sales
GROUP BY order_id
HAVING COUNT(*) > 1;

SELECT COUNT(*) AS invalid_quantities
FROM workspace.default.silver_sales
WHERE quantity IS NULL OR quantity <= 0;

SELECT COUNT(*) AS invalid_prices
FROM workspace.default.silver_sales
WHERE unit_price IS NULL OR unit_price <= 0;

SELECT COUNT(*) AS incorrect_revenue
FROM workspace.default.silver_sales
WHERE ABS(total_amount - quantity * unit_price) > 0.01;
```

## Testing locally

There is no Databricks runtime locally. Verify generated files and Python syntax:

```powershell
python -m py_compile notebooks/01_bronze_ingestion.py notebooks/02_silver_transformation.py notebooks/03_gold_aggregation.py tests/data_quality_checks.py
python -c "import csv; r=list(csv.DictReader(open('data/sales_data.csv', newline='', encoding='utf-8'))); print(len(r)); print(len(set(x['order_id'] for x in r)))"
```

Do not report Databricks execution results that have not actually been
executed in a workspace.
