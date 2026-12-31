# Phase 9: Testing and Project Completion

## Purpose

Provide a repeatable verification process for the complete pipeline.

## Pre-run checklist

- Unity Catalog catalog exists
- Schema exists
- Volume exists
- Sample CSV is uploaded
- User has Volume and table permissions
- Cluster can access Unity Catalog
- Bronze, Silver, Gold, and data-quality notebook paths are available

## End-to-end test

Run tasks in this order:

1. `01_bronze_ingestion.py`
2. `02_silver_transformation.py`
3. `03_gold_aggregation.py`
4. `data_quality_checks.py`

Do not move to the next task until the current task succeeds.

## Expected Bronze results

- Source file exists
- Required CSV columns are present
- DataFrame count equals table count
- Raw values are preserved
- Metadata columns exist
- Table is repeatable with overwrite mode

Example validation:

```sql
SELECT COUNT(*) AS bronze_count
FROM workspace.default.bronze_sales;
```

The result depends on the actual source file.

## Expected Silver results

- Duplicate order IDs are not present
- Valid order dates exist
- Quantity values are positive
- Unit-price values are positive
- `total_amount = quantity * unit_price`
- Invalid rows exist in quarantine

Example validation:

```sql
SELECT COUNT(*) AS invalid_silver_rows
FROM workspace.default.silver_sales
WHERE order_date IS NULL
   OR quantity <= 0
   OR unit_price <= 0;

SELECT COUNT(*) AS duplicate_silver_rows
FROM (
  SELECT order_id
  FROM workspace.default.silver_sales
  GROUP BY order_id
  HAVING COUNT(*) > 1
);
```

Both counts should be zero.

## Expected Gold results

- Summary table has one row
- Region table includes standardized regions
- Category table includes standardized categories
- Monthly table is ordered chronologically
- Top-products table contains no more than ten rows
- Gold region, category, and monthly revenue totals match Silver revenue

Example validation:

```sql
SELECT *
FROM workspace.default.gold_sales_summary;

SELECT COUNT(*) AS top_product_rows
FROM workspace.default.gold_top_products;

SELECT SUM(total_revenue) AS region_revenue
FROM workspace.default.gold_sales_by_region;

SELECT SUM(total_revenue) AS category_revenue
FROM workspace.default.gold_sales_by_category;

SELECT SUM(total_revenue) AS monthly_revenue
FROM workspace.default.gold_monthly_sales;

SELECT SUM(total_amount) AS silver_revenue
FROM workspace.default.silver_sales;
```

## Local testing

Run from the project folder:

```powershell
python -m py_compile notebooks/01_bronze_ingestion.py notebooks/02_silver_transformation.py notebooks/03_gold_aggregation.py tests/data_quality_checks.py

python -c "import csv; r=list(csv.DictReader(open('data/sales_data.csv', newline='', encoding='utf-8'))); print('rows=',len(r)); print('columns=',list(r[0].keys()))"

Get-Content -Raw databricks-job.json | ConvertFrom-Json | Out-Null
```

These checks validate local source structure and syntax. They do not validate
Unity Catalog or Databricks execution.

## Databricks execution checklist

- [ ] Source file is uploaded
- [ ] Bronze notebook completes
- [ ] Bronze count is verified
- [ ] Silver notebook completes
- [ ] Duplicate and invalid records are verified
- [ ] Gold notebook completes
- [ ] Revenue totals reconcile
- [ ] Quality validation reports success
- [ ] Job dependencies execute in order

## Common troubleshooting

### Catalog or schema missing

Create or confirm the resources described in [setup.md](setup.md).

### Volume missing

Upload the CSV to the actual Unity Catalog Volume and confirm exact names.

### Permission denied

Ask a workspace administrator to grant catalog, schema, Volume, table, and
cluster permissions.

### Notebook cannot find table

Run the upstream notebook first and confirm the table name.

### Gold revenue mismatch

1. Check Silver duplicate removal.
2. Check invalid quantity and unit-price handling.
3. Recalculate Silver `total_amount`.
4. Re-run Gold and data-quality notebooks.

### Job task failure

Open the task run and inspect the notebook output. Do not retry blindly when
the failure is due to configuration or permissions.

## Project completion checklist

- [ ] Architecture documented
- [ ] Unity Catalog resources configured
- [ ] Sample CSV included
- [ ] Bronze notebook implemented
- [ ] Silver notebook implemented
- [ ] Gold notebook implemented
- [ ] Data-quality checks implemented
- [ ] SQL analytics added
- [ ] Databricks Job example added
- [ ] GitHub collaboration guide added
- [ ] Jira task breakdown added
- [ ] README completed
- [ ] Local syntax validation completed
- [ ] Databricks execution completed in the target workspace
