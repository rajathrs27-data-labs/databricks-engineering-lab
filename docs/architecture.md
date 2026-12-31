# Project Architecture

## Data flow

```text
Unity Catalog Volume CSV
          |
          v
Bronze Delta Table
          |
          v
Silver Delta Table + Quarantine Table
          |
          v
Gold Aggregate Delta Tables
```

## Bronze layer

Purpose: preserve a reproducible copy of source records.

- Read the CSV with an explicit schema
- Add ingestion timestamp and source file
- Preserve original input values
- Write to `workspace.default.bronze_sales`

## Silver layer

Purpose: create valid, deduplicated, analytics-ready sales records.

- Read the Bronze table
- Standardize text and dates
- Remove duplicate order records
- Handle null values
- Reject invalid records to quarantine
- Calculate `total_amount`
- Write to `workspace.default.silver_sales`
- Write invalid records to `workspace.default.silver_sales_quarantine`

## Gold layer

Purpose: expose business-ready aggregates.

- `workspace.default.gold_sales_by_region`
- `workspace.default.gold_sales_by_category`
- `workspace.default.gold_monthly_sales`
- `workspace.default.gold_top_products`
- `workspace.default.gold_sales_summary`

## Configuration principle

Catalog, schema, Volume, source filename, and table names are configured as
variables or notebook widgets. They must not contain credentials.

