# Databricks Sales Data Engineering Pipeline

A beginner-friendly end-to-end data engineering project that ingests sales CSV
data from a Unity Catalog Volume and processes it with PySpark and Delta Lake
using the Medallion Architecture.

## Architecture

```text
CSV in Unity Catalog Volume
            |
            v
Bronze: bronze_sales
            |
            v
Silver: silver_sales
Silver quarantine: silver_sales_quarantine
            |
            v
Gold: region, category, monthly, top-product, and summary tables
```

## Example configuration

These values are examples and must be replaced with resources that exist in
your Databricks workspace:

```text
Catalog: workspace
Schema: default
Volume: raw_data
Source file: sales_data.csv
Source path: /Volumes/workspace/default/raw_data/sales_data.csv
```

Do not assume the example catalog, schema, Volume, or tables exist.

## Repository structure

```text
notebooks/              Databricks notebooks
sql/                    Databricks SQL analytics queries
data/                   Local sample CSV input
tests/                  Data-quality checks
docs/                   Setup and operating documentation
```

## Current implementation status

- [x] Phase 1: Architecture and environment setup
- [x] Phase 2: Sample CSV preparation
- [x] Phase 3: Bronze ingestion notebook
- [x] Phase 4: Silver transformation notebook
- [x] Phase 5: Gold analytics notebook
- [x] Phase 6: Data-quality validation
- [x] Phase 7: Databricks Job orchestration
- [x] Phase 8: GitHub integration and Jira task management
- [x] Phase 9: Testing and completion

See [Phase 1 setup](docs/setup.md), [Phase 2 sample data](docs/phase2-sample-csv.md),
[Phase 3 Bronze notebook](docs/phase3-bronze.md), and
[Phase 4 Silver notebook](docs/phase4-silver.md),
[Phase 5 Gold notebook](docs/phase5-gold.md),
[Phase 6 validation](docs/phase6-data-quality.md),
[Phase 7 job orchestration](docs/phase7-job-orchestration.md),
[Phase 8 GitHub and Jira](docs/phase8-github-jira.md), and
[Phase 9 testing](docs/phase9-testing-completion.md) for completed setup steps.

