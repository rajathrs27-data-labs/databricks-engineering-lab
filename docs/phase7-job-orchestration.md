# Phase 7: Databricks Job Orchestration

## Purpose

Run Bronze, Silver, and Gold in sequence so downstream notebooks execute only
after upstream notebooks succeed.

## Task dependencies

```text
Bronze (01_bronze_ingestion)
  |
  v
Silver (02_silver_transformation)
  |
  v
Gold (03_gold_aggregation)
```

Optional fourth task:

```text
Data Quality (tests/data_quality_checks)
```

This task can depend on Gold and fail the Job if validation finds a problem.

## Configure with the Databricks UI

1. Open **Workflows** and create a Job.
2. Name the Job `sales-data-engineering-pipeline`.
3. Add the Bronze task:
   - Type: Notebook
   - Source: Workspace or Git
   - Notebook: `notebooks/01_bronze_ingestion.py`
   - Parameters:
     - `catalog_name=workspace`
     - `schema_name=default`
     - `volume_name=raw_data`
     - `source_filename=sales_data.csv`
4. Add the Silver task:
   - Type: Notebook
   - Notebook: `notebooks/02_silver_transformation.py`
   - Parameters: catalog and schema
   - Dependency: Bronze
5. Add the Gold task:
   - Type: Notebook
   - Notebook: `notebooks/03_gold_aggregation.py`
   - Parameters: catalog and schema
   - Dependency: Silver
6. Add an optional data-quality task:
   - Notebook: `tests/data_quality_checks.py`
   - Dependency: Gold
7. Select a cluster or job cluster.
8. Set retries and timeout values for development.
9. Schedule manually first, then add a schedule after successful test runs.

## Job configuration example

An example JSON configuration is included at:

```text
databricks-job.json
```

Replace:

- Cluster ID or job-cluster configuration
- Git repository URL
- Git branch
- Workspace notebook paths
- Example catalog and schema values

Do not use the example without reviewing actual workspace resources.

## Failure handling

- Bronze failure: stop; Silver and Gold must not start.
- Silver failure: stop; Gold must not start.
- Gold failure: stop and preserve existing Gold tables if the run is not
  overwritten before failure.
- Data-quality failure: stop and mark the Job failed.
- Source-not-found failure: notify the job owner and check the Volume.
- Permission failure: verify catalog, schema, Volume, and table permissions.

Add notebook or Job notifications for the team email or chat integration.
Notifications require workspace-specific configuration.

## Retries

Suggested development settings:

```text
Bronze retries: 1
Silver retries: 1
Gold retries: 1
Data-quality retries: 0
Timeout: 30 minutes per task
```

Retries are not appropriate for deterministic configuration or permission
errors. Use one retry for transient cluster or network failures.

## Logging

Each notebook prints:

- Source or table path
- Bronze, Silver, or Gold counts
- Validation status
- Success summary

Monitor the Job run page for:

- Task status
- Notebook output
- Cluster startup and access errors
- Dependency failures

## Verify successful execution

Confirm:

1. Bronze task is successful.
2. Silver task starts after Bronze.
3. Gold task starts after Silver.
4. Gold tables exist.
5. Optional quality task reports `ALL DATA-QUALITY CHECKS PASSED`.

In SQL:

```sql
SELECT COUNT(*) AS bronze_count
FROM workspace.default.bronze_sales;

SELECT COUNT(*) AS silver_count
FROM workspace.default.silver_sales;

SELECT COUNT(*) AS region_rows
FROM workspace.default.gold_sales_by_region;
```
