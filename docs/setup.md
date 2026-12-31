# Phase 1: Databricks Environment Setup

## Purpose

Prepare Unity Catalog resources and document the configuration that all project
notebooks will use. This phase does not create or process source data.

## 1. Confirm or create the example catalog

The example `workspace` catalog may already exist. Run the catalog check first:

```sql
SHOW CATALOGS;

USE CATALOG workspace;
```

If a separate catalog is not available, ask a workspace administrator to
confirm the catalog name. Only create a new catalog if your administrator
grants catalog creation privileges:

```sql
CREATE CATALOG IF NOT EXISTS workspace;
```

## 2. Create or confirm the schema

```sql
CREATE SCHEMA IF NOT EXISTS workspace.default
COMMENT 'Schema for the sales engineering mini-project';

USE SCHEMA workspace.default;
```

Replace `workspace.default` if a different catalog and schema are provided.

## 3. Create or confirm the raw-data Volume

```sql
CREATE VOLUME IF NOT EXISTS workspace.default.raw_data
COMMENT 'Incoming sales CSV files';

DESCRIBE VOLUME workspace.default.raw_data;
```

The expected example path is:

```text
/Volumes/workspace/default/raw_data
```

The source CSV path will be:

```text
/Volumes/workspace/default/raw_data/sales_data.csv
```

## 4. Required permissions

The development principal needs:

- `USE CATALOG`
- `USE SCHEMA`
- `READ VOLUME`
- `WRITE VOLUME`
- `CREATE TABLE`
- `MODIFY`
- `SELECT`

Example grants are workspace-specific and require an administrator or catalog
owner:

```sql
GRANT USE CATALOG ON CATALOG workspace TO `your_user_or_group`;
GRANT USE SCHEMA ON SCHEMA workspace.default TO `your_user_or_group`;
GRANT READ VOLUME ON VOLUME workspace.default.raw_data TO `your_user_or_group`;
GRANT WRITE VOLUME ON VOLUME workspace.default.raw_data TO `your_user_or_group`;
GRANT CREATE TABLE ON SCHEMA workspace.default TO `your_user_or_group`;
GRANT MODIFY ON SCHEMA workspace.default TO `your_user_or_group`;
GRANT SELECT ON SCHEMA workspace.default TO `your_user_or_group`;
```

Replace `your_user_or_group` with an actual workspace principal.

## 5. Cluster requirements

Use a recent Databricks Runtime that supports Unity Catalog and Delta Lake.

Recommended development configuration:

```text
Access mode: Single user or Shared
Unity Catalog: Enabled
Worker count: 0 or 1
```

No external packages or credentials are required.

## 6. Notebook configuration

Use this configuration in each notebook:

```python
catalog_name = "workspace"
schema_name = "default"
volume_name = "raw_data"
source_filename = "sales_data.csv"

schema_path = f"{catalog_name}.{schema_name}"
volume_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}"
source_path = f"{volume_path}/{source_filename}"

bronze_table = f"{schema_path}.bronze_sales"
silver_table = f"{schema_path}.silver_sales"
quarantine_table = f"{schema_path}.silver_sales_quarantine"

print(f"Source: {source_path}")
print(f"Bronze table: {bronze_table}")
print(f"Silver table: {silver_table}")
```

For job execution, configure the same values as notebook widgets:

```python
dbutils.widgets.text("catalog_name", "workspace")
dbutils.widgets.text("schema_name", "default")
dbutils.widgets.text("volume_name", "raw_data")
dbutils.widgets.text("source_filename", "sales_data.csv")

catalog_name = dbutils.widgets.get("catalog_name")
schema_name = dbutils.widgets.get("schema_name")
volume_name = dbutils.widgets.get("volume_name")
source_filename = dbutils.widgets.get("source_filename")
```

## 7. Verify the environment

Run this in a Databricks notebook:

```python
print(spark.range(1).count())
print(volume_path)
```

The Spark check should print `1`. The Volume path should begin with
`/Volumes/`.

List the Volume contents:

```python
dbutils.fs.ls(volume_path)
```

Before the sample CSV is uploaded, the Volume may be empty. The Volume itself
must be accessible.

## 8. Verify the Unity Catalog resources

```sql
SHOW SCHEMAS IN workspace;
SHOW VOLUMES IN workspace.default;
DESCRIBE VOLUME workspace.default.raw_data;
```

## 9. Troubleshooting

### SCHEMA_NOT_FOUND

Confirm the exact catalog and schema names, then create the schema:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.default;
```

### VOLUME_NOT_FOUND

Create or locate the Volume, then confirm the exact UC path:

```sql
DESCRIBE VOLUME workspace.default.raw_data;
```

### PERMISSION_DENIED

Ask a workspace administrator to grant the required catalog, schema, and Volume
permissions.

### Volume path is not accessible

Confirm that:

- Unity Catalog is enabled
- The cluster runtime supports Unity Catalog
- The path starts with `/Volumes/`
- The cluster access mode can use Unity Catalog
- The user can read and write the Volume

Do not use DBFS root paths or `/mnt/` paths for this project.

## 10. Phase 1 completion checklist

- [ ] Catalog and schema are available
- [ ] Raw-data Volume is available
- [ ] Required permissions are granted
- [ ] Cluster can connect to Unity Catalog
- [ ] Notebook configuration values are documented
- [ ] Example and actual workspace values are clearly separated
- [ ] Repository structure is created

