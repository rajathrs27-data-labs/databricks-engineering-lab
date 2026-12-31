# Phase 2: Sample CSV Preparation and Upload

## Purpose

Prepare approximately 100 realistic sales transactions and upload the CSV to
the Unity Catalog Volume. The Bronze notebook will later preserve the original
values and quarantine invalid records during the Silver stage.

## Sample dataset

The local source file is located at:

```text
data/sales_data.csv
```

It contains 100 records with these columns:

```text
order_id
order_date
customer_id
product_id
product_name
category
quantity
unit_price
region
```

The sample intentionally includes a small number of quality problems:

- Duplicate order IDs
- Missing customer IDs
- An invalid order date
- A negative quantity
- A zero unit price
- Mixed category and region capitalization

These examples support later Bronze and Silver validation. The project must
not silently delete invalid records in the Bronze layer.

## Upload to a Unity Catalog Volume

Before uploading, replace the example configuration with actual workspace
values.

Example source path:

```text
/Volumes/workspace/default/raw_data/sales_data.csv
```

### Option A: Upload through the Databricks UI

1. Open **Catalog** in the Databricks workspace.
2. Navigate to the catalog, schema, and `raw_data` Volume.
3. Open the Volume.
4. Use **Upload to this volume**.
5. Upload `data/sales_data.csv`.
6. Confirm that the file appears as `sales_data.csv`.

### Option B: Upload with Databricks CLI

Use the Databricks CLI only after it is authenticated and the target Volume
exists. Use your installed CLI version's Unity Catalog Volume copy syntax and
the configured `/Volumes/...` destination. Do not use DBFS root or `/mnt/`
paths.

## Verify the upload

Run the following in a Databricks notebook:

```python
catalog_name = "workspace"
schema_name = "default"
volume_name = "raw_data"
source_filename = "sales_data.csv"

volume_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}"
source_path = f"{volume_path}/{source_filename}"

print(source_path)
print(dbutils.fs.ls(volume_path))
```

The listing should include `sales_data.csv`.

To confirm that the file can be opened:

```python
raw_lines = dbutils.fs.head(source_path, 1000)
print(raw_lines)
```

The output should show the CSV header followed by sample sales rows.

## Expected file checks

| Check | Expected result |
|---|---|
| File exists | `sales_data.csv` is in the Volume |
| Header | Nine required column names |
| Approximate size | 100 data rows |
| Encoding | UTF-8 |
| Delimiter | Comma |
| Source path | Starts with `/Volumes/` |

## Verify locally

Run this from the project folder:

```powershell
python -c "import csv; f=open('data/sales_data.csv', newline='', encoding='utf-8'); rows=list(csv.reader(f)); print(len(rows)-1); print(rows[0])"
```

Expected output:

```text
100
['order_id', 'order_date', 'customer_id', 'product_id', 'product_name', 'category', 'quantity', 'unit_price', 'region']
```

## Troubleshooting

### FILE_NOT_FOUND

Confirm the actual catalog, schema, Volume, and filename. Do not assume the
example names exist.

### Permission denied

Confirm that the user has `READ VOLUME` and `WRITE VOLUME` permissions.

### CSV header is missing or incorrect

Open the file and confirm that the first row contains exactly the nine required
column names.

### Blank or malformed lines

The Bronze stage should use an explicit schema and may see malformed rows.
Malformed values must be investigated before they are silently discarded.
