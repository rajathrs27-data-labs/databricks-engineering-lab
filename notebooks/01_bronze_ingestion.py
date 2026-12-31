# Databricks notebook source

# MAGIC %md
# MAGIC # 01 - Bronze Ingestion
# MAGIC
# MAGIC This notebook reads the sales CSV from a Unity Catalog Volume and writes a
# MAGIC raw Bronze Delta table.
# MAGIC
# MAGIC Bronze rules:
# MAGIC - Preserve the original CSV values
# MAGIC - Add ingestion metadata
# MAGIC - Do not clean or reject business records
# MAGIC - Make repeated runs predictable

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure notebook parameters
# MAGIC
# MAGIC Replace the example values with actual catalog, schema, Volume, and filename
# MAGIC values before running. Databricks Job parameters can override these widgets.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "workspace")
dbutils.widgets.text("schema_name", "default")
dbutils.widgets.text("volume_name", "raw_data")
dbutils.widgets.text("source_filename", "sales_data.csv")

catalog_name = dbutils.widgets.get("catalog_name")
schema_name = dbutils.widgets.get("schema_name")
volume_name = dbutils.widgets.get("volume_name")
source_filename = dbutils.widgets.get("source_filename")

schema_path = f"{catalog_name}.{schema_name}"
volume_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}"
source_path = f"{volume_path}/{source_filename}"
bronze_table = f"{schema_path}.bronze_sales"

print(f"Source file: {source_path}")
print(f"Bronze table: {bronze_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Verify that the source file exists
# MAGIC
# MAGIC Listing the Volume creates a clear failure before Spark tries to read a
# MAGIC missing file.

# COMMAND ----------

source_exists = False

try:
    volume_files = dbutils.fs.ls(volume_path)
    matching_files = [
        item.path
        for item in volume_files
        if item.name == source_filename
    ]
    source_exists = len(matching_files) == 1
except Exception as exc:
    raise RuntimeError(
        f"Could not access Unity Catalog Volume '{volume_path}'. "
        "Check the Volume name and READ VOLUME permission."
    ) from exc

if not source_exists:
    raise FileNotFoundError(
        f"Source CSV not found: {source_path}. "
        "Upload sales_data.csv to the configured Unity Catalog Volume."
    )

print(f"Source CSV verified: {source_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Define the explicit raw schema
# MAGIC
# MAGIC In the Bronze layer, all source columns use `StringType`. This preserves
# MAGIC original values, including blank values and invalid data, until Silver
# MAGIC performs controlled validation and conversion.

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)

bronze_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("unit_price", StringType(), True),
    StructField("region", StringType(), True),
])

required_columns = set(bronze_schema.fieldNames())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Read the CSV
# MAGIC
# MAGIC `inferSchema=false` prevents Spark from guessing types. `header=true`
# MAGIC reads the first row as column names.

# COMMAND ----------

bronze_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("multiLine", "true")
    .option("escape", '"')
    .schema(bronze_schema)
    .load(source_path)
)

actual_columns = set(bronze_df.columns)
missing_columns = sorted(required_columns - actual_columns)

if missing_columns:
    raise ValueError(
        f"Required CSV columns are missing: {missing_columns}. "
        f"Expected columns: {sorted(required_columns)}"
    )

print(f"CSV columns verified: {bronze_df.columns}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Add ingestion metadata
# MAGIC
# MAGIC `ingestion_timestamp` identifies when the record was loaded.
# MAGIC `source_file` identifies the Unity Catalog Volume file used for the load.

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    trim,
)

bronze_df = (
    bronze_df
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", lit(source_path))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate the Bronze DataFrame
# MAGIC
# MAGIC These checks confirm that records were loaded and that the source file has
# MAGIC an order ID column. Invalid order IDs are left in Bronze for Silver to
# MAGIC identify and quarantine.

# COMMAND ----------

bronze_count = bronze_df.count()

if bronze_count == 0:
    raise ValueError(
        f"The source CSV contained no data records: {source_path}"
    )

print(f"Bronze input record count: {bronze_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Write the Bronze Delta table
# MAGIC
# MAGIC `overwrite` makes the notebook repeatable for a complete source snapshot.
# MAGIC For historical ingestion, change this to append and add a load ID or batch
# MAGIC identifier instead.

# COMMAND ----------

bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(bronze_table)

print(f"Bronze Delta table written: {bronze_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Verify successful ingestion
# MAGIC
# MAGIC Compare the source count with the table count and display a sample.

# COMMAND ----------

bronze_table_df = spark.table(bronze_table)
bronze_table_count = bronze_table_df.count()

if bronze_table_count != bronze_count:
    raise RuntimeError(
        "Bronze record-count validation failed: "
        f"DataFrame={bronze_count}, table={bronze_table_count}"
    )

print(f"Source record count: {bronze_count}")
print(f"Bronze table record count: {bronze_table_count}")
print("Record-count validation: PASSED")

display(bronze_table_df.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Optional post-load validation
# MAGIC
# MAGIC These values describe source quality but do not modify Bronze records.

# COMMAND ----------

missing_order_id_count = (
    bronze_table_df
    .where(col("order_id").isNull() | (trim(col("order_id")) == ""))
    .count()
)

print(f"Missing or blank order IDs in Bronze: {missing_order_id_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Success summary

# COMMAND ----------

print("=" * 60)
print("BRONZE INGESTION COMPLETED")
print(f"Source: {source_path}")
print(f"Table: {bronze_table}")
print(f"Records: {bronze_table_count}")
print("Validation: PASSED")
print("=" * 60)
