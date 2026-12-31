# Databricks notebook source

# MAGIC %md
# MAGIC # Data Quality Validation
# MAGIC
# MAGIC Run this after the Bronze, Silver, and Gold notebooks. A failed validation
# MAGIC raises an explicit runtime error instead of silently returning success.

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

table_names = {
    "bronze": f"{schema_path}.bronze_sales",
    "silver": f"{schema_path}.silver_sales",
    "quarantine": f"{schema_path}.silver_sales_quarantine",
    "summary": f"{schema_path}.gold_sales_summary",
    "region": f"{schema_path}.gold_sales_by_region",
    "category": f"{schema_path}.gold_sales_by_category",
    "monthly": f"{schema_path}.gold_monthly_sales",
    "top_products": f"{schema_path}.gold_top_products",
}

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    round as spark_round,
    sum as spark_sum,
    trim,
)
from pyspark.sql.types import DecimalType

failures = []
checks = {}

def record_check(name, failure_count, details=""):
    passed = failure_count == 0
    checks[name] = (passed, failure_count)
    if not passed:
        failures.append(name)
        print(f"FAILED: {name} ({failure_count} failures) {details}")
    else:
        print(f"PASSED: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Source CSV exists

# COMMAND ----------

source_exists = False

try:
    source_exists = any(
        item.name == source_filename
        for item in dbutils.fs.ls(volume_path)
    )
except Exception as exc:
    raise RuntimeError(
        f"Could not list Volume '{volume_path}'. "
        "Check Unity Catalog Volume permissions."
    ) from exc

record_check("source_csv_exists", 0 if source_exists else 1)

if not source_exists:
    raise FileNotFoundError(f"Missing source CSV: {source_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Required source columns

# COMMAND ----------

bronze_df = spark.table(table_names["bronze"])
required_columns = {
    "order_id",
    "order_date",
    "customer_id",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "region",
}
missing_columns = sorted(required_columns - set(bronze_df.columns))
record_check(
    "required_bronze_columns",
    len(missing_columns),
    f"Missing: {missing_columns}",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Bronze row count

# COMMAND ----------

bronze_count = bronze_df.count()
record_check("bronze_not_empty", 0 if bronze_count > 0 else 1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Silver mandatory-field and value checks

# COMMAND ----------

silver_df = spark.table(table_names["silver"])
quarantine_df = spark.table(table_names["quarantine"])

silver_count = silver_df.count()
quarantine_count = quarantine_df.count()

record_check("silver_not_empty", 0 if silver_count > 0 else 1)

null_order_ids = silver_df.where(
    col("order_id").isNull() | (trim(col("order_id")) == "")
).count()
record_check("silver_order_ids_not_null", null_order_ids)

invalid_dates = silver_df.where(col("order_date").isNull()).count()
record_check("silver_dates_valid", invalid_dates)

non_positive_quantity = silver_df.where(
    col("quantity").isNull() | (col("quantity") <= 0)
).count()
record_check("silver_quantity_positive", non_positive_quantity)

non_positive_price = silver_df.where(
    col("unit_price").isNull() | (col("unit_price") <= 0)
).count()
record_check("silver_unit_price_positive", non_positive_price)

incorrect_revenue = silver_df.where(
    col("total_amount") != spark_round(
        col("quantity").cast(DecimalType(12, 2)) * col("unit_price"),
        2,
    )
).count()
record_check("silver_revenue_calculation", incorrect_revenue)

duplicate_order_ids = (
    silver_df.groupBy("order_id")
    .count()
    .where(col("count") > 1)
    .count()
)
record_check("silver_duplicate_orders", duplicate_order_ids)

record_check(
    "quarantine_not_empty",
    0 if quarantine_count > 0 else 1,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Gold revenue reconciliation

# COMMAND ----------

silver_revenue = silver_df.agg(
    spark_sum(col("total_amount")).alias("revenue")
).first()["revenue"]

summary_df = spark.table(table_names["summary"])
summary_revenue = summary_df.first()["total_sales_revenue"]

revenue_mismatches = 0 if summary_revenue == silver_revenue else 1
record_check("gold_summary_revenue", revenue_mismatches)

for table_key in ("region", "category", "monthly"):
    gold_df = spark.table(table_names[table_key])
    gold_revenue = gold_df.agg(
        spark_sum(col("total_revenue")).alias("revenue")
    ).first()["revenue"]

    mismatches = 0 if gold_revenue == silver_revenue else 1
    record_check(f"gold_{table_key}_revenue", mismatches)

top_products_df = spark.table(table_names["top_products"])
record_check(
    "gold_top_products_limit",
    0 if top_products_df.count() <= 10 else 1,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Layer count summary

# COMMAND ----------

print("=" * 60)
print(f"Bronze count: {bronze_count}")
print(f"Silver count: {silver_count}")
print(f"Quarantine count: {quarantine_count}")
print(f"Silver revenue: {silver_revenue}")
print("=" * 60)

for check_name, (passed, failure_count) in checks.items():
    status = "PASSED" if passed else "FAILED"
    print(f"{check_name}: {status}")

if failures:
    raise RuntimeError(
        "Data-quality validation failed: " + ", ".join(failures)
    )

print("ALL DATA-QUALITY CHECKS PASSED")
