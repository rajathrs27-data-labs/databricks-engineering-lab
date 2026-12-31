# Databricks notebook source

# MAGIC %md
# MAGIC # 02 - Silver Transformation
# MAGIC
# MAGIC This notebook reads the Bronze snapshot and creates analytics-ready Silver
# MAGIC records. Invalid records are preserved in a quarantine table.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure notebook parameters

# COMMAND ----------

dbutils.widgets.text("catalog_name", "workspace")
dbutils.widgets.text("schema_name", "default")

catalog_name = dbutils.widgets.get("catalog_name")
schema_name = dbutils.widgets.get("schema_name")

schema_path = f"{catalog_name}.{schema_name}"
bronze_table = f"{schema_path}.bronze_sales"
silver_table = f"{schema_path}.silver_sales"
quarantine_table = f"{schema_path}.silver_sales_quarantine"

print(f"Bronze table: {bronze_table}")
print(f"Silver table: {silver_table}")
print(f"Quarantine table: {quarantine_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read Bronze and standardize text
# MAGIC
# MAGIC Trimming removes accidental leading or trailing spaces. Missing descriptive
# MAGIC fields are replaced with explicit `"UNKNOWN"` values instead of remaining null.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql.functions import (
    coalesce,
    col,
    initcap,
    lit,
    lower,
    trim,
    to_date,
    when,
)

bronze_df = spark.table(bronze_table)

standardized_df = (
    bronze_df
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("order_date", trim(col("order_date")))
    .withColumn("customer_id", trim(col("customer_id")))
    .withColumn("product_id", trim(col("product_id")))
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("category", trim(col("category")))
    .withColumn("quantity_raw", trim(col("quantity")))
    .withColumn("unit_price_raw", trim(col("unit_price")))
    .withColumn("region", trim(col("region")))
)

standardized_df = (
    standardized_df
    .withColumn(
        "customer_id",
        coalesce(
            col("customer_id"),
            lit("UNKNOWN"),
        ),
    )
    .withColumn(
        "product_name",
        coalesce(
            col("product_name"),
            lit("UNKNOWN"),
        ),
    )
    .withColumn(
        "category",
        initcap(lower(coalesce(col("category"), lit("uncategorized")))),
    )
    .withColumn(
        "region",
        initcap(lower(coalesce(col("region"), lit("unknown")))),
    )
)

# Replace empty strings with null after trimming.
standardized_df = (
    standardized_df
    .withColumn(
        "customer_id",
        when(
            trim(col("customer_id")).isNull() |
            (trim(col("customer_id")) == ""),
            lit("UNKNOWN"),
        ).otherwise(trim(col("customer_id"))),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Add duplicate information
# MAGIC
# MAGIC `order_id` is the business key. The most recent Bronze row is kept if a
# MAGIC duplicate appears more than once.

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

duplicate_window = Window.partitionBy("order_id").orderBy(
    col("ingestion_timestamp").desc()
)

ranked_df = standardized_df.withColumn(
    "_dedupe_rank",
    row_number().over(duplicate_window),
)

duplicate_df = ranked_df.where(
    (col("order_id").isNotNull()) &
    (trim(col("order_id")) != "") &
    (col("_dedupe_rank") > 1)
)

deduplicated_df = ranked_df.where(
    (col("_dedupe_rank") == 1) |
    (col("order_id").isNull()) |
    (trim(col("order_id")) == "")
)

bronze_count = standardized_df.count()
deduplicated_count = deduplicated_df.count()
duplicate_count = duplicate_df.count()

print(f"Bronze record count: {bronze_count}")
print(f"Duplicate records: {duplicate_count}")
print(f"Records after deduplication: {deduplicated_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Convert and validate data types
# MAGIC
# MAGIC Invalid date and numeric values become null during casting. Validation then
# MAGIC sends those rows to quarantine.

# COMMAND ----------

from pyspark.sql.functions import cast
from pyspark.sql.types import (
    IntegerType,
    DecimalType,
)

typed_df = (
    deduplicated_df
    .withColumn(
        "order_date",
        to_date(col("order_date"), "yyyy-MM-dd"),
    )
    .withColumn(
        "quantity",
        col("quantity_raw").cast(IntegerType()),
    )
    .withColumn(
        "unit_price",
        col("unit_price_raw").cast(DecimalType(12, 2)),
    )
)

valid_condition = (
    col("order_id").isNotNull() &
    (trim(col("order_id")) != "") &
    col("order_date").isNotNull() &
    col("quantity").isNotNull() &
    (col("quantity") > 0) &
    col("unit_price").isNotNull() &
    (col("unit_price") > 0) &
    col("product_id").isNotNull() &
    (trim(col("product_id")) != "")
)

valid_df = typed_df.where(valid_condition)

invalid_df = typed_df.where(~valid_condition)

duplicate_quarantine_df = duplicate_df.withColumn(
    "rejection_reason",
    lit("Duplicate order_id"),
)

invalid_quarantine_df = invalid_df.withColumn(
    "rejection_reason",
    lit("Invalid order_id, date, quantity, unit_price, or product_id"),
)

quarantine_df = (
    duplicate_quarantine_df
    .unionByName(invalid_quarantine_df, allowMissingColumns=True)
)

valid_count = valid_df.count()
invalid_count = invalid_df.count()

print(f"Valid Silver records: {valid_count}")
print(f"Invalid records: {invalid_count}")
print(f"Duplicate records: {duplicate_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Calculate revenue

# COMMAND ----------

from pyspark.sql.functions import round as spark_round

silver_df = (
    valid_df
    .withColumn(
        "total_amount",
        spark_round(
            col("quantity").cast(DecimalType(12, 2)) * col("unit_price"),
            2,
        ),
    )
    .select(
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "product_name",
        "category",
        "quantity",
        "unit_price",
        "region",
        "total_amount",
        "ingestion_timestamp",
        "source_file",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Write Silver tables

# COMMAND ----------

silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(silver_table)

quarantine_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(quarantine_table)

print(f"Silver table written: {silver_table}")
print(f"Quarantine table written: {quarantine_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Validate Silver data quality

# COMMAND ----------

silver_table_df = spark.table(silver_table)

silver_count = silver_table_df.count()
null_order_id_count = silver_table_df.where(
    col("order_id").isNull() | (trim(col("order_id")) == "")
).count()
invalid_date_count = silver_table_df.where(
    col("order_date").isNull()
).count()
non_positive_quantity_count = silver_table_df.where(
    col("quantity").isNull() | (col("quantity") <= 0)
).count()
non_positive_price_count = silver_table_df.where(
    col("unit_price").isNull() | (col("unit_price") <= 0)
).count()
incorrect_revenue_count = silver_table_df.where(
    col("total_amount") != spark_round(
        col("quantity").cast(DecimalType(12, 2)) * col("unit_price"),
        2,
    )
).count()

quality_checks = {
    "null_or_blank_order_ids": null_order_id_count,
    "invalid_dates": invalid_date_count,
    "non_positive_quantities": non_positive_quantity_count,
    "non_positive_unit_prices": non_positive_price_count,
    "incorrect_revenue_calculations": incorrect_revenue_count,
}

for check_name, failure_count in quality_checks.items():
    status = "PASSED" if failure_count == 0 else "FAILED"
    print(f"{check_name}: {status} ({failure_count} failures)")

failed_checks = [
    check_name
    for check_name, failure_count in quality_checks.items()
    if failure_count > 0
]

if failed_checks:
    raise RuntimeError(
        "Silver data-quality validation failed: " +
        ", ".join(failed_checks)
    )

duplicate_count_in_silver = (
    silver_table_df.groupBy("order_id")
    .count()
    .where(col("count") > 1)
    .count()
)

if duplicate_count_in_silver != 0:
    raise RuntimeError(
        f"Silver duplicate validation failed: "
        f"{duplicate_count_in_silver} duplicate order IDs"
    )

print("duplicate_order_ids: PASSED (0 duplicates)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Display results

# COMMAND ----------

print(f"Bronze source count: {bronze_count}")
print(f"Silver clean count: {silver_count}")
print(f"Quarantine count: {quarantine_df.count()}")

display(silver_table_df.limit(20))
display(spark.table(quarantine_table).limit(20))
