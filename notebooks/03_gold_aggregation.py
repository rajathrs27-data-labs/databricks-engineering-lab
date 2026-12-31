# Databricks notebook source

# MAGIC %md
# MAGIC # 03 - Gold Aggregation
# MAGIC
# MAGIC This notebook reads the Silver sales table and creates business-ready Delta
# MAGIC tables for reporting and SQL analytics.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure notebook parameters

# COMMAND ----------

dbutils.widgets.text("catalog_name", "workspace")
dbutils.widgets.text("schema_name", "default")

catalog_name = dbutils.widgets.get("catalog_name")
schema_name = dbutils.widgets.get("schema_name")

schema_path = f"{catalog_name}.{schema_name}"
silver_table = f"{schema_path}.silver_sales"
summary_table = f"{schema_path}.gold_sales_summary"
region_table = f"{schema_path}.gold_sales_by_region"
category_table = f"{schema_path}.gold_sales_by_category"
monthly_table = f"{schema_path}.gold_monthly_sales"
top_products_table = f"{schema_path}.gold_top_products"

print(f"Silver table: {silver_table}")
print(f"Gold summary table: {summary_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read the Silver table

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    date_format,
    lit,
    sum as spark_sum,
)

silver_df = spark.table(silver_table)
silver_count = silver_df.count()

if silver_count == 0:
    raise ValueError(
        f"No records were found in Silver table: {silver_table}"
    )

print(f"Silver input record count: {silver_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create overall sales summary
# MAGIC
# MAGIC The summary contains total revenue and the distinct count of order IDs.

# COMMAND ----------

summary_df = silver_df.agg(
    spark_sum(col("total_amount")).alias("total_sales_revenue"),
    countDistinct(col("order_id")).alias("total_orders"),
)

summary_df = summary_df.withColumn(
    "calculated_from_records",
    lit(silver_count),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Aggregate revenue by region

# COMMAND ----------

region_df = (
    silver_df
    .groupBy("region")
    .agg(
        spark_sum(col("total_amount")).alias("total_revenue"),
        countDistinct(col("order_id")).alias("total_orders"),
        spark_sum(col("quantity")).alias("total_quantity"),
    )
    .orderBy(col("total_revenue").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Aggregate revenue by category

# COMMAND ----------

category_df = (
    silver_df
    .groupBy("category")
    .agg(
        spark_sum(col("total_amount")).alias("total_revenue"),
        countDistinct(col("order_id")).alias("total_orders"),
        spark_sum(col("quantity")).alias("total_quantity"),
    )
    .orderBy(col("total_revenue").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Create monthly sales trend

# COMMAND ----------

monthly_df = (
    silver_df
    .withColumn("sales_month", date_format(col("order_date"), "yyyy-MM"))
    .groupBy("sales_month")
    .agg(
        spark_sum(col("total_amount")).alias("total_revenue"),
        countDistinct(col("order_id")).alias("total_orders"),
        spark_sum(col("quantity")).alias("total_quantity"),
    )
    .orderBy("sales_month")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Create top ten products

# COMMAND ----------

top_products_df = (
    silver_df
    .groupBy("product_id", "product_name")
    .agg(
        spark_sum(col("total_amount")).alias("total_revenue"),
        countDistinct(col("order_id")).alias("total_orders"),
        spark_sum(col("quantity")).alias("units_sold"),
    )
    .orderBy(col("total_revenue").desc())
    .limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Write Gold Delta tables

# COMMAND ----------

summary_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(summary_table)

region_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(region_table)

category_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(category_table)

monthly_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(monthly_table)

top_products_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(top_products_table)

print(f"Written: {summary_table}")
print(f"Written: {region_table}")
print(f"Written: {category_table}")
print(f"Written: {monthly_table}")
print(f"Written: {top_products_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Validate Gold results
# MAGIC
# MAGIC Compare total revenue in Gold with the sum of Silver revenue.

# COMMAND ----------

gold_summary_df = spark.table(summary_table)
gold_summary = gold_summary_df.first()
silver_revenue = silver_df.agg(
    spark_sum(col("total_amount")).alias("silver_revenue")
).first()["silver_revenue"]

gold_revenue = gold_summary["total_sales_revenue"]

if gold_revenue != silver_revenue:
    raise RuntimeError(
        "Gold summary revenue does not match Silver revenue: "
        f"Gold={gold_revenue}, Silver={silver_revenue}"
    )

gold_region_revenue = (
    spark.table(region_table)
    .agg(spark_sum(col("total_revenue")).alias("region_revenue"))
    .first()["region_revenue"]
)

if gold_region_revenue != silver_revenue:
    raise RuntimeError(
        "Gold region revenue does not match Silver revenue"
    )

gold_category_revenue = (
    spark.table(category_table)
    .agg(spark_sum(col("total_revenue")).alias("category_revenue"))
    .first()["category_revenue"]
)

if gold_category_revenue != silver_revenue:
    raise RuntimeError(
        "Gold category revenue does not match Silver revenue"
    )

gold_monthly_revenue = (
    spark.table(monthly_table)
    .agg(spark_sum(col("total_revenue")).alias("monthly_revenue"))
    .first()["monthly_revenue"]
)

if gold_monthly_revenue != silver_revenue:
    raise RuntimeError(
        "Gold monthly revenue does not match Silver revenue"
    )

print("Gold revenue reconciliation: PASSED")
print(f"Silver/Gold revenue: {silver_revenue}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Display business results

# COMMAND ----------

display(gold_summary_df)
display(spark.table(region_table))
display(spark.table(category_table))
display(spark.table(monthly_table))
display(spark.table(top_products_table))
