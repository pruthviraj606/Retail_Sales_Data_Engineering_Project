# Databricks notebook source
spark.sql("SELECT current_catalog(), current_schema()").show()

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC workspace.default.retail_volume;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN workspace.default;
# MAGIC

# COMMAND ----------

display(dbutils.fs.ls(
    "/Volumes/workspace/default/retail_volume/"
))

# COMMAND ----------

file_path = "/Volumes/workspace/default/retail_volume/Sample - Superstore.csv"

bronze_df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(file_path)

# COMMAND ----------

display(bronze_df.limit(5))

# COMMAND ----------

print("Total Rows:", bronze_df.count())
print("Total Columns:", len(bronze_df.columns))

# COMMAND ----------

bronze_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

missing_values = bronze_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in bronze_df.columns
])

display(missing_values)

# COMMAND ----------

total_records = bronze_df.count()

unique_records = bronze_df.dropDuplicates().count()

duplicate_records = total_records - unique_records

print("Total Records:", total_records)
print("Unique Records:", unique_records)
print("Duplicate Records:", duplicate_records)

# COMMAND ----------

import re

# Rename columns by replacing spaces with underscores
for old_name in bronze_df.columns:
    new_name = re.sub(r"[ ,;{}()\n\t=]+", "_", old_name.strip())

    bronze_df = bronze_df.withColumnRenamed(
        old_name,
        new_name
    )

# Display updated column names
print(bronze_df.columns)

# COMMAND ----------

bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.bronze_sales")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.bronze_sales
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM workspace.default.bronze_sales;

# COMMAND ----------

