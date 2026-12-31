# Databricks notebook source
silver_df = spark.read\
    .format("delta")\
    .table("workspace.default.bronze_sales")

display(silver_df.limit(5))

# COMMAND ----------

print("Total Rows:", silver_df.count())
print("Total Columns:", len(silver_df.columns))
silver_df.printSchema()

# COMMAND ----------

silver_df.select("Order_Date", "Ship_Date").show(5)
silver_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

null_counts = silver_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in silver_df.columns
])

display(null_counts)

# COMMAND ----------

total_records = silver_df.count()

unique_records = silver_df.dropDuplicates().count()

duplicate_records = total_records - unique_records

print("Total Records:", total_records)
print("Unique Records:", unique_records)
print("Duplicate Records:", duplicate_records)

# COMMAND ----------

silver_df.select(
    "Sales",
    "Quantity",
    "Discount",
    "Profit"
).describe().show()

# COMMAND ----------

silver_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

silver_df.filter(
    ~col("Sales").rlike("^[0-9]+(\\.[0-9]+)?$")
).select("Sales").distinct().show(20, False)

silver_df.filter(
    ~col("Quantity").rlike("^[0-9]+$")
).select("Quantity").distinct().show(20, False)

silver_df.filter(
    ~col("Discount").rlike("^[0-9]+(\\.[0-9]+)?$")
).select("Discount").distinct().show(20, False)

# COMMAND ----------

silver_df.filter(
    ~col("Sales").rlike("^[0-9]+(\\.[0-9]+)?$")
).select(
    "Row_ID",
    "Product_Name",
    "Sales",
    "Quantity",
    "Discount",
    "Profit"
).show(10, False)

# COMMAND ----------

file_path = "/Volumes/workspace/default/retail_volume/Sample - Superstore.csv"

test_df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("quote", '"') \
    .option("escape", '"') \
    .option("multiLine", "true") \
    .load(file_path)

display(test_df.filter("`Row ID` = 33"))

# COMMAND ----------

import pandas as pd

pandas_df = pd.read_csv(
    "/Volumes/workspace/default/retail_volume/Sample - Superstore.csv",
    encoding="cp1252"
)

display(pandas_df[pandas_df["Row ID"] == 33])

# COMMAND ----------

file_path = "/Volumes/workspace/default/retail_volume/Sample - Superstore.csv"

raw_df = spark.read.text(file_path)

display(raw_df.filter(raw_df.value.contains('"Acco Pressboard Covers')))

# COMMAND ----------

corrected_df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("quote", '"') \
    .option("escape", '"') \
    .option("multiLine", "false") \
    .option("mode", "FAILFAST") \
    .load(file_path)

display(
    corrected_df.filter(col("Row ID") == 33)
)

# COMMAND ----------

from pyspark.sql.functions import col

silver_df = corrected_df \
    .withColumn("Sales", col("Sales").cast("double")) \
    .withColumn("Quantity", col("Quantity").cast("integer")) \
    .withColumn("Discount", col("Discount").cast("double")) \
    .withColumn("Profit", col("Profit").cast("double"))

# COMMAND ----------

silver_df.printSchema()

# COMMAND ----------

print("Total Records:", silver_df.count())
print("Total Columns:", len(silver_df.columns))

silver_df.select(
    "Sales", "Quantity", "Discount", "Profit"
).describe().show()

# COMMAND ----------

display(
    silver_df.filter(col("`Row ID`") == 33)
)

# COMMAND ----------

import re

for old_name in silver_df.columns:
    new_name = re.sub(r"[ ,;{}()\n\t=]+", "_", old_name.strip())
    silver_df = silver_df.withColumnRenamed(old_name, new_name)

print(silver_df.columns)

# COMMAND ----------

silver_df.printSchema()

# COMMAND ----------

silver_df = silver_df.withColumnRenamed(
    "Sub-Category",
    "Sub_Category"
)

silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.silver_sales")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM workspace.default.silver_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.silver_sales
# MAGIC LIMIT 10;

# COMMAND ----------

