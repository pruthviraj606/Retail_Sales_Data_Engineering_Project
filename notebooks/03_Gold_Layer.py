# Databricks notebook source
gold_df = spark.read \
    .format("delta") \
    .table("workspace.default.silver_sales")

display(gold_df.limit(5))

# COMMAND ----------

print("Total Records:", gold_df.count())
print("Total Columns:", len(gold_df.columns))

gold_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import sum, round, count

region_sales_df = gold_df.groupBy("Region") \
    .agg(
        round(sum("Sales"), 2).alias("Total_Sales"),
        round(sum("Profit"), 2).alias("Total_Profit"),
        sum("Quantity").alias("Total_Quantity"),
        count("Order_ID").alias("Total_Orders")
    ) \
    .orderBy("Region")

display(region_sales_df)

# COMMAND ----------

region_sales_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_sales_by_region")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_sales_by_region
# MAGIC ORDER BY Region;

# COMMAND ----------

from pyspark.sql.functions import sum, avg, round

category_sales_df = gold_df.groupBy("Category") \
    .agg(
        round(sum("Sales"), 2).alias("Total_Sales"),
        round(sum("Profit"), 2).alias("Total_Profit"),
        sum("Quantity").alias("Total_Quantity"),
        round(avg("Discount"), 2).alias("Average_Discount")
    ) \
    .orderBy("Total_Sales", ascending=False)

display(category_sales_df)

# COMMAND ----------

category_sales_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_sales_by_category")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_sales_by_category
# MAGIC ORDER BY Total_Sales DESC;

# COMMAND ----------

from pyspark.sql.functions import (
    year, month, sum, round
)

monthly_sales_df = gold_df.groupBy(
    year("Order_Date").alias("Order_Year"),
    month("Order_Date").alias("Order_Month")
).agg(
    round(sum("Sales"), 2).alias("Total_Sales"),
    round(sum("Profit"), 2).alias("Total_Profit"),
    sum("Quantity").alias("Total_Quantity")
).orderBy(
    "Order_Year",
    "Order_Month"
)

display(monthly_sales_df)

# COMMAND ----------

monthly_sales_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_monthly_sales")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_monthly_sales
# MAGIC ORDER BY Order_Year, Order_Month;

# COMMAND ----------

from pyspark.sql.functions import sum, round

subcategory_sales_df = gold_df.groupBy("Sub_Category") \
    .agg(
        round(sum("Sales"), 2).alias("Total_Sales"),
        round(sum("Profit"), 2).alias("Total_Profit"),
        sum("Quantity").alias("Total_Quantity")
    ) \
    .orderBy("Total_Sales", ascending=False)

display(subcategory_sales_df)

# COMMAND ----------

subcategory_sales_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_sales_by_subcategory")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_sales_by_subcategory
# MAGIC ORDER BY Total_Sales DESC;

# COMMAND ----------

from pyspark.sql.functions import sum, round

top_products_df = gold_df.groupBy(
    "Product_ID",
    "Product_Name"
).agg(
    round(sum("Sales"), 2).alias("Total_Sales"),
    round(sum("Profit"), 2).alias("Total_Profit"),
    sum("Quantity").alias("Total_Quantity")
).orderBy(
    "Total_Sales",
    ascending=False
).limit(10)

display(top_products_df)

# COMMAND ----------

top_products_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_top_10_products")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_top_10_products
# MAGIC ORDER BY Total_Sales DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.default LIKE 'gold_*';

# COMMAND ----------

gold_tables = [
    "gold_sales_by_region",
    "gold_sales_by_category",
    "gold_monthly_sales",
    "gold_sales_by_subcategory",
    "gold_top_10_products"
]

for table in gold_tables:
    df = spark.read.table(f"workspace.default.{table}")
    print(f"{table}: {df.count()} records")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_sales_by_region;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_sales_by_category
# MAGIC ORDER BY Total_Sales DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_monthly_sales
# MAGIC ORDER BY Order_Year, Order_Month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM gold_monthly_sales
# MAGIC ORDER BY Order_Year, Order_Month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM gold_monthly_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     Order_Year,
# MAGIC     SUM(Total_Sales) AS Yearly_Sales,
# MAGIC     SUM(Total_Profit) AS Yearly_Profit
# MAGIC FROM gold_monthly_sales
# MAGIC GROUP BY Order_Year
# MAGIC ORDER BY Order_Year;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_sales_by_subcategory
# MAGIC ORDER BY Total_Sales DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_top_10_products
# MAGIC ORDER BY Total_Sales DESC;

# COMMAND ----------

