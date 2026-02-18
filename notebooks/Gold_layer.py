# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold Layer
# MAGIC - Create KPI table
# MAGIC - Analyze category performance
# MAGIC - Measure subscriber impact
# MAGIC - Build customer segments
# MAGIC - Prepare for dashboards

# COMMAND ----------

#getting our silver layer date 

from pyspark.sql import functions as F
from pyspark.sql.window import Window

silver_table =  "workspace.shopping_silver_schema.shopping_behavior_silver"

df = spark.read.table(silver_table)

display(df)


# COMMAND ----------

#getting the KPIS(total_transactions,unique_customers,average_purchase_amount,Average rating,subcriber rate,discount rate)
kpis = df.agg(
       F.count("*").alias("total_transactions"),
       F.countDistinct("customer_id").alias("Unique_customers"),
       F.avg("purchase_amount_usd").alias("Average_purchase_amount"),
       F.avg("review_rating").alias("Average_rating"),
       F.avg(F.col("is_subscriber").cast("int")).alias("subscriber_rate"),
       F.avg(F.col("is_discounted").cast("int")).alias("discount_rate"),
)

gold_schema = "workspace.shopping_gold_schema"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gold_schema}")

kpis.write.format("delta").mode("overwrite").saveAsTable(f"{gold_schema}.kpis")


# COMMAND ----------

#category Perfomance (which category makes the most money,which has the best reviews and which sells the most)
category_performance = df.groupBy("category").agg(
       F.sum("purchase_amount_usd").alias("total_sales"),
       F.avg("review_rating").alias("average_rating"),
       F.count("*").alias("total_products_sold"),
).orderBy(F.desc("total_sales"))

display(category_performance)

category_performance.write.format("delta").mode("overwrite").saveAsTable(f"{gold_schema}.category_performance")

# COMMAND ----------

#subscriber impact 
subscriber_impact = df.groupBy("is_subscriber").agg(
       F.sum("purchase_amount_usd").alias("total_sales"),
       F.avg("review_rating").alias("average_rating"),
       F.count("*").alias("total_products_sold"),
).orderBy(F.desc("total_sales"))

display(subscriber_impact)

subscriber_impact.write.format("delta").mode("overwrite").saveAsTable(f"{gold_schema}.subscriber_impact")

# COMMAND ----------

#Customer Segmentation (High Value Customer,Big spender,loyal Customer and standard )
customer_metric = (
    df.groupBy("customer_id")
    .agg(
        F.avg("purchase_amount_usd").alias("avg_spend"),
        F.sum("purchase_amount_usd").alias("lifetime_value"),
        F.max("previous_purchases").alias("loyalty"),
        F.max(F.col("is_subscriber").cast("int")).alias("is_subscriber_int"),
    )
)

customer_segmentation = (
    customer_metric
    .withColumn("segment",
                F.when((F.col("lifetime_value") > 50) & (F.col("loyalty") > 20) & (F.col("is_subscriber_int") == 1), "High Value Customer")
                .when(F.col("lifetime_value") > 90, "big Spender")
                .when(F.col("loyalty")>20, "Loyal Customer")
                .otherwise("Standard Customer")
                ))
    
display(customer_segmentation)

customer_segmentation.write.format("delta").mode("overwrite").saveAsTable(f"{gold_schema}.customer_segmentation")

# COMMAND ----------

