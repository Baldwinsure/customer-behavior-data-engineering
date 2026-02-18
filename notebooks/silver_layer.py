# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Source
bronze_table = "workspace.shopping_bronze_schema.shopping_behavior_bronze"

# Target
silver_schema = "workspace.shopping_silver_schema"
silver_table  = "workspace.shopping_silver_schema.shopping_behavior_silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema}")

# ✅ Always read from Bronze
bronze_df = spark.table(bronze_table)

# ✅ Watermark: last _ingest_ts already processed in Silver
if spark.catalog.tableExists(silver_table):
    last_ts = spark.table(silver_table).agg(F.max("_ingest_ts").alias("mx")).collect()[0]["mx"]
    if last_ts is None:
        last_ts = "1900-01-01"
else:
    last_ts = "1900-01-01"

print("✅ Silver watermark:", last_ts)

# ✅ Only NEW rows from Bronze
df = bronze_df.filter(F.col("_ingest_ts") > F.lit(last_ts))
new_rows = df.count()
print("✅ New rows to process:", new_rows)

if new_rows == 0:
    print("✅ Nothing new. Silver finished.")
else:
    # Trim strings (FIXED: assign back)
    for col_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(col_name, F.trim(F.col(col_name)))

    # Make booleans from yes/no (handle Yes/yes)
    df = (df
        .withColumn("is_subscriber", F.lower(F.col("subscription_status")) == F.lit("yes"))
        .withColumn("is_discounted", F.lower(F.col("discount_applied")) == F.lit("yes"))
        .drop("subscription_status", "discount_applied")
    )

    # Age band
    df = df.withColumn(
        "age_band",
        F.when(F.col("age") < 25, "18-24")
         .when(F.col("age") < 35, "25-34")
         .when(F.col("age") < 45, "35-44")
         .when(F.col("age") < 55, "45-54")
         .otherwise("55+")
    )

    # Data quality filters (workable rows only)
    df = df.filter(F.col("age").between(13, 100))
    df = df.filter(F.col("purchase_amount_usd").between(1, 5000))
    df = df.filter(F.col("review_rating").between(0, 5))

    # Deduplicate new batch (latest ingest wins)
    w = Window.partitionBy("customer_id", "item_purchased", "season").orderBy(F.col("_ingest_ts").desc())
    df = df.withColumn("row_num", F.row_number().over(w)).filter(F.col("row_num") == 1).drop("row_num")

    # ✅ MERGE into Silver
    if spark.catalog.tableExists(silver_table):
        silver_dt = DeltaTable.forName(spark, silver_table)
        (silver_dt.alias("t")
            .merge(
                df.alias("s"),
                """
                t.customer_id = s.customer_id
                AND t.item_purchased = s.item_purchased
                AND t.season = s.season
                """
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df.write.format("delta").mode("overwrite").saveAsTable(silver_table)

    print(f"✅ Silver updated: {silver_table}")
    display(spark.table(silver_table).limit(5))


# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS workspace.shopping_silver_schema.shopping_behavior_silver;
# MAGIC