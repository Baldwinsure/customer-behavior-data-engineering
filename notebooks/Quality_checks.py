# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

SILVER_TABLE = "workspace.shopping_silver_schema.shopping_behavior_silver"
MONITOR_SCHEMA = "workspace.shopping_monitoring"
RESULTS_TABLE = f"{MONITOR_SCHEMA}.data_quality_results"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {MONITOR_SCHEMA}")

df = spark.table(SILVER_TABLE)
run_ts = spark.sql("SELECT current_timestamp() as ts").collect()[0]["ts"]

# Helper: create one result row
def make_result(check_name: str, bad_rows: int):
    status = "PASS" if bad_rows == 0 else "FAIL"
    return (run_ts, check_name, int(bad_rows), status)

results = []

# 1) customer_id not null
bad_customer_id = df.filter(F.col("customer_id").isNull()).count()
results.append(make_result("customer_id_not_null", bad_customer_id))

# 2) age range
bad_age = df.filter(~F.col("age").between(13, 100)).count()
results.append(make_result("age_between_13_100", bad_age))

# 3) rating range
bad_rating = df.filter(~F.col("review_rating").between(0, 5)).count()
results.append(make_result("review_rating_between_0_5", bad_rating))

# 4) purchase amount > 0
bad_amount = df.filter(F.col("purchase_amount_usd") <= 0).count()
results.append(make_result("purchase_amount_gt_0", bad_amount))

schema = StructType([
    StructField("run_ts", TimestampType(), False),
    StructField("check_name", StringType(), False),
    StructField("bad_rows", IntegerType(), False),
    StructField("status", StringType(), False),
])

results_df = spark.createDataFrame(results, schema=schema)

# Append results to monitoring table (keep history)
(results_df.write.format("delta")
 .mode("append")
 .saveAsTable(RESULTS_TABLE))

display(results_df)

# Fail pipeline if any check failed
failed = results_df.filter(F.col("status") == "FAIL").count()
if failed > 0:
    raise Exception(f"❌ DATA QUALITY FAILED: {failed} checks failed. See {RESULTS_TABLE}")
else:
    print(f"✅ All checks passed. Logged to {RESULTS_TABLE}")


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * 
# MAGIC FROM workspace.shopping_monitoring.data_quality_results
# MAGIC ORDER BY run_ts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.shopping_monitoring;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS workspace.shopping_monitoring.pipeline_watermarks (
# MAGIC   pipeline_name STRING,
# MAGIC   last_processed_ts TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC -- create a starting row if not exists
# MAGIC MERGE INTO workspace.shopping_monitoring.pipeline_watermarks t
# MAGIC USING (SELECT 'silver_from_bronze' AS pipeline_name, TIMESTAMP('1900-01-01') AS last_processed_ts) s
# MAGIC ON t.pipeline_name = s.pipeline_name
# MAGIC WHEN NOT MATCHED THEN INSERT *;
# MAGIC