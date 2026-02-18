# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Notebook : Bronze(Table -> Bronze Delta safe)

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG workspace;

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

## Getting the raw data from the data warehouse
source_table = "workspace.default.shopping_behavior_updated"

## Creating a schema for our data
bronze_schema = "workspace.shopping_bronze_schema"

## Where our actual data is stored
bronze_table = "workspace.shopping_bronze_schema.shopping_behavior_bronze"

# Read the source table
df = spark.table(source_table)

# Clean the column names
def clean_col(name):
    return (
        name.strip()
            .lower()
            .replace("(", "")
            .replace(")", "")
            .replace(" ", "_")
    )

for col in df.columns:
    df = df.withColumnRenamed(col, clean_col(col))

# ✅ Add ingestion metadata (optional but best practice)
df = (
    df.withColumn("_ingest_ts", F.current_timestamp())
      .withColumn("_source_table", F.lit(source_table))
)

# ✅ Add a row fingerprint so we can avoid inserting duplicates every run
business_cols = [c for c in df.columns if not c.startswith("_")]

df = df.withColumn(
    "_row_hash",
    F.sha2(
        F.concat_ws(
            "||",
            *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in business_cols]
        ),
        256
    )
)

# Create the schema (keep this)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {bronze_schema}")

# ❌ REMOVE THIS for incremental (do NOT drop Bronze each run)
# spark.sql(f"DROP TABLE IF EXISTS {bronze_table}")

# ✅ Incremental write:
# If table exists -> MERGE insert only new rows
# If table doesn't exist -> create it
if spark.catalog.tableExists(bronze_table):
    bronze_dt = DeltaTable.forName(spark, bronze_table)

    (
        bronze_dt.alias("t")
        .merge(
            df.alias("s"),
            "t._row_hash = s._row_hash"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        df.write.format("delta")
          .mode("overwrite")
          .saveAsTable(bronze_table)
    )

print(f"✅ Incremental Bronze load complete: {bronze_table}")

display(spark.table(bronze_table).orderBy(F.col("_ingest_ts").desc()).limit(5))


# COMMAND ----------

