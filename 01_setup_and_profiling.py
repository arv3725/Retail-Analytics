# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Step 1: Environment Setup and Dataset Profiling
# MAGIC **Project:** Incremental Medallion Architecture for Retail Analytics
# MAGIC **Dataset:** Dunnhumby - The Complete Journey
# MAGIC **Platform:** Databricks Free Edition (serverless, Unity Catalog)
# MAGIC
# MAGIC Goal of this notebook: create the catalog objects, confirm the raw files are readable,
# MAGIC and profile the data so later design decisions (batching, validation rules) are evidence-based.
# MAGIC Nothing here writes Bronze/Silver/Gold tables yet.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Catalog objects
# MAGIC Free Edition provides a `workspace` catalog. We create one schema for the project and
# MAGIC volumes for raw files (and, later, simulated incoming batches).

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "dunnhumby"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")       # original CSVs, never modified
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")   # simulated batch arrivals (Step 2)

RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
print("Raw path:", RAW_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Upload check
# MAGIC Upload the CSVs through **Catalog > workspace > dunnhumby > raw > Upload to this volume**.
# MAGIC Needed now: `transaction_data.csv`, `product.csv`, `hh_demographic.csv`.
# MAGIC Skip `causal_data.csv` for now (very large, not needed for the core KPIs).

# COMMAND ----------

files = dbutils.fs.ls(RAW_PATH)
for f in files:
    print(f"{f.name:30s} {f.size / 1e6:10.1f} MB")

print(files)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read raw files
# MAGIC `inferSchema` is used here **only for profiling**. In Bronze we will enforce explicit schemas.
# MAGIC Column names are lower-cased so the code does not depend on the source capitalisation.

# COMMAND ----------

from pyspark.sql import functions as F

def read_raw(name):
    df = (spark.read.option("header", True).option("inferSchema", True)
          .csv(f"{RAW_PATH}/{name}.csv"))
    return df.toDF(*[c.lower() for c in df.columns])

txn = read_raw("transaction_data")
prod = read_raw("product")
hh = read_raw("hh_demographic")

for name, df in [("transaction_data", txn), ("product", prod), ("hh_demographic", hh)]:
    print(f"\n=== {name} ===")
    df.printSchema()
    print("rows:", df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Sample records

# COMMAND ----------

display(txn.limit(10))

# COMMAND ----------

display(prod.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Built-in data profile
# MAGIC `dbutils.data.summarize` is the Databricks built-in profiler: per-column count, missing %,
# MAGIC distinct count, min/max/mean/std, quantiles and histograms. It replaces hand-written
# MAGIC null and summary-statistics code. (Distinct counts are approximate; exact figures follow in section 6.)
# MAGIC Screenshots of these outputs can go straight into the dissertation.

# COMMAND ----------

n = txn.count()
display(txn.summary())

# COMMAND ----------

display(prod.summary())

# COMMAND ----------

display(hh.summary())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Exact headline figures
# MAGIC The built-in profile covers ranges and distributions; this cell gives exact counts to quote in the report.

# COMMAND ----------

display(txn.select(
    F.min("day").alias("min_day"), F.max("day").alias("max_day"),
    F.min("week_no").alias("min_week"), F.max("week_no").alias("max_week"),
    F.min("trans_time").alias("min_time"), F.max("trans_time").alias("max_time"),
    F.countDistinct("household_key").alias("households"),
    F.countDistinct("basket_id").alias("baskets"),
    F.countDistinct("product_id").alias("products"),
    F.countDistinct("store_id").alias("stores"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Natural duplicates and suspicious values
# MAGIC These counts tell us how "clean" the source already is, and therefore how much
# MAGIC controlled fault injection is needed in Step 2.

# COMMAND ----------

full_dupes = n - txn.dropDuplicates().count()
key_cols = ["basket_id", "product_id", "day", "trans_time", "store_id", "quantity", "sales_value"]
key_dupes = n - txn.dropDuplicates(key_cols).count()

print("Total rows                         :", n)
print("Exact duplicate rows               :", full_dupes)
print("Duplicates on candidate business key:", key_dupes, key_cols)

# COMMAND ----------

display(txn.select(
    F.sum((F.col("quantity") <= 0).cast("int")).alias("qty_le_0"),
    F.sum((F.col("sales_value") <= 0).cast("int")).alias("sales_le_0"),
    F.sum((F.col("sales_value") < 0).cast("int")).alias("sales_negative"),
    F.sum(((F.col("quantity") > 0) & (F.col("sales_value") == 0)).cast("int")).alias("qty_pos_sales_zero"),
    F.sum((F.col("trans_time") > 2359).cast("int")).alias("time_invalid"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Referential integrity

# COMMAND ----------

orphan_products = (txn.select("product_id").distinct()
                   .join(prod.select("product_id"), "product_id", "left_anti").count())
print("Distinct transaction product_ids missing from product table:", orphan_products)

txn_hh = txn.select("household_key").distinct()
print("Households in transactions            :", txn_hh.count())
print("Households with demographics          :", hh.select("household_key").distinct().count())
print("Transaction households lacking demographics:",
      txn_hh.join(hh.select("household_key"), "household_key", "left_anti").count())

print("product_id unique in product table    :",
      prod.count() == prod.select("product_id").distinct().count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Arrival pattern (input to batch design)
# MAGIC Rows per week show how large each simulated batch would be if we batch by week.

# COMMAND ----------

weekly = txn.groupBy("week_no").agg(F.count("*").alias("rows"),
                                    F.countDistinct("day").alias("days"),
                                    F.round(F.sum("sales_value"), 2).alias("sales")).orderBy("week_no")
display(weekly)

# COMMAND ----------

daily = txn.groupBy("day").agg(F.count("*").alias("rows")).orderBy("day")
display(daily)

# COMMAND ----------

display(weekly.select(F.min("rows").alias("min_rows_per_week"),
                      F.round(F.avg("rows")).alias("avg_rows_per_week"),
                      F.max("rows").alias("max_rows_per_week"),
                      F.count("*").alias("weeks")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Category hierarchy (for Gold design)

# COMMAND ----------

display(prod.select(
    F.countDistinct("department").alias("departments"),
    F.countDistinct("commodity_desc").alias("commodities"),
    F.countDistinct("sub_commodity_desc").alias("sub_commodities"),
    F.countDistinct("brand").alias("brands"),
    F.countDistinct("manufacturer").alias("manufacturers"),
))

# COMMAND ----------

display(prod.groupBy("department").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Findings to record
# MAGIC Paste the outputs back into the chat; they feed the "Dataset Description" section of the dissertation.
# MAGIC - Row counts and file sizes for each table
# MAGIC - Null counts, ranges and the day/week span
# MAGIC - Natural duplicate count, non-positive quantity and sales counts
# MAGIC - Orphan product ids and demographic coverage
# MAGIC - Rows per week (min, average, max)

# COMMAND ----------

display(txn.groupBy("week_no").agg(F.min("day").alias("first_day"), F.max("day").alias("last_day"), F.count("*").alias("rows")).orderBy("week_no").limit(5))

# COMMAND ----------

display(txn.groupBy("week_no").agg(F.min("day").alias("first_day"), F.max("day").alias("last_day"), F.count("*").alias("rows")).orderBy("rows").limit(3))

# COMMAND ----------

