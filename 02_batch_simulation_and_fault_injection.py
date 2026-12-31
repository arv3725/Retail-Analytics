# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Step 2: Batch Simulation and Fault Injection
# MAGIC **Input:** raw `transaction_data.csv` (read with an explicit schema)
# MAGIC **Output:** weekly CSV batches in the `landing` volume, a day-to-date reference table, and ground-truth QA tables.
# MAGIC
# MAGIC Design (from Step 1 profiling):
# MAGIC - One delivery per `week_no` (102 batches). Week 1 is a partial week (days 1-5).
# MAGIC - `day` 1 is mapped to a fixed synthetic date; day 6 (start of week 2) is a Monday.
# MAGIC - Faults are chosen with a hash of the row, so the run is fully reproducible (no `rand()`).
# MAGIC - Every injected fault is recorded in a manifest, so later tests can compare the pipeline with exact expected counts.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "dunnhumby"
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing/transactions"

SEED = 42
ANCHOR = "2017-01-04"          # synthetic date for day 1 (a Wednesday), so day 6 is a Monday
EXPECTED_ROWS = 2_595_732      # from Step 1 profiling

# Out-of-order arrival: these two weeks swap their delivery positions
LATE_SWAP = (50, 51)
# Replay: delivery 103 is an exact re-send of the file for this week
REPLAY_OF_WEEK = 20

# Fault rates as a fraction of eligible (clean) rows
MUTATION_RATES = [
    ("NULL_HOUSEHOLD", 0.0005),
    ("NULL_BASKET", 0.0005),
    ("NULL_PRODUCT", 0.0005),
    ("NEG_QUANTITY", 0.0020),
    ("NEG_SALES", 0.0020),
    ("BAD_TIME", 0.0010),
    ("ORPHAN_PRODUCT", 0.0010),
]
DUP_WITHIN_RATE = 0.005   # copy delivered again inside the same batch
DUP_CROSS_RATE = 0.003    # copy re-delivered 1-5 batches later

SCHEMA_DDL = ("household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT, "
              "sales_value DECIMAL(10,2), store_id INT, retail_disc DECIMAL(10,2), trans_time INT, "
              "week_no INT, coupon_disc DECIMAL(10,2), coupon_match_disc DECIMAL(10,2)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read raw data with an explicit schema
# MAGIC Column order in the source file matches the schema, so columns are bound by position.
# MAGIC `basket_id` needs BIGINT (values reach about 4.2e10). Money columns use DECIMAL(10,2) to avoid float error in later reconciliation.

# COMMAND ----------

raw = (spark.read.option("header", True).option("mode", "FAILFAST")
       .schema(SCHEMA_DDL).csv(f"{RAW_PATH}/transaction_data.csv"))

n_raw = raw.count()
assert n_raw == EXPECTED_ROWS, f"Row count {n_raw} differs from profiling ({EXPECTED_ROWS})"
print("rows:", n_raw)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Decimal fidelity check
# MAGIC Confirms no money value has more than 2 decimals, so DECIMAL(10,2) loses nothing. Expected: 0.

# COMMAND ----------

as_text = spark.read.option("header", True).csv(f"{RAW_PATH}/transaction_data.csv")  # all strings
money_cols = [c for c in as_text.columns if c.lower() in
              ("sales_value", "retail_disc", "coupon_disc", "coupon_match_disc")]
bad_fmt = as_text.filter(
    " OR ".join([f"NOT ({c} RLIKE '^-?[0-9]+(\\\\.[0-9]{{1,2}})?$')" for c in money_cols]))
print("money columns:", money_cols)
print("values not representable as DECIMAL(10,2):", bad_fmt.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Day-to-date reference table
# MAGIC `trans_date = ANCHOR + (day - 1)`. This synthetic mapping is documented in the report and reused by Silver and Gold.

# COMMAND ----------

cal = (raw.select("day", "week_no").distinct()
       .withColumn("trans_date", F.expr(f"date_add(DATE'{ANCHOR}', day - 1)")))
assert cal.count() == cal.select("day").distinct().count(), "a day maps to more than one week_no"

cal.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.ref_day_calendar")
display(spark.table(f"{CATALOG}.{SCHEMA}.ref_day_calendar").orderBy("day").limit(10))
display(spark.table(f"{CATALOG}.{SCHEMA}.ref_day_calendar")
        .agg(F.min("trans_date"), F.max("trans_date"), F.countDistinct("day")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Natural baseline
# MAGIC Rule violations already present in the source. Later, Silver rejections should equal
# MAGIC *natural violations + injected violations*, so these are recorded before any injection.

# COMMAND ----------

valid_time = (F.col("trans_time").between(0, 2359)) & ((F.col("trans_time") % 100) < 60)
eligible = ((F.col("quantity") > 0) & (F.col("sales_value") > 0) & valid_time)

baseline = raw.agg(
    F.count("*").alias("total_rows"),
    F.sum((F.col("quantity") <= 0).cast("int")).alias("qty_le_0"),
    F.sum((F.col("sales_value") <= 0).cast("int")).alias("sales_le_0"),
    F.sum((~valid_time).cast("int")).alias("invalid_time"),
    F.sum(eligible.cast("int")).alias("eligible_clean_rows"),
)
baseline.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.qa_source_baseline")
display(baseline)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Assign faults
# MAGIC Each row gets a stable key (hash of all columns; Step 1 found no duplicate rows) and two hash-based draws.
# MAGIC Only eligible rows are touched, so injected faults are never confused with natural ones.

# COMMAND ----------

SRC_COLS = raw.columns

base = raw.withColumn("row_key", F.xxhash64(*SRC_COLS))
u1 = F.pmod(F.xxhash64(F.col("row_key"), F.lit(SEED)), F.lit(100000)) / 100000.0
u2 = F.pmod(F.xxhash64(F.col("row_key"), F.lit(SEED + 1)), F.lit(100000)) / 100000.0

fault = None
lo = 0.0
for name, rate in MUTATION_RATES:
    cond = eligible & (u1 >= lo) & (u1 < lo + rate)
    fault = F.when(cond, F.lit(name)) if fault is None else fault.when(cond, F.lit(name))
    lo += rate
fault = fault.otherwise(F.lit("NONE"))

a, b = LATE_SWAP
base = (base
        .withColumn("fault_type", fault)
        .withColumn("dup_type",
                    F.when((F.col("fault_type") == "NONE") & eligible & (u2 < DUP_WITHIN_RATE), "DUP_WITHIN")
                     .when((F.col("fault_type") == "NONE") & eligible & (u2 >= DUP_WITHIN_RATE)
                           & (u2 < DUP_WITHIN_RATE + DUP_CROSS_RATE) & (F.col("week_no") <= 97), "DUP_CROSS")
                     .otherwise("NONE"))
        # delivery position: weeks a and b swap places (out-of-order arrival)
        .withColumn("batch_seq", F.when(F.col("week_no") == a, F.lit(b))
                                  .when(F.col("week_no") == b, F.lit(a))
                                  .otherwise(F.col("week_no"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Build delivered rows
# MAGIC Mutations change a clean row; duplicates are extra copies of clean rows.

# COMMAND ----------

def mutate(df, col, fault_name, new_value):
    return df.withColumn(col, F.when(F.col("fault_type") == fault_name, new_value).otherwise(F.col(col)))

mutated = base
mutated = mutate(mutated, "household_key", "NULL_HOUSEHOLD", F.lit(None).cast("int"))
mutated = mutate(mutated, "basket_id", "NULL_BASKET", F.lit(None).cast("bigint"))
mutated = mutate(mutated, "product_id", "NULL_PRODUCT", F.lit(None).cast("int"))
mutated = mutate(mutated, "quantity", "NEG_QUANTITY", -F.col("quantity"))
mutated = mutate(mutated, "sales_value", "NEG_SALES", -F.col("sales_value"))
mutated = mutate(mutated, "trans_time", "BAD_TIME", F.lit(2400) + (F.col("trans_time") % 100))
mutated = mutate(mutated, "product_id", "ORPHAN_PRODUCT", F.lit(999999999))

main = mutated.select(*SRC_COLS, "row_key", "fault_type", "batch_seq", "week_no".__add__("") if False else F.col("week_no").alias("src_week"))

dup_within = (base.filter("dup_type = 'DUP_WITHIN'")
              .select(*SRC_COLS, "row_key", F.col("dup_type").alias("fault_type"),
                      "batch_seq", F.col("week_no").alias("src_week")))

dup_cross = (base.filter("dup_type = 'DUP_CROSS'")
             .select(*SRC_COLS, "row_key", F.col("dup_type").alias("fault_type"),
                     (F.col("batch_seq") + 1 + F.pmod(F.xxhash64(F.col("row_key"), F.lit(SEED + 2)), F.lit(5))
                      ).cast("int").alias("batch_seq"),
                     F.col("week_no").alias("src_week")))

delivered = (main.unionByName(dup_within).unionByName(dup_cross)
             .withColumn("batch_id", F.lpad(F.col("batch_seq").cast("string"), 4, "0")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Ground-truth manifest and expected counts

# COMMAND ----------

manifest = (delivered.filter("fault_type <> 'NONE'")
            .select("row_key", "fault_type", "batch_seq", "src_week"))
manifest.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.qa_fault_manifest")

summary = spark.table(f"{CATALOG}.{SCHEMA}.qa_fault_manifest").groupBy("fault_type").count().orderBy("fault_type")
display(summary)

# COMMAND ----------

per_batch = (delivered.groupBy("batch_seq", "batch_id").count().withColumnRenamed("count", "delivered_rows"))
plan = (per_batch.withColumn("kind", F.when(F.col("batch_seq").isin(*LATE_SWAP), "OUT_OF_ORDER").otherwise("NORMAL"))
        .withColumn("source_week", F.when(F.col("batch_seq") == a, F.lit(b))
                                    .when(F.col("batch_seq") == b, F.lit(a))
                                    .otherwise(F.col("batch_seq"))))

replay_rows = per_batch.filter(F.col("batch_seq") == REPLAY_OF_WEEK).first()["delivered_rows"]
replay = spark.createDataFrame(
    [(103, "0103", replay_rows, "REPLAY", REPLAY_OF_WEEK)],
    "batch_seq INT, batch_id STRING, delivered_rows LONG, kind STRING, source_week INT")
plan = plan.unionByName(replay)
plan.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.qa_delivery_plan")

total_expected = delivered.count() + replay_rows
print("clean source rows        :", n_raw)
print("delivered incl. dup copies:", total_expected - replay_rows)
print("replay rows (delivery 103):", replay_rows)
print("TOTAL rows expected in landing:", total_expected)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Write weekly batch files
# MAGIC One CSV file per batch folder (`batch_id=0001` ... `batch_id=0102`). Null keys are written as empty fields.
# MAGIC Delivery 103 is a byte-identical copy of the file for `REPLAY_OF_WEEK`.

# COMMAND ----------

(delivered.select(*SRC_COLS, "batch_id")
 .repartition("batch_id")
 .write.mode("overwrite").partitionBy("batch_id")
 .option("header", True).csv(LANDING))

dbutils.fs.cp(f"{LANDING}/batch_id={REPLAY_OF_WEEK:04d}", f"{LANDING}/batch_id=0103", recurse=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Verify landing zone
# MAGIC Expected: 103 batch folders, one CSV in each, and a row total equal to the figure printed in section 6.

# COMMAND ----------

folders = [f for f in dbutils.fs.ls(LANDING) if f.name.startswith("batch_id=")]
print("batch folders:", len(folders))

multi = []
for f in folders:
    csvs = [x for x in dbutils.fs.ls(f.path) if x.name.endswith(".csv")]
    if len(csvs) != 1:
        multi.append((f.name, len(csvs)))
print("folders without exactly one CSV:", multi)

landed = (spark.read.option("header", True).schema(SCHEMA_DDL + ", batch_id STRING").csv(LANDING))
n_landed = landed.count()
print("rows landed:", n_landed, "| expected:", total_expected, "| match:", n_landed == total_expected)

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.qa_delivery_plan").orderBy("batch_seq").limit(110))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Findings to record
# MAGIC Paste back: decimal fidelity result, calendar min/max date, baseline table, fault counts by type,
# MAGIC the section 6 totals, and the section 8 verification lines.

# COMMAND ----------

pat = r'^-?[0-9]+(\.[0-9]{1,2})?$'
for c in money_cols:
    print(c, as_text.filter(F.col(c).isNotNull() & ~F.col(c).rlike(pat)).count())

bad_any = F.lit(False)
for c in money_cols:
    bad_any = bad_any | (F.col(c).isNotNull() & ~F.col(c).rlike(pat))
display(as_text.filter(bad_any).select("*").limit(20))

# COMMAND ----------

for c in ["SALES_VALUE", "RETAIL_DISC"]:
    bad = as_text.filter(~F.col(c).rlike(pat))
    samples = [r[0] for r in bad.select(c).distinct().limit(10).collect()]
    max_dec = bad.agg(F.max(F.length(F.regexp_extract(c, r'\.(\d+)$', 1)))).first()[0]
    print(c, "| samples:", samples, "| max decimals:", max_dec)

# COMMAND ----------

