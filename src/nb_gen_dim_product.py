# folder: gold
# %%
%%configure
{
    "driverMemory": "28g",
    "driverCores": 4,
    "executorMemory": "28g",
    "executorCores": 4,
    "numExecutors": 2,
    "conf": {
        "spark.sql.shuffle.partitions": "8",
        "spark.microsoft.delta.optimizeWrite.enabled": "true",
        "spark.sql.session.timeZone": "UTC"
    }
}

# %% tags=["parameters"]
run_id = "manual"
env = "dev"
storage_account = "adlsdev01"
scale_tier = "s"
seed = 20260812
full_reload = "false"

# %%
# -------------------------------------------------------------------------
# nb_gen_dim_product
# Generate the product dimension (SCD Type 1).
# Idempotency: full overwrite.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_gen_dim_product")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_gold.dim_product"

SEED = int(seed)
TIER_MAP = {"xs": 100, "s": 1_000, "m": 10_000, "l": 100_000}
N_PRODUCTS = TIER_MAP.get(scale_tier, 1_000)

started_at = dt.datetime.utcnow()

CATEGORIES = [
    ("electronics", ["phones", "laptops", "wearables", "audio"]),
    ("home",        ["furniture", "decor", "kitchen", "bedding"]),
    ("apparel",     ["mens", "womens", "kids", "accessories"]),
    ("sports",      ["fitness", "outdoor", "footwear", "cycling"]),
    ("books",       ["fiction", "nonfiction", "education", "comics"])
]

# Flatten category/subcategory arrays with deterministic indices
CAT_FLAT = [c for c, _ in CATEGORIES]
SUB_FLAT = {i: subs for i, (_, subs) in enumerate(CATEGORIES)}

partitions = max(1, min(16, math.ceil(N_PRODUCTS / 10_000)))

products = (
    spark.range(0, N_PRODUCTS, step=1, numPartitions=partitions)
         .withColumnRenamed("id", "_sk")
         .withColumn("product_id", F.col("_sk") + F.lit(200_000_000))
)

products = (
    products
    .withColumn("h_cat",   F.pmod(F.xxhash64(F.col("product_id"), F.lit(SEED + 1)), F.lit(len(CAT_FLAT))).cast("int"))
    .withColumn("category", F.element_at(F.array(*[F.lit(c) for c in CAT_FLAT]), F.col("h_cat") + 1))
    .withColumn("subs",    F.element_at(F.array(*[F.lit(s) for s in SUB_FLAT[0]]), 1))  # placeholder, replaced below
    .drop("subs")
)

# Build subcategory per category deterministically via a small lookup DataFrame
lookup_rows = []
for cat_idx, subs in SUB_FLAT.items():
    for sub_idx, sub in enumerate(subs):
        lookup_rows.append((cat_idx, sub_idx, sub))
lookup = spark.createDataFrame(lookup_rows, "cat_idx INT, sub_idx INT, subcategory STRING")

products = (
    products
    .withColumn("sub_idx", F.pmod(F.xxhash64(F.col("product_id"), F.lit(SEED + 2)), F.lit(4)).cast("int"))
    .join(lookup.withColumnRenamed("cat_idx", "h_cat"),
          ["h_cat", "sub_idx"], "left")
    .withColumn("sku", F.concat(F.upper(F.col("category")),
                                 F.lit("-"),
                                 F.lpad(F.col("product_id").cast("string"), 8, "0")))
    .withColumn("unit_price",
                F.round(F.lit(5.0) + F.pmod(F.xxhash64(F.col("product_id"), F.lit(SEED + 3)), F.lit(995_000)) / F.lit(100.0), 2)
                .cast("decimal(18,2)"))
    .withColumn("is_active",
                F.pmod(F.xxhash64(F.col("product_id"), F.lit(SEED + 4)), F.lit(100)).cast("int") < 95)
    .withColumn("product_sk", F.col("_sk"))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id",    F.lit(RUN_ID))
    .select("product_sk", "product_id", "sku", "category", "subcategory", "unit_price", "is_active", "_ingest_ts", "_run_id")
)

# Unknown member
unknown = spark.createDataFrame(
    [(-1, -1, "UNK-00000000", "unknown", "unknown", 0.00, False, dt.datetime.utcnow(), RUN_ID)],
    "product_sk BIGINT, product_id BIGINT, sku STRING, category STRING, subcategory STRING, "
    "unit_price DECIMAL(18,2), is_active BOOLEAN, _ingest_ts TIMESTAMP, _run_id STRING")

products = products.unionByName(unknown)

# -------------------------------------------------------------------------
# Write
# -------------------------------------------------------------------------
(products.write.format("delta").mode("overwrite")
   .option("overwriteSchema", "false")
   .saveAsTable(TARGET_TABLE))

rows_written = products.count()

# -------------------------------------------------------------------------
# DQ
# -------------------------------------------------------------------------
total = spark.table(TARGET_TABLE).count()
distinct = spark.table(TARGET_TABLE).select("product_sk").distinct().count()
pk_ok = (spark.table(TARGET_TABLE).where("product_sk IS NOT NULL AND product_id IS NOT NULL").count() == total and
         total == distinct)
price_ok = spark.table(TARGET_TABLE).where("unit_price < 0").count() == 0

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null_unique", "fail", 0 if pk_ok else 1, pk_ok, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "unit_price_non_negative", "fail", 0 if price_ok else 1, price_ok, dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

# -------------------------------------------------------------------------
# Audit + exit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, None, 0, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
      (ended_at - started_at).total_seconds())],
    "run_id STRING, pipeline_job_id STRING, activity_run_id STRING, notebook_name STRING, pool_name STRING, "
    "target_table STRING, load_date DATE, rows_read BIGINT, rows_written BIGINT, rows_quarantined BIGINT, "
    "status STRING, error_message STRING, started_at TIMESTAMP, ended_at TIMESTAMP, duration_sec DOUBLE")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/run_audit"))

mssparkutils.notebook.exit(json.dumps({
    "status": "SUCCEEDED",
    "run_id": RUN_ID,
    "notebook": NOTEBOOK,
    "target_table": TARGET_TABLE,
    "rows_written": rows_written
}))
