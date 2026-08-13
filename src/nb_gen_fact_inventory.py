# folder: bronze
# %%
%%configure
{
    "driverMemory": "28g",
    "driverCores": 4,
    "executorMemory": "28g",
    "executorCores": 4,
    "numExecutors": 4,
    "conf": {
        "spark.sql.shuffle.partitions": "32",
        "spark.microsoft.delta.optimizeWrite.enabled": "true",
        "spark.sql.session.timeZone": "UTC"
    }
}

# %% tags=["parameters"]
run_id = "manual"
env = "dev"
storage_account = "adlsdev01"
load_date = "2026-08-01"
scale_tier = "s"
seed = 20260812

# %%
# -------------------------------------------------------------------------
# nb_gen_fact_inventory
# Generate mock raw inventory JSON files in bronze/erp/inventory/_raw/.
# One snapshot per load_date. Overwrites the partition on rerun.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_gen_fact_inventory")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_PATH = f"{LAKE}/bronze/erp/inventory/_raw"

SEED = int(seed)
LOAD_DATE = dt.date.fromisoformat(load_date)

TIER_PRODUCTS = {"xs": 100, "s": 1_000, "m": 10_000, "l": 100_000}
TIER_STORES = {"xs": 10, "s": 100, "m": 1_000, "l": 10_000}
N_PRODUCTS = TIER_PRODUCTS.get(scale_tier, 1_000)
N_STORES = TIER_STORES.get(scale_tier, 100)
# One inventory row per active store-product combination, throttled for xs/s tiers
N_INVENTORY = min(N_PRODUCTS * N_STORES, 2_000_000)

PRODUCT_BASE = 200_000_000
STORE_BASE   = 400_000_000

started_at = dt.datetime.utcnow()

partitions = max(1, min(200, math.ceil(N_INVENTORY / 50_000)))

# Generate inventory snapshot deterministically
inventory = (
    spark.range(0, N_INVENTORY, step=1, numPartitions=partitions)
         .withColumnRenamed("id", "seq")
)

inventory = (
    inventory
    .withColumn("store_idx",   F.pmod(F.col("seq"), F.lit(N_STORES)).cast("bigint"))
    .withColumn("store_id",    F.col("store_idx") + F.lit(STORE_BASE))
    .withColumn("product_idx", F.floor(F.col("seq") / F.lit(N_STORES)).cast("bigint"))
    .withColumn("product_id",  F.col("product_idx") + F.lit(PRODUCT_BASE))
    .withColumn("h",           F.xxhash64(F.col("store_id"), F.col("product_id"), F.lit(SEED + 100)))
    .withColumn("on_hand_qty",
                F.when(F.pmod(F.col("h"), F.lit(100)).cast("int") < 5, F.lit(0))
                 .otherwise(F.pmod(F.col("h"), F.lit(1_000)).cast("int")))
    .withColumn("inventory_date", F.lit(str(LOAD_DATE)))
    .withColumn("ingest_date",    F.lit(str(LOAD_DATE)))
    .select(F.col("store_id").cast("string").alias("store_id"),
            F.col("product_id").cast("string").alias("product_id"),
            F.col("inventory_date").cast("string").alias("inventory_date"),
            F.col("on_hand_qty").cast("string").alias("on_hand_qty"))
)

# Write raw JSON partition
(inventory.write.format("json")
   .mode("overwrite")
   .option("compression", "gzip")
   .save(f"{TARGET_PATH}/ingest_date={LOAD_DATE}"))

rows_written = inventory.count()

# Manifest
manifest = {
    "generator_version": "1.0.0",
    "generated_at_utc": dt.datetime.utcnow().isoformat() + "Z",
    "runtime": {"synapse_spark": "3.4", "spark": "3.4.1", "delta": "2.4.0", "python": "3.10"},
    "seed": SEED,
    "scale_tier": scale_tier,
    "load_date": str(LOAD_DATE),
    "n_inventory": N_INVENTORY,
    "rows_written": rows_written
}
mssparkutils.fs.put(f"{LAKE}/_control/manifest/{RUN_ID}_gen_fact_inventory.json", json.dumps(manifest, indent=2), overwrite=True)

# Audit + exit
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      "bronze/erp/inventory/_raw", LOAD_DATE, 0, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
      (ended_at - started_at).total_seconds())],
    "run_id STRING, pipeline_job_id STRING, activity_run_id STRING, notebook_name STRING, pool_name STRING, "
    "target_table STRING, load_date DATE, rows_read BIGINT, rows_written BIGINT, rows_quarantined BIGINT, "
    "status STRING, error_message STRING, started_at TIMESTAMP, ended_at TIMESTAMP, duration_sec DOUBLE")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/run_audit"))

mssparkutils.notebook.exit(json.dumps({
    "status": "SUCCEEDED",
    "run_id": RUN_ID,
    "notebook": NOTEBOOK,
    "target_path": TARGET_PATH,
    "rows_written": rows_written,
    "load_date": str(LOAD_DATE)
}))
