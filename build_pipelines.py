#!/usr/bin/env python3
"""Generate Synapse pipeline JSON artifacts from Python definitions."""

import json
from pathlib import Path

OUT_DIR = Path(__file__).parent / "pipeline"


def notebook_activity(name, notebook_name, depends_on, params, pool="sparkpool34", timeout="0.02:00:00", retry=1):
    return {
        "name": name,
        "type": "SynapseNotebook",
        "dependsOn": [{"activity": d, "dependencyConditions": ["Succeeded"]} for d in depends_on],
        "policy": {
            "timeout": timeout,
            "retry": retry,
            "retryIntervalInSeconds": 60,
            "secureOutput": False,
            "secureInput": False
        },
        "typeProperties": {
            "notebook": {
                "referenceName": notebook_name,
                "type": "NotebookReference"
            },
            "parameters": {k: {"value": v, "type": "Expression" if v.startswith("@") else "String"}
                           for k, v in params.items()},
            "snapshot": True,
            "sparkPool": {"referenceName": pool, "type": "BigDataPoolReference"},
            "executorSize": "Small",
            "conf": {"spark.dynamicAllocation.enabled": "false"},
            "numExecutors": 2
        }
    }


def build_pipeline(name, description, parameters, activities):
    return {
        "name": name,
        "properties": {
            "description": description,
            "parameters": {k: {"type": t, "defaultValue": v} for k, (t, v) in parameters.items()},
            "activities": activities,
            "annotations": ["generated", "spark34", "mock-dw"]
        }
    }


def seed_pipeline():
    params = {
        "env":            ("string", "dev"),
        "storage_account":("string", "adlsdev01"),
        "start_date":     ("string", "2026-08-01"),
        "end_date":       ("string", "2026-08-07"),
        "base_date":      ("string", "2026-08-01"),
        "scale_tier":     ("string", "s"),
        "seed":           ("string", "20260812")
    }
    base = {
        "env":              "@pipeline().parameters.env",
        "storage_account":  "@pipeline().parameters.storage_account",
        "run_id":           "@pipeline().RunId"
    }
    scale = {
        "scale_tier":       "@pipeline().parameters.scale_tier",
        "seed":             "@pipeline().parameters.seed"
    }

    activities = [
        notebook_activity("act_configure_lake", "nb_configure_lake", [], {**base}),

        # Dimensions (parallel after configure)
        notebook_activity("act_gen_dim_date", "nb_gen_dim_date", ["act_configure_lake"],
                          {**base, "start_date": "@pipeline().parameters.start_date",
                           "end_date": "@pipeline().parameters.end_date"}),
        notebook_activity("act_gen_dim_product", "nb_gen_dim_product", ["act_configure_lake"], {**base, **scale}),
        notebook_activity("act_gen_dim_store",   "nb_gen_dim_store",   ["act_configure_lake"], {**base, **scale}),
        notebook_activity("act_gen_dim_customer","nb_gen_dim_customer",["act_configure_lake"],
                          {**base, **scale, "load_date": "@pipeline().parameters.start_date"}),

        # Orders: generate raw -> bronze -> silver -> gold
        notebook_activity("act_gen_fact_orders", "nb_gen_fact_orders",
                          ["act_configure_lake"],
                          {**base, **scale,
                           "start_date": "@pipeline().parameters.start_date",
                           "end_date":   "@pipeline().parameters.end_date",
                           "base_date":  "@pipeline().parameters.base_date"},
                          retry=0),
        notebook_activity("act_bronze_land_orders", "nb_bronze_land_orders",
                          ["act_gen_fact_orders"],
                          {**base,
                           "start_date": "@pipeline().parameters.start_date",
                           "end_date":   "@pipeline().parameters.end_date"}),
        notebook_activity("act_silver_merge_orders", "nb_silver_merge_orders",
                          ["act_bronze_land_orders", "act_gen_dim_product"],
                          {**base,
                           "start_date": "@pipeline().parameters.start_date",
                           "end_date":   "@pipeline().parameters.end_date"}),
        notebook_activity("act_gold_build_fact_orders", "nb_gold_build_fact_orders",
                          ["act_silver_merge_orders", "act_gen_dim_customer",
                           "act_gen_dim_product", "act_gen_dim_store"],
                          {**base,
                           "start_date": "@pipeline().parameters.start_date",
                           "end_date":   "@pipeline().parameters.end_date"}),

        # Inventory: generate raw -> bronze -> silver -> gold (parallel with orders after configure)
        notebook_activity("act_gen_fact_inventory", "nb_gen_fact_inventory",
                          ["act_configure_lake"],
                          {**base, **scale, "load_date": "@pipeline().parameters.end_date"},
                          retry=0),
        notebook_activity("act_bronze_land_inventory", "nb_bronze_land_inventory",
                          ["act_gen_fact_inventory"],
                          {**base, "load_date": "@pipeline().parameters.end_date"}),
        notebook_activity("act_silver_merge_inventory", "nb_silver_merge_inventory",
                          ["act_bronze_land_inventory", "act_gen_dim_product", "act_gen_dim_store"],
                          {**base, "load_date": "@pipeline().parameters.end_date"}),
        notebook_activity("act_gold_build_fact_inventory", "nb_gold_build_fact_inventory",
                          ["act_silver_merge_inventory", "act_gen_dim_product", "act_gen_dim_store"],
                          {**base, "load_date": "@pipeline().parameters.end_date"}),

        # Customer SCD2 update (runs after customer dimension exists)
        notebook_activity("act_apply_customer_updates", "nb_gold_apply_customer_updates",
                          ["act_gen_dim_customer"],
                          {**base, **scale, "load_date": "@pipeline().parameters.end_date"},
                          retry=0),

        # DQ report (depends on all gold outputs)
        notebook_activity("act_dq_report", "nb_dq_report",
                          ["act_gold_build_fact_orders", "act_gold_build_fact_inventory", "act_apply_customer_updates"],
                          {**base, "load_date": "@pipeline().parameters.end_date"})
    ]

    return build_pipeline(
        "pl_seed_mock_warehouse",
        "Seed the mock enterprise sales warehouse: dimensions, bronze raw files, silver, gold, and DQ report.",
        params,
        activities
    )


def daily_pipeline():
    params = {
        "env":            ("string", "dev"),
        "storage_account":("string", "adlsdev01"),
        "load_date":      ("string", "@formatDateTime(utcnow(),'yyyy-MM-dd')"),
        "base_date":      ("string", "2026-08-01"),
        "scale_tier":     ("string", "s"),
        "seed":           ("string", "20260812")
    }
    base = {
        "env":              "@pipeline().parameters.env",
        "storage_account":  "@pipeline().parameters.storage_account",
        "run_id":           "@pipeline().RunId"
    }
    scale = {
        "scale_tier":       "@pipeline().parameters.scale_tier",
        "seed":             "@pipeline().parameters.seed"
    }

    activities = [
        notebook_activity("act_gen_fact_orders", "nb_gen_fact_orders", [],
                          {**base, **scale,
                           "start_date": "@pipeline().parameters.load_date",
                           "end_date":   "@pipeline().parameters.load_date",
                           "base_date":  "@pipeline().parameters.base_date"},
                          retry=0),
        notebook_activity("act_bronze_land_orders", "nb_bronze_land_orders",
                          ["act_gen_fact_orders"],
                          {**base,
                           "start_date": "@pipeline().parameters.load_date",
                           "end_date":   "@pipeline().parameters.load_date"}),
        notebook_activity("act_silver_merge_orders", "nb_silver_merge_orders",
                          ["act_bronze_land_orders"],
                          {**base,
                           "start_date": "@pipeline().parameters.load_date",
                           "end_date":   "@pipeline().parameters.load_date"}),
        notebook_activity("act_gold_build_fact_orders", "nb_gold_build_fact_orders",
                          ["act_silver_merge_orders"],
                          {**base,
                           "start_date": "@pipeline().parameters.load_date",
                           "end_date":   "@pipeline().parameters.load_date"}),

        notebook_activity("act_gen_fact_inventory", "nb_gen_fact_inventory", [],
                          {**base, **scale, "load_date": "@pipeline().parameters.load_date"},
                          retry=0),
        notebook_activity("act_bronze_land_inventory", "nb_bronze_land_inventory",
                          ["act_gen_fact_inventory"],
                          {**base, "load_date": "@pipeline().parameters.load_date"}),
        notebook_activity("act_silver_merge_inventory", "nb_silver_merge_inventory",
                          ["act_bronze_land_inventory"],
                          {**base, "load_date": "@pipeline().parameters.load_date"}),
        notebook_activity("act_gold_build_fact_inventory", "nb_gold_build_fact_inventory",
                          ["act_silver_merge_inventory"],
                          {**base, "load_date": "@pipeline().parameters.load_date"}),

        notebook_activity("act_apply_customer_updates", "nb_gold_apply_customer_updates",
                          ["act_gold_build_fact_orders"],
                          {**base, **scale, "load_date": "@pipeline().parameters.load_date"},
                          retry=0),

        notebook_activity("act_dq_report", "nb_dq_report",
                          ["act_gold_build_fact_orders", "act_gold_build_fact_inventory", "act_apply_customer_updates"],
                          {**base, "load_date": "@pipeline().parameters.load_date"})
    ]

    return build_pipeline(
        "pl_daily_sales_load",
        "Daily incremental load of mock orders, inventory, and customer SCD2 updates into the sales warehouse.",
        params,
        activities
    )


def _date_window_params(date_param):
    return {
        "start_date": f"@pipeline().parameters.{date_param}",
        "end_date":   f"@pipeline().parameters.{date_param}"
    }


def fin_seed_pipeline():
    params = {
        "env":            ("string", "dev"),
        "storage_account":("string", "adlsdev01"),
        "start_date":     ("string", "2026-08-01"),
        "end_date":       ("string", "2026-08-07"),
        "base_date":      ("string", "2026-08-01"),
        "scale_tier":     ("string", "xs"),
        "seed":           ("string", "20260812")
    }
    base = {
        "env":              "@pipeline().parameters.env",
        "storage_account":  "@pipeline().parameters.storage_account",
        "run_id":           "@pipeline().RunId"
    }
    scale = {
        "scale_tier":       "@pipeline().parameters.scale_tier",
        "seed":             "@pipeline().parameters.seed"
    }

    act_cfg = notebook_activity("act_fin_configure_lake", "nb_fin_configure_lake", [], {**base})

    # Dimensions
    act_dim_date = notebook_activity("act_fin_gen_dim_date", "nb_fin_gen_dim_date", ["act_fin_configure_lake"],
                                     {**base, "start_date": "@pipeline().parameters.start_date",
                                      "end_date": "@pipeline().parameters.end_date"})
    act_dim_party = notebook_activity("act_fin_gen_dim_party", "nb_fin_gen_dim_party", ["act_fin_configure_lake"],
                                      {**base, **scale, "load_date": "@pipeline().parameters.start_date"})
    act_dim_account = notebook_activity("act_fin_gen_dim_account", "nb_fin_gen_dim_account",
                                        ["act_fin_configure_lake", "act_fin_gen_dim_party"],
                                        {**base, **scale, "load_date": "@pipeline().parameters.start_date"})
    act_dim_kyc = notebook_activity("act_fin_gen_dim_kyc_type", "nb_fin_gen_dim_kyc_type",
                                    ["act_fin_configure_lake"], {**base, "load_date": "@pipeline().parameters.start_date"})

    # Fact generators
    act_gen_txn = notebook_activity("act_fin_gen_fact_account_transaction", "nb_fin_gen_fact_account_transaction",
                                    ["act_fin_configure_lake"],
                                    {**base, **scale,
                                     "start_date": "@pipeline().parameters.start_date",
                                     "end_date":   "@pipeline().parameters.end_date",
                                     "base_date":  "@pipeline().parameters.base_date"},
                                    retry=0)
    act_gen_kyc = notebook_activity("act_fin_gen_fact_kyc_status", "nb_fin_gen_fact_kyc_status",
                                    ["act_fin_configure_lake"],
                                    {**base, **scale, "load_date": "@pipeline().parameters.end_date"},
                                    retry=0)

    # Bronze land
    act_br_party = notebook_activity("act_fin_bronze_land_party", "nb_fin_bronze_land_party",
                                     ["act_fin_gen_dim_party"],
                                     {**base, **_date_window_params("end_date")})
    act_br_account = notebook_activity("act_fin_bronze_land_account", "nb_fin_bronze_land_account",
                                       ["act_fin_gen_dim_account"],
                                       {**base, **_date_window_params("end_date")})
    act_br_kyc = notebook_activity("act_fin_bronze_land_kyc", "nb_fin_bronze_land_kyc",
                                   ["act_fin_gen_dim_kyc_type"],
                                   {**base, **_date_window_params("end_date")})
    act_br_txn = notebook_activity("act_fin_bronze_land_transaction", "nb_fin_bronze_land_transaction",
                                   ["act_fin_gen_fact_account_transaction"],
                                   {**base, **_date_window_params("end_date")})

    # Silver merge
    act_sl_party = notebook_activity("act_fin_silver_merge_party", "nb_fin_silver_merge_party",
                                     ["act_fin_bronze_land_party"], {**base, **_date_window_params("end_date")})
    act_sl_account = notebook_activity("act_fin_silver_merge_account", "nb_fin_silver_merge_account",
                                       ["act_fin_bronze_land_account", "act_fin_gen_dim_party"],
                                       {**base, **_date_window_params("end_date")})
    act_sl_kyc = notebook_activity("act_fin_silver_merge_kyc", "nb_fin_silver_merge_kyc",
                                   ["act_fin_bronze_land_kyc", "act_fin_gen_dim_party", "act_fin_gen_dim_kyc_type"],
                                   {**base, **_date_window_params("end_date")})
    act_sl_txn = notebook_activity("act_fin_silver_merge_transaction", "nb_fin_silver_merge_transaction",
                                   ["act_fin_bronze_land_transaction", "act_fin_gen_dim_account"],
                                   {**base, **_date_window_params("end_date")})

    # Gold build
    act_gold_txn = notebook_activity("act_fin_gold_build_fact_account_transaction",
                                     "nb_fin_gold_build_fact_account_transaction",
                                     ["act_fin_silver_merge_transaction", "act_fin_gen_dim_party",
                                      "act_fin_gen_dim_account"],
                                     {**base, **_date_window_params("end_date")})
    act_gold_kyc = notebook_activity("act_fin_gold_build_fact_kyc_status", "nb_fin_gold_build_fact_kyc_status",
                                     ["act_fin_silver_merge_kyc", "act_fin_gen_dim_party",
                                      "act_fin_gen_dim_kyc_type"],
                                     {**base, **_date_window_params("end_date")})
    act_gold_bal = notebook_activity("act_fin_gold_build_fact_balance_snapshot",
                                     "nb_fin_gold_build_fact_balance_snapshot",
                                     ["act_fin_gold_build_fact_account_transaction", "act_fin_gen_dim_account"],
                                     {**base, **_date_window_params("end_date")})

    # DQ
    act_dq = notebook_activity("act_fin_dq_report", "nb_fin_dq_report",
                               ["act_fin_gold_build_fact_account_transaction",
                                "act_fin_gold_build_fact_kyc_status",
                                "act_fin_gold_build_fact_balance_snapshot"],
                               {**base, "load_date": "@pipeline().parameters.end_date"})

    return build_pipeline(
        "pl_fin_seed_mock_warehouse",
        "Seed the mock financial customer/account/KYC/transaction warehouse.",
        params,
        [act_cfg, act_dim_date, act_dim_party, act_dim_account, act_dim_kyc,
         act_gen_txn, act_gen_kyc,
         act_br_party, act_br_account, act_br_kyc, act_br_txn,
         act_sl_party, act_sl_account, act_sl_kyc, act_sl_txn,
         act_gold_txn, act_gold_kyc, act_gold_bal, act_dq]
    )


def fin_daily_pipeline():
    params = {
        "env":            ("string", "dev"),
        "storage_account":("string", "adlsdev01"),
        "load_date":      ("string", "@formatDateTime(utcnow(),'yyyy-MM-dd')"),
        "base_date":      ("string", "2026-08-01"),
        "scale_tier":     ("string", "xs"),
        "seed":           ("string", "20260812")
    }
    base = {
        "env":              "@pipeline().parameters.env",
        "storage_account":  "@pipeline().parameters.storage_account",
        "run_id":           "@pipeline().RunId"
    }
    scale = {
        "scale_tier":       "@pipeline().parameters.scale_tier",
        "seed":             "@pipeline().parameters.seed"
    }

    act_gen_txn = notebook_activity("act_fin_gen_fact_account_transaction", "nb_fin_gen_fact_account_transaction", [],
                                    {**base, **scale,
                                     "start_date": "@pipeline().parameters.load_date",
                                     "end_date":   "@pipeline().parameters.load_date",
                                     "base_date":  "@pipeline().parameters.base_date"},
                                    retry=0)
    act_gen_kyc = notebook_activity("act_fin_gen_fact_kyc_status", "nb_fin_gen_fact_kyc_status", [],
                                    {**base, **scale, "load_date": "@pipeline().parameters.load_date"},
                                    retry=0)

    act_br_party = notebook_activity("act_fin_bronze_land_party", "nb_fin_bronze_land_party",
                                     ["act_fin_gen_fact_kyc_status"],
                                     {**base, **_date_window_params("load_date")})
    act_br_account = notebook_activity("act_fin_bronze_land_account", "nb_fin_bronze_land_account",
                                       ["act_fin_bronze_land_party"],
                                       {**base, **_date_window_params("load_date")})
    act_br_kyc = notebook_activity("act_fin_bronze_land_kyc", "nb_fin_bronze_land_kyc",
                                   ["act_fin_bronze_land_account"],
                                   {**base, **_date_window_params("load_date")})
    act_br_txn = notebook_activity("act_fin_bronze_land_transaction", "nb_fin_bronze_land_transaction",
                                   ["act_fin_gen_fact_account_transaction"],
                                   {**base, **_date_window_params("load_date")})

    act_sl_party = notebook_activity("act_fin_silver_merge_party", "nb_fin_silver_merge_party",
                                     ["act_fin_bronze_land_party"], {**base, **_date_window_params("load_date")})
    act_sl_account = notebook_activity("act_fin_silver_merge_account", "nb_fin_silver_merge_account",
                                       ["act_fin_bronze_land_account"], {**base, **_date_window_params("load_date")})
    act_sl_kyc = notebook_activity("act_fin_silver_merge_kyc", "nb_fin_silver_merge_kyc",
                                   ["act_fin_bronze_land_kyc"], {**base, **_date_window_params("load_date")})
    act_sl_txn = notebook_activity("act_fin_silver_merge_transaction", "nb_fin_silver_merge_transaction",
                                   ["act_fin_bronze_land_transaction"], {**base, **_date_window_params("load_date")})

    act_gold_txn = notebook_activity("act_fin_gold_build_fact_account_transaction",
                                     "nb_fin_gold_build_fact_account_transaction",
                                     ["act_fin_silver_merge_transaction"],
                                     {**base, **_date_window_params("load_date")})
    act_gold_kyc = notebook_activity("act_fin_gold_build_fact_kyc_status", "nb_fin_gold_build_fact_kyc_status",
                                     ["act_fin_silver_merge_kyc"],
                                     {**base, **_date_window_params("load_date")})
    act_gold_bal = notebook_activity("act_fin_gold_build_fact_balance_snapshot",
                                     "nb_fin_gold_build_fact_balance_snapshot",
                                     ["act_fin_gold_build_fact_account_transaction"],
                                     {**base, **_date_window_params("load_date")})

    act_dq = notebook_activity("act_fin_dq_report", "nb_fin_dq_report",
                               ["act_fin_gold_build_fact_account_transaction",
                                "act_fin_gold_build_fact_kyc_status",
                                "act_fin_gold_build_fact_balance_snapshot"],
                               {**base, "load_date": "@pipeline().parameters.load_date"})

    return build_pipeline(
        "pl_fin_daily_load",
        "Daily incremental load of financial party, account, KYC, and transaction data.",
        params,
        [act_gen_txn, act_gen_kyc,
         act_br_party, act_br_account, act_br_kyc, act_br_txn,
         act_sl_party, act_sl_account, act_sl_kyc, act_sl_txn,
         act_gold_txn, act_gold_kyc, act_gold_bal, act_dq]
    )


def main():
    OUT_DIR.mkdir(exist_ok=True)
    for pl in [seed_pipeline(), daily_pipeline(), fin_seed_pipeline(), fin_daily_pipeline()]:
        path = OUT_DIR / f"{pl['name']}.json"
        path.write_text(json.dumps(pl, indent=2) + "\n")
        print(f"Generated {path}")


if __name__ == "__main__":
    main()
