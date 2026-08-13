"""Reusable Spark DataFrame transformations for bronze/silver/gold ETL.

This module imports pyspark at the top; use it only in Spark-enabled contexts.
"""

from pyspark.sql import DataFrame, functions as F, Window as W


def dedupe_by_key(df: DataFrame, key_cols: list, order_col) -> DataFrame:
    """Keep the most recent row per natural key using row_number."""
    win = W.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(win)).where("_rn = 1").drop("_rn")


def add_unknown_member(df: DataFrame, schema: list, key_value: int = -1,
                       key_col: str = "customer_sk") -> DataFrame:
    """Append an unknown-member row to a dimension DataFrame.

    `schema` is a list of (column_name, literal_value_or_None) tuples.
    """
    from pyspark.sql import Row
    row = {}
    for name, value in schema:
        row[name] = value
    row[key_col] = key_value
    unknown = df.sparkSession.createDataFrame([Row(**row)], df.schema)
    return df.unionByName(unknown)


def quarantine(df: DataFrame, condition) -> tuple:
    """Split a DataFrame into (good, bad) based on a boolean Column expression."""
    good = df.where(~condition)
    bad = df.where(condition)
    return good, bad


def apply_scd2_updates(current_df: DataFrame, updates_df: DataFrame,
                       key_col: str, hash_col: str,
                       valid_from_col: str = "_valid_from",
                       valid_to_col: str = "_valid_to",
                       is_current_col: str = "_is_current") -> DataFrame:
    """Return a DataFrame with SCD2 updates applied.

    This is a pure Spark transformation for unit tests; production notebooks use
    DeltaTable.merge for atomic updates. The returned DataFrame has:
    - Existing rows whose hash changed closed with valid_to = update_date.
    - New versions inserted with valid_from = update_date and valid_to = 9999-12-31.
    - Unchanged current rows preserved as-is.
    """
    from pyspark.sql import Row
    update_date = updates_df.select(F.max(valid_from_col)).head()[0]

    current_changed = (current_df.alias("c")
                       .join(updates_df.alias("u"), key_col, "inner")
                       .where(F.col(f"c.{hash_col}") != F.col(f"u.{hash_col}"))
                       .where(F.col(f"c.{is_current_col}") == True)
                       .select([F.col(f"c.{c}") for c in current_df.columns]))
    current_closed = current_changed.withColumn(valid_to_col, F.lit(update_date)).withColumn(is_current_col, F.lit(False))

    new_versions = (updates_df.alias("u")
                    .join(current_df.alias("c"), key_col, "left_anti")
                    .select([F.col(f"u.{c}") for c in updates_df.columns]))

    unchanged = (current_df.alias("c")
                 .join(updates_df.alias("u"), key_col, "left_anti")
                 .where(F.col(f"c.{is_current_col}") == True)
                 .select([F.col(f"c.{c}") for c in current_df.columns]))

    return unchanged.unionByName(current_closed).unionByName(new_versions)


def build_fact_transaction(silver_df: DataFrame,
                           party_df: DataFrame,
                           account_df: DataFrame,
                           date_key: int,
                           party_key: str = "party_id",
                           account_key: str = "account_id") -> DataFrame:
    """Join silver transaction data to party/account dimensions for a gold fact."""
    return (silver_df.alias("t")
            .join(party_df.alias("p"), party_key, "left")
            .join(account_df.alias("a"), account_key, "left")
            .select(
                F.lit(date_key).alias("date_key"),
                F.coalesce(F.col("p.party_sk"), F.lit(-1)).alias("party_sk"),
                F.coalesce(F.col("a.account_sk"), F.lit(-1)).alias("account_sk"),
                F.col("t.transaction_id"),
                F.col("t.transaction_type"),
                F.col("t.amount"),
                F.col("t.currency_code"),
                F.col("t.transaction_ts"),
                F.col("t.status"),
                F.current_timestamp().alias("_ingest_ts"),
            ))
