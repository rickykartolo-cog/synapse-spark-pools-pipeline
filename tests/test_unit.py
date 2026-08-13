"""Unit tests for shared helpers and Spark transformations."""

import datetime as dt

import pytest

from common.date_utils import date_key, date_from_key, date_range, weekday_boost
from common.key_utils import make_id_sequence, offset_for_day, max_per_day
from common.hash_utils import choice_from_hash, weighted_choice


class TestDateUtils:
    def test_date_key(self):
        assert date_key(dt.date(2026, 8, 1)) == 20260801

    def test_date_from_key(self):
        assert date_from_key(20260801) == dt.date(2026, 8, 1)

    def test_date_range_inclusive(self):
        start = dt.date(2026, 8, 1)
        end = dt.date(2026, 8, 3)
        assert date_range(start, end) == [start, start + dt.timedelta(days=1), end]

    def test_weekday_boost(self):
        tuesday = dt.date(2026, 8, 4)  # Tuesday
        saturday = dt.date(2026, 8, 8)  # Saturday
        assert weekday_boost(tuesday) == 1.2
        assert weekday_boost(saturday) == 1.0


class TestKeyUtils:
    def test_make_id_sequence(self):
        assert make_id_sequence(100_000_000, 3) == [100_000_000, 100_000_001, 100_000_002]

    def test_offset_for_day(self):
        assert offset_for_day(0, 10) == 0
        assert offset_for_day(3, 10) == 30

    def test_max_per_day(self):
        assert max_per_day(1_000_000, 7) == 285_716
        assert max_per_day(1_000_000, 1) == 2_000_000


class TestHashUtils:
    def test_choice_from_hash_deterministic(self):
        choices = ["a", "b", "c"]
        result = choice_from_hash(12345, 1, choices)
        assert result in choices
        assert choice_from_hash(12345, 1, choices) == result

    def test_weighted_choice_cumulative(self):
        weights = [("A", 0.5), ("B", 0.3), ("C", 0.2)]
        assert weighted_choice(0.0, weights) == "A"
        assert weighted_choice(0.6, weights) == "B"
        assert weighted_choice(0.9, weights) == "C"

    def test_choice_from_hash_empty_raises(self):
        with pytest.raises(ValueError):
            choice_from_hash(1, 1, [])


@pytest.mark.spark
class TestSparkTransforms:
    def test_dedupe_by_key(self, spark):
        from common.spark_transforms import dedupe_by_key
        df = spark.createDataFrame([
            ("a", 1, "old"),
            ("a", 2, "new"),
            ("b", 1, "only"),
        ], ["key", "ver", "val"])
        result = dedupe_by_key(df, ["key"], "ver").collect()
        assert len(result) == 2
        rows = {r.key: r.val for r in result}
        assert rows["a"] == "new"
        assert rows["b"] == "only"

    def test_quarantine(self, spark):
        from common.spark_transforms import quarantine
        df = spark.createDataFrame([
            (1, 10),
            (2, -5),
            (3, 20),
        ], ["id", "amount"])
        good, bad = quarantine(df, df.amount < 0)
        assert good.count() == 2
        assert bad.count() == 1

    def test_build_fact_transaction(self, spark):
        from common.spark_transforms import build_fact_transaction
        tx = spark.createDataFrame([
            ("ACC1", "TXN1", "credit", 100.00, "USD", "2026-08-01 10:00:00", "posted", "PARTY1"),
        ], ["account_id", "transaction_id", "transaction_type", "amount", "currency_code",
            "transaction_ts", "status", "party_id"])
        party = spark.createDataFrame([(1, "PARTY1")], ["party_sk", "party_id"])
        account = spark.createDataFrame([(10, "ACC1", "PARTY1")], ["account_sk", "account_id", "party_id"])
        result = build_fact_transaction(tx, party, account, 20260801).collect()
        assert len(result) == 1
        r = result[0]
        assert r.party_sk == 1
        assert r.account_sk == 10
        assert r.date_key == 20260801
