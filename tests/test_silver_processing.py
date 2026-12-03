from pyspark.sql import functions as F
from transformations.silver import silver_processing as silver


def test_reasons_from_flags_returns_rejection_reason(spark):
    df = spark.createDataFrame(
        [("TXN001", 100.0), ("TXN002", -50.0)],
        ["transaction_id", "amount"]
    )

    flags = [(F.col("amount") < 0, "Negative transaction amount")]

    result = df.withColumn(
        "rejection_reasons",
        silver.reasons_from_flags(flags)
    )

    rows = {
        row["transaction_id"]: row["rejection_reasons"]
        for row in result.collect()
    }

    assert rows["TXN001"] == []
    assert rows["TXN002"] == ["Negative transaction amount"]


def test_split_and_write_reconciles_source_valid_and_rejected(
    spark, tmp_path, monkeypatch
):
    silver_dir = tmp_path / "silver"
    quarantine_dir = tmp_path / "quarantine"

    monkeypatch.setattr(silver, "SILVER", silver_dir)
    monkeypatch.setattr(silver, "QUARANTINE", quarantine_dir)

    df = spark.createDataFrame(
        [
            ("TXN001", 100.0),
            ("TXN002", -50.0),
            ("TXN003", 200.0)
        ],
        ["transaction_id", "amount"]
    )

    flags = [(F.col("amount") < 0, "Negative transaction amount")]

    summary, rule_metrics = silver.split_and_write(
        df=df,
        dataset="test_transactions",
        business_columns=df.columns,
        flags=flags,
        run_id="test-run-001",
        run_timestamp="2026-12-02T00:00:00+00:00"
    )

    assert summary["source_records"] == 3
    assert summary["valid_records"] == 2
    assert summary["rejected_records"] == 1
    assert summary["source_records"] == (
        summary["valid_records"] + summary["rejected_records"]
    )
    assert summary["reconciliation_status"] == "RECONCILED"
    assert summary["status"] == "SUCCESS"
    assert rule_metrics[0]["failure_count"] == 1

    valid = spark.read.option("header", True).csv(
        str(silver_dir / "test_transactions")
    )
    rejected = spark.read.option("header", True).csv(
        str(quarantine_dir / "test_transactions")
    )

    assert valid.count() == 2
    assert rejected.count() == 1

    rejected_row = rejected.first()
    assert rejected_row["transaction_id"] == "TXN002"
    assert rejected_row["rejection_reason"] == "Negative transaction amount"
