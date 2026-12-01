
from pathlib import Path
from datetime import datetime, timezone
import uuid

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


BASE = Path(__file__).resolve().parents[2]

BRONZE = BASE / "data" / "bronze"
SILVER = BASE / "data" / "silver"
QUARANTINE = BASE / "data" / "quarantine"
AUDIT = BASE / "data" / "quality" / "audit" / "silver"


def create_spark():
    return (
        SparkSession.builder
        .appName("BankingSilverProcessing")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_bronze(spark, dataset):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(BRONZE / dataset))
    )


def reasons_from_flags(flags):
    expressions = [
        F.when(condition, F.lit(reason))
        for condition, reason in flags
    ]

    return F.filter(
        F.array(*expressions),
        lambda x: x.isNotNull()
    )


def split_and_write(
    df,
    dataset,
    business_columns,
    flags,
    run_id,
    run_timestamp
):
    """
    Split records into valid and quarantined outputs.

    Returns:
      1. Dataset-level reconciliation metrics.
      2. Rule-level failure counts. Rule counts may overlap because
         one record can fail more than one rule.
    """
    enriched = (
        df.withColumn(
            "_rejection_reasons",
            reasons_from_flags(flags)
        )
        .withColumn(
            "_is_rejected",
            F.size("_rejection_reasons") > 0
        )
    )

    # Calculate dataset totals and individual rule counts.
    metric_expressions = [
        F.count(F.lit(1)).alias("source_records"),
        F.sum(
            F.when(F.col("_is_rejected"), 1).otherwise(0)
        ).alias("rejected_records")
    ]

    for index, (condition, _) in enumerate(flags, start=1):
        metric_expressions.append(
            F.sum(
                F.when(condition, 1).otherwise(0)
            ).alias(f"rule_{index:03d}")
        )

    metrics = enriched.agg(*metric_expressions).first().asDict()

    source_count = int(metrics["source_records"] or 0)
    rejected_count = int(metrics["rejected_records"] or 0)
    valid_count = source_count - rejected_count

    reconciliation_status = (
        "RECONCILED"
        if source_count == valid_count + rejected_count
        else "FAILED"
    )

    valid = enriched.filter(~F.col("_is_rejected"))
    rejected = enriched.filter(F.col("_is_rejected"))

    (
        valid.drop("_rejection_reasons", "_is_rejected")
        .write.mode("overwrite")
        .option("header", True)
        .csv(str(SILVER / dataset))
    )

    (
        rejected.withColumn(
            "rejection_reason",
            F.concat_ws(" | ", "_rejection_reasons")
        )
        .drop("_rejection_reasons", "_is_rejected")
        .write.mode("overwrite")
        .option("header", True)
        .csv(str(QUARANTINE / dataset))
    )

    dataset_summary = {
        "run_id": run_id,
        "run_timestamp_utc": run_timestamp,
        "dataset": dataset,
        "source_records": source_count,
        "valid_records": valid_count,
        "rejected_records": rejected_count,
        "reconciliation_status": reconciliation_status,
        "status": "SUCCESS" if reconciliation_status == "RECONCILED" else "FAILED"
    }

    rule_metrics = []
    for index, (_, rule_name) in enumerate(flags, start=1):
        rule_metrics.append({
            "run_id": run_id,
            "run_timestamp_utc": run_timestamp,
            "dataset": dataset,
            "rule_id": f"{dataset.upper()}_DQ_{index:03d}",
            "rule_name": rule_name,
            "failure_count": int(metrics.get(f"rule_{index:03d}") or 0)
        })

    return dataset_summary, rule_metrics


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    SILVER.mkdir(parents=True, exist_ok=True)
    QUARANTINE.mkdir(parents=True, exist_ok=True)
    AUDIT.mkdir(parents=True, exist_ok=True)

    audit_results = []
    rule_audit_results = []
    run_id = str(uuid.uuid4())
    run_timestamp = datetime.now(timezone.utc).isoformat()

    try:
        # 1. Read all Bronze datasets
        customers = read_bronze(spark, "customers")
        accounts = read_bronze(spark, "accounts")
        transactions = read_bronze(spark, "transactions")
        cards = read_bronze(spark, "credit_cards")
        loans = read_bronze(spark, "loans")

        # 2. Standardize customers
        customers = (
            customers
            .withColumn("customer_name", F.trim("customer_name"))
            .withColumn("city", F.initcap(F.trim("city")))
            .withColumn(
                "_dq_city_missing",
                F.col("city").isNull() | (F.trim(F.col("city")) == "")
            )
            .withColumn("country", F.upper(F.trim("country")))
            .withColumn("risk_category", F.upper(F.trim("risk_category")))
            .withColumn("customer_status", F.upper(F.trim("customer_status")))
            .withColumn("age", F.col("age").cast("integer"))
            .withColumn("created_date", F.to_date("created_date"))
            .withColumn(
                "_processed_timestamp",
                F.current_timestamp()
            )
        )

        customer_flags = [
            (
                F.col("customer_id").isNull(),
                "Missing customer ID"
            ),
            (
                F.col("customer_name").isNull() |
                (F.trim(F.col("customer_name")) == ""),
                "Missing customer name"
            ),
            (
                F.col("age").isNull() |
                (F.col("age") < 0),
                "Invalid customer age"
            )
        ]

        dataset_summary, rule_metrics = split_and_write(
            customers, "customers", customers.columns,
            customer_flags, run_id, run_timestamp
        )
        audit_results.append(dataset_summary)
        rule_audit_results.extend(rule_metrics)

        valid_customers = (
            customers.filter(
                F.col("customer_id").isNotNull() &
                F.col("customer_name").isNotNull() &
                (F.trim(F.col("customer_name")) != "")
            )
            .select("customer_id")
            .distinct()
        )

        # 3. Standardize accounts
        accounts = (
            accounts
            .withColumn("account_type", F.upper(F.trim("account_type")))
            .withColumn("currency", F.upper(F.trim("currency")))
            .withColumn("account_status", F.upper(F.trim("account_status")))
            .withColumn(
                "account_balance",
                F.trim("account_balance").cast("decimal(18,2)")
            )
            .withColumn(
                "_processed_timestamp",
                F.current_timestamp()
            )
        )

        account_checks = (
            accounts.alias("a")
            .join(
                valid_customers.alias("c"),
                F.col("a.customer_id") == F.col("c.customer_id"),
                "left"
            )
            .select(
                "a.*",
                F.col("c.customer_id").alias("_matched_customer")
            )
        )

        account_flags = [
            (
                F.col("_matched_customer").isNull(),
                "Invalid account customer reference"
            ),
            (
                F.col("account_balance").isNull() |
                (F.col("account_balance") < 0),
                "Invalid account balance"
            )
        ]

        dataset_summary, rule_metrics = split_and_write(
            account_checks, "accounts",
            account_checks.columns, account_flags,
            run_id, run_timestamp
        )
        audit_results.append(dataset_summary)
        rule_audit_results.extend(rule_metrics)

        # Keep every account for diagnostic classification, including invalid ones.
        all_accounts = (
            account_checks
            .select(
                "account_id",
                "customer_id",
                "_matched_customer"
            )
            .distinct()
        )

        # Only accounts that pass customer-reference and balance checks
        # may be used as valid transaction references.
        valid_accounts = (
            account_checks
            .filter(
                F.col("_matched_customer").isNotNull() &
                F.col("account_balance").isNotNull() &
                (F.col("account_balance") >= 0)
            )
            .select("account_id", "customer_id")
            .distinct()
        )

        # 4. Standardize and deduplicate transactions.
        # Use a stable payload hash instead of monotonically_increasing_id().
        # The hash makes tie-breaking repeatable for the same source payload.
        # It does NOT establish which conflicting version is business-authoritative;
        # conflicting payloads sharing a transaction_id are flagged separately.
        dedupe_columns = [
            "transaction_id",
            "account_id",
            "customer_id",
            "transaction_type",
            "amount",
            "currency",
            "merchant_category",
            "transaction_date",
            "channel",
            "transaction_status"
        ]

        transactions = transactions.withColumn(
            "_source_record_hash",
            F.sha2(
                F.to_json(F.struct(*[F.col(c) for c in dedupe_columns])),
                256
            )
        )

        # Spark does not support COUNT(DISTINCT ...) as a window function.
        # Calculate distinct payload variants with GROUP BY, then join them back.
        duplicate_stats = (
            transactions
            .groupBy("transaction_id")
            .agg(
                F.countDistinct("_source_record_hash")
                .alias("_duplicate_payload_variants")
            )
        )

        transactions = (
            transactions
            .join(duplicate_stats, on="transaction_id", how="left")
            .withColumn(
                "_duplicate_rank",
                F.row_number().over(
                    Window.partitionBy("transaction_id")
                    .orderBy(F.col("_source_record_hash").asc())
                )
            )
            .withColumn(
                "amount",
                F.trim("amount").cast("decimal(18,2)")
            )
            .withColumn("currency", F.upper(F.trim("currency")))
            .withColumn(
                "transaction_type",
                F.upper(F.trim("transaction_type"))
            )
            .withColumn(
                "merchant_category",
                F.upper(F.trim("merchant_category"))
            )
            .withColumn(
                "channel",
                F.upper(F.trim("channel"))
            )
            .withColumn(
                "transaction_status",
                F.upper(F.trim("transaction_status"))
            )
            .withColumn(
                "transaction_date",
                F.to_timestamp("transaction_date")
            )
            .withColumn(
                "_processed_timestamp",
                F.current_timestamp()
            )
        )

        transaction_checks = (
            transactions.alias("t")
            # Identify whether the account exists in the standardized account data.
            .join(
                all_accounts.alias("all_a"),
                F.col("t.account_id") == F.col("all_a.account_id"),
                "left"
            )
            # Identify whether the account passed all blocking Silver account rules.
            .join(
                valid_accounts.alias("valid_a"),
                F.col("t.account_id") == F.col("valid_a.account_id"),
                "left"
            )
            .select(
                "t.*",
                F.col("all_a.account_id").alias("_existing_account"),
                F.col("all_a.customer_id").alias("_original_account_customer"),
                F.col("all_a._matched_customer").alias("_account_owner_valid"),
                F.col("valid_a.account_id").alias("_matched_account"),
                F.col("valid_a.customer_id").alias("_account_customer")
            )
        )

        transaction_flags = [
            (
                F.col("_duplicate_rank") > 1,
                "Duplicate transaction ID"
            ),
            (
                F.col("_duplicate_payload_variants") > 1,
                "Conflicting records share transaction ID"
            ),
            (
                F.col("amount").isNull(),
                "Missing or invalid transaction amount"
            ),
            (
                F.col("amount") < 0,
                "Negative transaction amount"
            ),
            (
                F.col("_existing_account").isNull(),
                "Account not found"
            ),
            (
                F.col("_existing_account").isNotNull() &
                F.col("_account_owner_valid").isNull(),
                "Account owner invalid"
            ),
            (
                F.col("_account_owner_valid").isNotNull() &
                F.col("_matched_account").isNull(),
                "Account quarantined by another Silver rule"
            ),
            (
                F.col("_account_owner_valid").isNotNull() &
                F.col("customer_id").isNotNull() &
                (
                    F.col("customer_id") !=
                    F.col("_original_account_customer")
                ),
                "Customer and account ownership mismatch"
            ),
            (
                F.col("transaction_date").isNull(),
                "Invalid transaction timestamp"
            )
        ]

        dataset_summary, rule_metrics = split_and_write(
            transaction_checks,
            "transactions",
            transaction_checks.columns,
            transaction_flags,
            run_id, run_timestamp
        )
        audit_results.append(dataset_summary)
        rule_audit_results.extend(rule_metrics)

        # 5. Standardize credit cards
        cards = (
            cards
            .withColumn(
                "credit_limit",
                F.trim("credit_limit").cast("decimal(18,2)")
            )
            .withColumn(
                "outstanding_balance",
                F.trim("outstanding_balance").cast("decimal(18,2)")
            )
            .withColumn(
                "_credit_limit_breach",
                F.col("outstanding_balance") > F.col("credit_limit")
            )
            .withColumn("card_status", F.upper(F.trim("card_status")))
            .withColumn(
                "_processed_timestamp",
                F.current_timestamp()
            )
        )

        card_checks = (
            cards.alias("c")
            .join(
                valid_customers.alias("u"),
                F.col("c.customer_id") == F.col("u.customer_id"),
                "left"
            )
            .select(
                "c.*",
                F.col("u.customer_id").alias("_matched_customer")
            )
        )

        card_flags = [
            (
                F.col("_matched_customer").isNull(),
                "Invalid credit card customer reference"
            ),
            (
                F.col("credit_limit").isNull() |
                (F.col("credit_limit") < 0),
                "Invalid credit limit"
            ),
            (
                F.col("outstanding_balance").isNull() |
                (F.col("outstanding_balance") < 0),
                "Invalid outstanding balance"
            ),
        ]

        dataset_summary, rule_metrics = split_and_write(
            card_checks, "credit_cards",
            card_checks.columns, card_flags,
            run_id, run_timestamp
        )
        audit_results.append(dataset_summary)
        rule_audit_results.extend(rule_metrics)

        # 6. Standardize loans
        loans = (
            loans
            .withColumn(
                "principal_amount",
                F.trim("principal_amount").cast("decimal(18,2)")
            )
            .withColumn(
                "outstanding_amount",
                F.trim("outstanding_amount").cast("decimal(18,2)")
            )
            .withColumn("loan_type", F.upper(F.trim("loan_type")))
            .withColumn("loan_status", F.upper(F.trim("loan_status")))
            .withColumn(
                "_processed_timestamp",
                F.current_timestamp()
            )
        )

        loan_checks = (
            loans.alias("l")
            .join(
                valid_customers.alias("u"),
                F.col("l.customer_id") == F.col("u.customer_id"),
                "left"
            )
            .select(
                "l.*",
                F.col("u.customer_id").alias("_matched_customer")
            )
        )

        loan_flags = [
            (
                F.col("_matched_customer").isNull(),
                "Invalid loan customer reference"
            ),
            (
                F.col("principal_amount").isNull() |
                (F.col("principal_amount") < 0),
                "Invalid principal amount"
            ),
            (
                F.col("outstanding_amount").isNull() |
                (F.col("outstanding_amount") < 0),
                "Invalid outstanding amount"
            ),
            (
                F.col("outstanding_amount") >
                F.col("principal_amount"),
                "Outstanding amount exceeds principal"
            )
        ]

        dataset_summary, rule_metrics = split_and_write(
            loan_checks, "loans",
            loan_checks.columns, loan_flags,
            run_id, run_timestamp
        )
        audit_results.append(dataset_summary)
        rule_audit_results.extend(rule_metrics)

        # 7. Write dataset-level and rule-level audit reports.
        dataset_audit_df = spark.createDataFrame(audit_results)
        rule_audit_df = spark.createDataFrame(rule_audit_results)

        dataset_audit_path = AUDIT / "dataset_summary"
        rule_audit_path = AUDIT / "rule_metrics"

        (
            dataset_audit_df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(dataset_audit_path))
        )

        (
            rule_audit_df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(rule_audit_path))
        )

        print("\\nSILVER DATASET RECONCILIATION")
        dataset_audit_df.show(truncate=False)

        print("\\nSILVER RULE-LEVEL QUALITY METRICS")
        rule_audit_df.orderBy("dataset", "rule_id").show(truncate=False)

        failed_reconciliations = [
            row["dataset"]
            for row in audit_results
            if row["reconciliation_status"] != "RECONCILED"
        ]
        if failed_reconciliations:
            raise RuntimeError(
                "Silver reconciliation failed for: "
                + ", ".join(failed_reconciliations)
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

