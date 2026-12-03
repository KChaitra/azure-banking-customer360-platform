"""Refactored Gold layer for Banking Customer 360."""
from datetime import datetime, timezone
from pathlib import Path
import uuid

from pyspark.sql import SparkSession, functions as F

BASE_DIR = Path(__file__).resolve().parents[2]
SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_DIR = BASE_DIR / "data" / "gold"


def read_silver(spark, dataset):
    return (spark.read.option("header", True).option("inferSchema", True)
            .csv(str(SILVER_DIR / dataset)))


def write_parquet(df, path):
    df.write.mode("overwrite").parquet(str(path))


def prepare_gold_inputs(customers, accounts, cards, loans, transactions):
    customers = customers.withColumn("customer_id", F.trim("customer_id"))
    accounts = (accounts.withColumn("customer_id", F.trim("customer_id"))
        .withColumn("account_balance", F.col("account_balance").cast("decimal(20,2)"))
        .withColumn("account_status_norm", F.upper(F.trim("account_status")))
        .withColumn("currency", F.upper(F.trim("currency"))))
    cards = (cards.withColumn("customer_id", F.trim("customer_id"))
        .withColumn("credit_limit", F.col("credit_limit").cast("decimal(20,2)"))
        .withColumn("outstanding_balance", F.col("outstanding_balance").cast("decimal(20,2)"))
        .withColumn("card_status_norm", F.upper(F.trim("card_status"))))
    loans = (loans.withColumn("customer_id", F.trim("customer_id"))
        .withColumn("principal_amount", F.col("principal_amount").cast("decimal(20,2)"))
        .withColumn("outstanding_amount", F.col("outstanding_amount").cast("decimal(20,2)"))
        .withColumn("loan_status_norm", F.upper(F.trim("loan_status"))))
    transactions = (transactions.withColumn("customer_id", F.trim("customer_id"))
        .withColumn("amount", F.col("amount").cast("decimal(20,2)"))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("transaction_ts", F.coalesce(
            F.to_timestamp("transaction_date"),
            F.to_timestamp("transaction_date", "yyyy-MM-dd")))
        .withColumn("transaction_status_norm", F.upper(F.trim("transaction_status"))))
    return customers, accounts, cards, loans, transactions


def build_financial_summary(accounts, transactions, run_id, run_timestamp):
    account_metrics = (accounts.groupBy("customer_id", "currency").agg(
        F.countDistinct("account_id").alias("account_count"),
        F.sum("account_balance").alias("total_account_balance"),
        F.sum(F.when(F.col("account_status_norm") == "ACTIVE", 1).otherwise(0))
         .alias("active_account_count")))
    transaction_metrics = (transactions.groupBy("customer_id", "currency").agg(
        F.countDistinct("transaction_id").alias("transaction_count"),
        F.sum("amount").alias("total_transaction_amount"),
        F.max("transaction_ts").alias("last_transaction_timestamp")))
    return (account_metrics.join(transaction_metrics, ["customer_id", "currency"], "full_outer")
        .fillna({"account_count": 0, "active_account_count": 0, "transaction_count": 0})
        .withColumn("account_count", F.col("account_count").cast("long"))
        .withColumn("active_account_count", F.col("active_account_count").cast("long"))
        .withColumn("transaction_count", F.col("transaction_count").cast("long"))
        .withColumn("_gold_run_id", F.lit(run_id))
        .withColumn("_gold_run_timestamp", F.lit(run_timestamp))
        .orderBy("customer_id", "currency"))


def build_customer_360(customers, accounts, cards, loans, transactions,
                       run_id, run_timestamp):
    account_metrics = accounts.groupBy("customer_id").agg(
        F.countDistinct("account_id").alias("total_account_count"),
        F.sum(F.when(F.col("account_status_norm") == "ACTIVE", 1).otherwise(0))
         .alias("active_account_count"))
    card_metrics = cards.groupBy("customer_id").agg(
        F.countDistinct("card_id").alias("credit_card_count"),
        F.sum("credit_limit").alias("total_credit_limit_unspecified_currency"),
        F.sum("outstanding_balance").alias("total_card_outstanding_unspecified_currency"),
        F.sum(F.when(F.col("card_status_norm") == "ACTIVE", 1).otherwise(0))
         .alias("active_credit_card_count"),
        F.sum(F.when(F.col("outstanding_balance") > F.col("credit_limit"), 1).otherwise(0))
         .alias("credit_limit_breach_count"))
    loan_metrics = loans.groupBy("customer_id").agg(
        F.countDistinct("loan_id").alias("loan_count"),
        F.sum("principal_amount").alias("total_loan_principal_unspecified_currency"),
        F.sum("outstanding_amount").alias("total_loan_outstanding_unspecified_currency"),
        F.sum(F.when(F.col("loan_status_norm") == "ACTIVE", 1).otherwise(0))
         .alias("active_loan_count"))
    transaction_metrics = transactions.groupBy("customer_id").agg(
        F.countDistinct("transaction_id").alias("total_transaction_count"),
        F.max("transaction_ts").alias("last_transaction_timestamp"))
    return (customers.join(account_metrics, "customer_id", "left")
        .join(card_metrics, "customer_id", "left")
        .join(loan_metrics, "customer_id", "left")
        .join(transaction_metrics, "customer_id", "left")
        .fillna({"total_account_count": 0, "active_account_count": 0,
                 "credit_card_count": 0, "active_credit_card_count": 0,
                 "credit_limit_breach_count": 0, "loan_count": 0,
                 "active_loan_count": 0, "total_transaction_count": 0})
        .withColumn("total_account_count", F.col("total_account_count").cast("long"))
        .withColumn("active_account_count", F.col("active_account_count").cast("long"))
        .withColumn("credit_card_count", F.col("credit_card_count").cast("long"))
        .withColumn("active_credit_card_count", F.col("active_credit_card_count").cast("long"))
        .withColumn("credit_limit_breach_count", F.col("credit_limit_breach_count").cast("long"))
        .withColumn("loan_count", F.col("loan_count").cast("long"))
        .withColumn("active_loan_count", F.col("active_loan_count").cast("long"))
        .withColumn("total_transaction_count", F.col("total_transaction_count").cast("long"))
        .withColumn("customer_relationship_status",
            F.when(F.col("customer_status").isNull(), F.lit("UNKNOWN"))
             .otherwise(F.upper(F.trim("customer_status"))))
        .withColumn("has_credit_limit_breach", F.col("credit_limit_breach_count") > 0)
        .withColumn("_gold_run_id", F.lit(run_id))
        .withColumn("_gold_run_timestamp", F.lit(run_timestamp))
        .orderBy("customer_id"))


def validate_customer_360(customers, customer_360):
    source_count = customers.count()
    gold_count = customer_360.count()
    duplicate_count = (customer_360.groupBy("customer_id").count()
                       .filter(F.col("count") > 1).count())
    null_key_count = customer_360.filter(
        F.col("customer_id").isNull() | (F.trim("customer_id") == "")).count()
    if source_count != gold_count:
        raise RuntimeError(f"Customer reconciliation failed: Silver={source_count}, Gold={gold_count}")
    if duplicate_count:
        raise RuntimeError(f"Customer 360 contains {duplicate_count} duplicate customer keys")
    if null_key_count:
        raise RuntimeError(f"Customer 360 contains {null_key_count} null/blank customer keys")
    return {"silver_customer_count": source_count, "gold_customer_count": gold_count,
            "duplicate_customer_keys": duplicate_count, "null_customer_keys": null_key_count}


def main():
    run_id = str(uuid.uuid4())
    run_timestamp = datetime.now(timezone.utc).isoformat()
    spark = (SparkSession.builder.appName("BankingCustomer360Gold")
             .master("local[*]").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        print("\nReading Silver datasets...")
        inputs = [read_silver(spark, name) for name in
                  ("customers", "accounts", "credit_cards", "loans", "transactions")]
        customers, accounts, cards, loans, transactions = prepare_gold_inputs(*inputs)
        financial_summary = build_financial_summary(accounts, transactions, run_id, run_timestamp)
        customer_360 = build_customer_360(
            customers, accounts, cards, loans, transactions, run_id, run_timestamp)
        validation = validate_customer_360(customers, customer_360)
        print("\nWriting Gold outputs...")
        write_parquet(customer_360, GOLD_DIR / "customer_360")
        write_parquet(financial_summary, GOLD_DIR / "customer_financial_summary")
        print("\n========== GOLD LAYER SUMMARY ==========")
        print(f"Run ID: {run_id}")
        print(f"Run timestamp (UTC): {run_timestamp}")
        print(f"Silver customers: {validation['silver_customer_count']}")
        print(f"Gold customer_360 rows: {validation['gold_customer_count']}")
        print(f"Customer key duplicates: {validation['duplicate_customer_keys']}")
        print(f"Customer key nulls: {validation['null_customer_keys']}")
        print(f"Financial summary rows: {financial_summary.count()}")
        print("\nCustomer 360 sample:")
        customer_360.show(10, truncate=False)
        print("\nFinancial summary sample:")
        financial_summary.show(10, truncate=False)
        print("\nGold outputs written to:")
        print(GOLD_DIR / "customer_360")
        print(GOLD_DIR / "customer_financial_summary")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
