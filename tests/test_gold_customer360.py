from pyspark.sql import functions as F
from transformations.gold import gold_customer360 as gold


def create_test_data(spark):
    customers = spark.createDataFrame(
        [
            ("C001", "Customer One", "ACTIVE"),
            ("C002", "Customer Two", "ACTIVE")
        ],
        ["customer_id", "customer_name", "customer_status"]
    )

    accounts = spark.createDataFrame(
        [
            ("A001", "C001", "100.00", "QAR", "ACTIVE"),
            ("A002", "C001", "50.00", "USD", "ACTIVE")
        ],
        [
            "account_id", "customer_id", "account_balance",
            "currency", "account_status"
        ]
    )

    cards = spark.createDataFrame(
        [("CARD001", "C001", "1000.00", "200.00", "ACTIVE")],
        [
            "card_id", "customer_id", "credit_limit",
            "outstanding_balance", "card_status"
        ]
    )

    loans = spark.createDataFrame(
        [("LOAN001", "C001", "5000.00", "3000.00", "ACTIVE")],
        [
            "loan_id", "customer_id", "principal_amount",
            "outstanding_amount", "loan_status"
        ]
    )

    transactions = spark.createDataFrame(
        [
            ("T001", "C001", "10.00", "QAR", "2026-12-01", "SUCCESS"),
            ("T002", "C001", "5.00", "USD", "2026-12-01", "SUCCESS")
        ],
        [
            "transaction_id", "customer_id", "amount",
            "currency", "transaction_date", "transaction_status"
        ]
    )

    return gold.prepare_gold_inputs(
        customers, accounts, cards, loans, transactions
    )


def test_customer_360_retains_customers_without_activity(spark):
    customers, accounts, cards, loans, transactions = create_test_data(spark)

    result = gold.build_customer_360(
        customers,
        accounts,
        cards,
        loans,
        transactions,
        "test-run",
        "2026-12-02T00:00:00+00:00"
    )

    assert result.count() == 2

    customer_ids = {
        row["customer_id"]
        for row in result.select("customer_id").collect()
    }

    assert customer_ids == {"C001", "C002"}

    customer_two = result.filter(
        F.col("customer_id") == "C002"
    ).first()

    assert customer_two["total_account_count"] == 0
    assert customer_two["total_transaction_count"] == 0

    validation = gold.validate_customer_360(customers, result)

    assert validation["silver_customer_count"] == 2
    assert validation["gold_customer_count"] == 2
    assert validation["duplicate_customer_keys"] == 0
    assert validation["null_customer_keys"] == 0


def test_financial_summary_keeps_currencies_separate(spark):
    customers, accounts, cards, loans, transactions = create_test_data(spark)

    result = gold.build_financial_summary(
        accounts,
        transactions,
        "test-run",
        "2026-12-02T00:00:00+00:00"
    )

    rows = {row["currency"]: row for row in result.collect()}

    assert set(rows.keys()) == {"QAR", "USD"}

    assert float(rows["QAR"]["total_account_balance"]) == 100.00
    assert float(rows["USD"]["total_account_balance"]) == 50.00

    assert float(rows["QAR"]["total_transaction_amount"]) == 10.00
    assert float(rows["USD"]["total_transaction_amount"]) == 5.00

    assert rows["QAR"]["account_count"] == 1
    assert rows["USD"]["account_count"] == 1
