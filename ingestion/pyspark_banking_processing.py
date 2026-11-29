
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

BASE = Path(__file__).resolve().parents[1]

RAW = BASE / "data" / "source_raw"
OUTPUT = BASE / "data" / "spark_output"

VALID = OUTPUT / "valid"
QUARANTINE = OUTPUT / "quarantine"
AUDIT = OUTPUT / "audit"

for folder in [VALID, QUARANTINE, AUDIT]:
    folder.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. CREATE SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("BankingTransactionProcessing")
    .master("local[*]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\nBANKING SPARK PROCESSING STARTED")


# --------------------------------------------------
# 3. READ BANKING DATASETS
# --------------------------------------------------

def read_csv(filename):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "FAILFAST")
        .csv(str(RAW / filename))
    )


customers = read_csv("customers.csv")
accounts = read_csv("accounts.csv")
transactions = read_csv("transactions.csv")
cards = read_csv("credit_cards.csv")
loans = read_csv("loans.csv")

print("\nSOURCE RECORD COUNTS")

for name, df in [
    ("Customers", customers),
    ("Accounts", accounts),
    ("Transactions", transactions),
    ("Credit Cards", cards),
    ("Loans", loans)
]:
    print(f"{name}: {df.count():,}")


# --------------------------------------------------
# 4. CREATE CUSTOMER AND ACCOUNT REFERENCE DATA
# --------------------------------------------------

customer_ids = (
    customers
    .select("customer_id")
    .distinct()
    .withColumn("_customer_exists", F.lit(True))
)

account_reference = (
    accounts.alias("a")
    .join(
        customer_ids.alias("c"),
        F.col("a.customer_id") == F.col("c.customer_id"),
        "left"
    )
    .select(
        F.col("a.account_id"),
        F.col("a.customer_id").alias("account_customer_id"),
        F.col("c._customer_exists")
    )
)


# --------------------------------------------------
# 5. PREPARE TRANSACTIONS
# --------------------------------------------------

original_columns = transactions.columns

transaction_window = (
    Window
    .partitionBy("transaction_id")
    .orderBy(F.monotonically_increasing_id())
)

tx = (
    transactions
    .withColumn("_source_order", F.monotonically_increasing_id())
    .withColumn(
        "_duplicate_rank",
        F.row_number().over(transaction_window)
    )
    .join(account_reference, "account_id", "left")
)

# Convert amount to numeric for validation
tx = tx.withColumn(
    "_amount_numeric",
    F.trim(F.col("amount")).cast("double")
)


# --------------------------------------------------
# 6. IMPLEMENT TRANSACTION DATA QUALITY RULES
# --------------------------------------------------

# DQ001: Duplicate transaction ID
tx = tx.withColumn(
    "DQ001",
    F.col("_duplicate_rank") > 1
)

# DQ002: Missing transaction amount
tx = tx.withColumn(
    "DQ002",
    F.col("amount").isNull()
    | (F.trim(F.col("amount")) == "")
)

# DQ003: Negative transaction amount
tx = tx.withColumn(
    "DQ003",
    F.col("_amount_numeric") < 0
)

# DQ004: Invalid account reference
tx = tx.withColumn(
    "DQ004",
    F.col("account_customer_id").isNull()
)

# DQ005: Customer/account mismatch
tx = tx.withColumn(
    "DQ005",
    F.col("_customer_exists").isNotNull()
    & (F.col("customer_id") != F.col("account_customer_id"))
)

# DQ010: Account exists but its owner is invalid
tx = tx.withColumn(
    "DQ010",
    F.col("account_customer_id").isNotNull()
    & F.col("_customer_exists").isNull()
)


# --------------------------------------------------
# 7. BUILD REJECTION REASONS
# --------------------------------------------------

rule_ids = [
    "DQ001",
    "DQ002",
    "DQ003",
    "DQ004",
    "DQ005",
    "DQ010"
]

rule_descriptions = {
    "DQ001": "Duplicate transaction ID",
    "DQ002": "Missing transaction amount",
    "DQ003": "Negative transaction amount",
    "DQ004": "Invalid account reference",
    "DQ005": "Customer/account mismatch",
    "DQ010": "Invalid account ownership"
}

reason_array = F.array(*[
    F.when(
        F.col(rule_id),
        F.lit(rule_descriptions[rule_id])
    ).otherwise(F.lit(None).cast("string"))
    for rule_id in rule_ids
])

tx = tx.withColumn(
    "rejection_reasons",
    F.filter(reason_array, lambda x: x.isNotNull())
)

tx = tx.withColumn(
    "is_rejected",
    F.size("rejection_reasons") > 0
)


# --------------------------------------------------
# 8. SEPARATE VALID AND REJECTED TRANSACTIONS
# --------------------------------------------------

valid_transactions = tx.filter(
    ~F.col("is_rejected")
)

rejected_transactions = tx.filter(
    F.col("is_rejected")
)

valid_count = valid_transactions.count()
rejected_count = rejected_transactions.count()

print("\nTRANSACTION PROCESSING RESULTS")
print("Valid transactions:", valid_count)
print("Quarantined transactions:", rejected_count)


# --------------------------------------------------
# 9. GENERATE RULE-WISE AUDIT SUMMARY
# --------------------------------------------------

rule_counts = (
    tx.agg(*[
        F.sum(F.col(rule_id).cast("long")).alias(rule_id)
        for rule_id in rule_ids
    ])
    .first()
    .asDict()
)

# Additional customer and account validations
dq006 = customers.filter(
    F.col("city").isNull()
    | (F.trim(F.col("city")) == "")
).count()

dq007 = accounts.join(
    customer_ids,
    accounts.customer_id == customer_ids.customer_id,
    "left_anti"
).count()

dq008 = cards.join(
    customer_ids,
    cards.customer_id == customer_ids.customer_id,
    "left_anti"
).count()

dq009 = loans.join(
    customer_ids,
    loans.customer_id == customer_ids.customer_id,
    "left_anti"
).count()

rule_counts.update({
    "DQ006": dq006,
    "DQ007": dq007,
    "DQ008": dq008,
    "DQ009": dq009
})

all_rule_descriptions = {
    **rule_descriptions,
    "DQ006": "Missing customer city",
    "DQ007": "Invalid account/customer reference",
    "DQ008": "Invalid credit card customer reference",
    "DQ009": "Invalid loan customer reference"
}

audit_records = [
    (
        rule_id,
        all_rule_descriptions[rule_id],
        int(rule_counts.get(rule_id) or 0)
    )
    for rule_id in all_rule_descriptions
]

audit_df = spark.createDataFrame(
    audit_records,
    ["rule_id", "description", "failed_records"]
)

print("\nBANKING DATA QUALITY SUMMARY")

audit_df.orderBy("rule_id").show(truncate=False)


# --------------------------------------------------
# 10. WRITE VALID TRANSACTIONS
# --------------------------------------------------

(
    valid_transactions
    .select(*original_columns)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(str(VALID / "transactions"))
)


# --------------------------------------------------
# 11. WRITE QUARANTINED TRANSACTIONS
# --------------------------------------------------

(
    rejected_transactions
    .select(
        *original_columns,
        F.concat_ws(
            " | ",
            "rejection_reasons"
        ).alias("rejection_reason")
    )
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(str(QUARANTINE / "transactions"))
)


# --------------------------------------------------
# 12. WRITE AUDIT REPORT
# --------------------------------------------------

(
    audit_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(str(AUDIT / "data_quality_report"))
)


print("\nOUTPUT LOCATIONS")
print("Valid:", VALID / "transactions")
print("Quarantine:", QUARANTINE / "transactions")
print("Audit:", AUDIT / "data_quality_report")

print("\nBANKING SPARK PROCESSING COMPLETED")

spark.stop()
