
import csv
import json
from pathlib import Path
from collections import defaultdict

BASE = Path(__file__).resolve().parents[1]

RAW = BASE / "data" / "source_raw"
QUALITY = BASE / "data" / "quality"

VALID = QUALITY / "valid"
QUARANTINE = QUALITY / "quarantine"
AUDIT = QUALITY / "audit"

for folder in [VALID, QUARANTINE, AUDIT]:
    folder.mkdir(parents=True, exist_ok=True)


def read_csv(filename):
    with open(RAW / filename, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path, records, fields):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f, fieldnames=fields, extrasaction="ignore"
        )
        writer.writeheader()
        writer.writerows(records)


# Load banking datasets
customers = read_csv("customers.csv")
accounts = read_csv("accounts.csv")
transactions = read_csv("transactions.csv")
cards = read_csv("credit_cards.csv")
loans = read_csv("loans.csv")


# Build reference data
customer_ids = {r["customer_id"] for r in customers}

account_lookup = {
    r["account_id"]: r["customer_id"]
    for r in accounts
}

valid_account_lookup = {
    account_id: customer_id
    for account_id, customer_id in account_lookup.items()
    if customer_id in customer_ids
}

audit_results = []
quarantine_records = defaultdict(list)


def validate_dataset(filename, records, rules):
    valid_records = []
    seen = set()

    for row_number, row in enumerate(records, start=2):
        reasons = []

        for rule_id, rule_function in rules:
            reason = rule_function(row, seen)

            if reason:
                reasons.append({
                    "rule_id": rule_id,
                    "reason": reason
                })

        if reasons:
            quarantine_records[filename].append({
                "source_file": filename,
                "source_row_number": row_number,
                "rejection_reasons": json.dumps(reasons),
                "original_record": json.dumps(row)
            })

            for item in reasons:
                audit_results.append({
                    "source_file": filename,
                    "rule_id": item["rule_id"],
                    "rejection_reason": item["reason"],
                    "source_row_number": row_number
                })
        else:
            valid_records.append(row)

        # Track transaction IDs after validation.
        # First occurrence is retained; subsequent
        # occurrences are quarantined.
        if filename == "transactions.csv":
            seen.add(row["transaction_id"])

    return valid_records


# Customer validation
def customer_city(row, seen):
    if not row["city"].strip():
        return "Customer city is missing"


def account_customer_reference(row, seen):
    if row["customer_id"] not in customer_ids:
        return "Invalid customer reference"


# Transaction validation
def duplicate_transaction(row, seen):
    if row["transaction_id"] in seen:
        return "Duplicate transaction ID"


def missing_amount(row, seen):
    if not row["amount"].strip():
        return "Transaction amount is missing"


def negative_amount(row, seen):
    amount = row["amount"].strip()

    # Missing amounts are handled by DQ002
    if not amount:
        return None

    try:
        if float(amount) < 0:
            return "Negative transaction amount"
    except ValueError:
        return "Invalid transaction amount format"

def invalid_account(row, seen):
    if row["account_id"] not in account_lookup:
        return "Account reference does not exist"


def invalid_account_owner(row, seen):
    account_id = row["account_id"]

    if (
        account_id in account_lookup
        and account_id not in valid_account_lookup
    ):
        return "Referenced account has invalid customer ownership"

    return None

print("DQ010 diagnostic:")
print("Invalid account ownership:",
      len(account_lookup) - len(valid_account_lookup))

print(
    "Affected transactions:",
    sum(
        1 for row in transactions
        if row["account_id"] in account_lookup
        and row["account_id"] not in valid_account_lookup
    )
)



def customer_account_mismatch(row, seen):
    expected_customer = valid_account_lookup.get(row["account_id"])

    if expected_customer and row["customer_id"] != expected_customer:
        return "Customer does not own referenced account"


# Execute validation
valid_customers = validate_dataset(
    "customers.csv",
    customers,
    [("DQ006", customer_city)]
)

valid_accounts = validate_dataset(
    "accounts.csv",
    accounts,
    [("DQ007", account_customer_reference)]
)

valid_transactions = validate_dataset(
    "transactions.csv",
    transactions,
    [
        ("DQ001", duplicate_transaction),
        ("DQ002", missing_amount),
        ("DQ003", negative_amount),
        ("DQ004", invalid_account),
        ("DQ005", customer_account_mismatch),
        ("DQ010", invalid_account_owner)
    ]
)

# Cards and loans: validate customer references
def card_customer_reference(row, seen):
    if row["customer_id"] not in customer_ids:
        return "Invalid customer reference"


def loan_customer_reference(row, seen):
    if row["customer_id"] not in customer_ids:
        return "Invalid customer reference"


valid_cards = validate_dataset(
    "credit_cards.csv",
    cards,
    [("DQ008", card_customer_reference)]
)

valid_loans = validate_dataset(
    "loans.csv",
    loans,
    [("DQ009", loan_customer_reference)]
)


# Write valid datasets
valid_datasets = {
    "customers.csv": valid_customers,
    "accounts.csv": valid_accounts,
    "transactions.csv": valid_transactions,
    "credit_cards.csv": valid_cards,
    "loans.csv": valid_loans
}

for filename, records in valid_datasets.items():
    fields = list(records[0].keys()) if records else []
    if fields:
        write_csv(VALID / filename, records, fields)


# Write quarantined records
quarantine_fields = [
    "source_file",
    "source_row_number",
    "rejection_reasons",
    "original_record"
]

for filename, records in quarantine_records.items():
    output_name = filename.replace(".csv", "_rejected.csv")
    write_csv(
        QUARANTINE / output_name,
        records,
        quarantine_fields
    )


# Generate audit report
rule_counts = defaultdict(int)

for record in audit_results:
    rule_counts[record["rule_id"]] += 1

summary = []

rule_names = {
    "DQ001": "Duplicate transaction ID",
    "DQ002": "Missing transaction amount",
    "DQ003": "Negative transaction amount",
    "DQ004": "Invalid account reference",
    "DQ005": "Customer/account mismatch",
    "DQ006": "Missing customer city",
    "DQ007": "Invalid account/customer reference",
    "DQ008": "Invalid credit card customer reference",
    "DQ009": "Invalid loan customer reference",
    "DQ010": "Invalid_account_owner",
}

for rule_id, description in rule_names.items():
    summary.append({
        "rule_id": rule_id,
        "description": description,
        "failed_records": rule_counts[rule_id]
    })

write_csv(
    AUDIT / "data_quality_report.csv",
    summary,
    ["rule_id", "description", "failed_records"]
)

write_csv(
    AUDIT / "data_quality_audit.csv",
    audit_results,
    [
        "source_file",
        "rule_id",
        "rejection_reason",
        "source_row_number"
    ]
)

# Final execution summary
print("\nBANKING DATA QUALITY ENGINE")
print("=" * 45)

for filename, records in valid_datasets.items():
    rejected = len(quarantine_records[filename])

    print(
        f"{filename}: "
        f"Valid={len(records):,}, "
        f"Quarantined={rejected:,}"
    )

print("\nRULE-WISE DEFECT SUMMARY")
print("=" * 45)

for item in summary:
    print(
        f"{item['rule_id']} | "
        f"{item['description']} | "
        f"{item['failed_records']}"
    )

print("\nData quality execution completed.")
print("Audit report:", AUDIT / "data_quality_report.csv")
print("Quarantine directory:", QUARANTINE)
	