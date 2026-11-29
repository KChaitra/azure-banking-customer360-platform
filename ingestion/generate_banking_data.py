import csv
import random
from pathlib import Path
from datetime import datetime, timedelta
from decimal import Decimal

random.seed(42)

BASE_DIR = Path(__file__).resolve().parents[1]
SOURCE_DIR = BASE_DIR / "data" / "source"
SOURCE_DIR.mkdir(parents=True, exist_ok=True)

def save_csv(filename, records):
    if not records:
        return

    path = SOURCE_DIR / filename

    with open(path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)

    print(f"Created {filename}: {len(records):,} records")


# 1. Customers
customers = []

for i in range(1, 1001):
    customers.append({
        "customer_id": f"C{i:06}",
        "customer_name": f"Customer_{i}",
        "age": random.randint(21, 75),
        "city": random.choice(
            ["Doha", "Dubai", "Bangalore", "Mumbai", "London"]
        ),
        "country": random.choice(["Qatar", "India", "UAE"]),
        "risk_category": random.choice(
            ["LOW", "MEDIUM", "HIGH"]
        ),
        "customer_status": random.choice(
            ["ACTIVE", "ACTIVE", "ACTIVE", "INACTIVE"]
        ),
        "created_date": (
            datetime.now() - timedelta(days=random.randint(100, 2000))
        ).date().isoformat()
    })

save_csv("customers.csv", customers)


# 2. Accounts
accounts = []

for i in range(1, 1501):
    customer = random.choice(customers)

    accounts.append({
        "account_id": f"A{i:07}",
        "customer_id": customer["customer_id"],
        "account_type": random.choice(
            ["SAVINGS", "CURRENT"]
        ),
        "account_balance": str(
            Decimal(random.randint(1000, 500000)) / 100
        ),
        "currency": "QAR",
        "account_status": random.choice(
            ["ACTIVE", "ACTIVE", "CLOSED"]
        )
    })

save_csv("accounts.csv", accounts)


# 3. Transactions
transactions = []

transaction_types = ["DEBIT", "CREDIT", "TRANSFER"]
merchants = [
    "SUPERMARKET",
    "RESTAURANT",
    "ATM",
    "ONLINE",
    "UTILITY",
    "INTERNATIONAL_TRANSFER"
]

for i in range(1, 100001):
    account = random.choice(accounts)

    transactions.append({
        "transaction_id": f"T{i:09}",
        "account_id": account["account_id"],
        "customer_id": account["customer_id"],
        "transaction_type": random.choice(transaction_types),
        "amount": str(
            Decimal(random.randint(100, 500000)) / 100
        ),
        "currency": "QAR",
        "merchant_category": random.choice(merchants),
        "transaction_date": (
            datetime.now() - timedelta(
                days=random.randint(0, 90),
                minutes=random.randint(0, 1440)
            )
        ).isoformat(timespec="seconds"),
        "channel": random.choice(
            ["MOBILE", "ATM", "BRANCH", "INTERNET"]
        ),
        "transaction_status": random.choice(
            ["SUCCESS", "SUCCESS", "SUCCESS", "FAILED"]
        )
    })

save_csv("transactions.csv", transactions)


# 4. Credit cards
cards = []

for i in range(1, 601):
    customer = random.choice(customers)

    cards.append({
        "card_id": f"CC{i:06}",
        "customer_id": customer["customer_id"],
        "credit_limit": random.choice(
            [5000, 10000, 20000, 50000]
        ),
        "outstanding_balance": random.randint(0, 15000),
        "card_status": random.choice(
            ["ACTIVE", "BLOCKED", "EXPIRED"]
        )
    })

save_csv("credit_cards.csv", cards)


# 5. Loans
loans = []

for i in range(1, 401):
    customer = random.choice(customers)

    principal = random.choice(
        [10000, 25000, 50000, 100000, 200000]
    )

    loans.append({
        "loan_id": f"L{i:06}",
        "customer_id": customer["customer_id"],
        "loan_type": random.choice(
            ["PERSONAL", "HOME", "AUTO"]
        ),
        "principal_amount": principal,
        "outstanding_amount": random.randint(
            1000, principal
        ),
        "loan_status": random.choice(
            ["ACTIVE", "CLOSED", "DEFAULT"]
        )
    })

save_csv("loans.csv", loans)


print("\nBanking source data generation completed.")
print(f"Output directory: {SOURCE_DIR}")
