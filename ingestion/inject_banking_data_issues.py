
import csv
import random
from pathlib import Path

random.seed(42)

BASE = Path(__file__).resolve().parents[1]
SOURCE = BASE / "data" / "source"
RAW = BASE / "data" / "source_raw"
RAW.mkdir(parents=True, exist_ok=True)


def read_csv(filename):
    with open(SOURCE / filename, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(filename, records):
    with open(RAW / filename, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)


customers = read_csv("customers.csv")
accounts = read_csv("accounts.csv")
transactions = read_csv("transactions.csv")
cards = read_csv("credit_cards.csv")
loans = read_csv("loans.csv")

# 1. Missing customer city
for row in customers[:20]:
    row["city"] = ""

# 2. Invalid customer references in accounts
for row in accounts[:10]:
    row["customer_id"] = "C999999"

# 3. Duplicate transactions
transactions.extend([
    row.copy() for row in transactions[:100]
])

# 4. Missing transaction amounts
for row in transactions[100:150]:
    row["amount"] = ""

# 5. Negative transaction amounts
for row in transactions[150:175]:
    row["amount"] = "-10.00"

# 6. Invalid account references
for row in transactions[175:205]:
    row["account_id"] = "A9999999"

# 7. Customer/account relationship mismatch
account_customer = {
    row["account_id"]: row["customer_id"]
    for row in accounts
}

customer_ids = [row["customer_id"] for row in customers]

for row in transactions[205:230]:
    valid_customer = account_customer[row["account_id"]]
    alternatives = [
        cid for cid in customer_ids if cid != valid_customer
    ]
    row["customer_id"] = random.choice(alternatives)

# Write all five datasets to a separate raw folder
write_csv("customers.csv", customers)
write_csv("accounts.csv", accounts)
write_csv("transactions.csv", transactions)
write_csv("credit_cards.csv", cards)
write_csv("loans.csv", loans)

print("Banking data defect simulation completed.")
print("Raw datasets saved to:", RAW)
print("Duplicate transactions injected: 100")
print("Missing transaction amounts: 50")
print("Negative transaction amounts: 25")
print("Invalid account references: 30")
print("Customer/account mismatches: 25")
print("Missing customer cities: 20")
print("Invalid account/customer references: 10")
