"""
generate_transactions.py
------------------------
Generates realistic synthetic banking data using the Faker library.
Produces: Users → Accounts → Transactions

Design decisions (from thesis §3.4):
  - Faker provides locale-aware realistic names, IBANs, IPs, etc.
  - No real PII is used — fully GDPR-compliant synthetic data.
  - A small fraction of transactions are deliberately crafted to
    trigger the fraud detection rules defined in §5.2, so the
    pipeline has flagged records to demonstrate detection logic.

Output: Inserts directly into bronze.raw_transactions.
        Users and accounts are written to silver directly
        (they are dimension tables, not subject to medallion ingestion).
"""

import sys
import os
import json
import uuid
import random
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from faker import Faker
from config.config import get_connection

fake = Faker("en_GB")
Faker.seed(42)
random.seed(42)

# ─────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────
NUM_USERS          = 50
ACCOUNTS_PER_USER  = (1, 3)   # min, max
NUM_TRANSACTIONS   = 600
FRAUD_INJECTION_PCT = 0.08    # ~8 % of transactions will be fraud-crafted

ACCOUNT_TYPES      = ["CURRENT", "SAVINGS", "BUSINESS"]
TRANSACTION_TYPES  = ["PURCHASE", "TRANSFER", "WITHDRAWAL", "DEPOSIT", "PAYMENT"]
DEVICE_TYPES       = ["mobile", "web", "atm", "pos_terminal"]
CURRENCIES         = ["EUR", "HUF", "USD", "GBP"]
MERCHANT_CATEGORIES = [
    "Grocery", "Electronics", "Travel", "Dining",
    "Healthcare", "Entertainment", "Utilities", "Retail",
]


def generate_iban():
    """Produce a plausible-looking Hungarian IBAN."""
    return f"HU{random.randint(10,99)}{random.randint(1000000,9999999)}{random.randint(10000000,99999999)}{random.randint(10000000,99999999)}"


def insert_users_and_accounts(conn):
    """
    Write dimension data (users, accounts) directly to silver layer.
    Returns lists so the transaction generator can reference them.
    """
    users    = []
    accounts = []

    with conn.cursor() as cur:
        for _ in range(NUM_USERS):
            uid = str(uuid.uuid4())
            profile = {
                "user_id":       uid,
                "full_name":     fake.name(),
                "email":         fake.unique.email(),
                "phone":         fake.phone_number()[:32],
                "country":       fake.country(),
                "city":          fake.city(),
                "date_of_birth": fake.date_of_birth(minimum_age=18, maximum_age=70).isoformat(),
                "kyc_verified":  random.choice([True, True, True, False]),
            }

            cur.execute("""
                INSERT INTO silver.users
                    (user_id, full_name, email, phone, country, city, date_of_birth, kyc_verified)
                VALUES
                    (%(user_id)s, %(full_name)s, %(email)s, %(phone)s,
                     %(country)s, %(city)s, %(date_of_birth)s, %(kyc_verified)s)
                ON CONFLICT (user_id) DO NOTHING
            """, profile)
            users.append(profile)

            # Create 1–3 accounts for this user
            for _ in range(random.randint(*ACCOUNTS_PER_USER)):
                acct_id = str(uuid.uuid4())
                acct = {
                    "account_id":   acct_id,
                    "user_id":      uid,
                    "account_type": random.choice(ACCOUNT_TYPES),
                    "iban":         generate_iban(),
                    "currency":     "EUR",
                    "balance":      round(random.uniform(100, 50000), 2),
                }
                cur.execute("""
                    INSERT INTO silver.accounts
                        (account_id, user_id, account_type, iban, currency, balance)
                    VALUES
                        (%(account_id)s, %(user_id)s, %(account_type)s,
                         %(iban)s, %(currency)s, %(balance)s)
                    ON CONFLICT (account_id) DO NOTHING
                """, acct)
                accounts.append(acct)

    conn.commit()
    print(f"  ✔ Inserted {len(users)} users and {len(accounts)} accounts into silver.")
    return users, accounts


def build_transaction(account, users_by_id, is_fraud=False,
                      prev_ts=None, user_daily_avg=None):
    """
    Craft a single raw transaction record.

    Fraud injection strategy (thesis §5.2):
      Rule 1 — High-value deviation:  amount set to >3× user daily average.
      Rule 2 — Velocity anomaly:      timestamp set within 5 s of prev_ts.
    """
    txn_ts = fake.date_time_between(
        start_date="-30d", end_date="now",
        tzinfo=timezone.utc,
    )

    # Normal amount range
    amount = round(random.uniform(5, 2000), 2)

    fraud_type = None
    if is_fraud:
        fraud_type = random.choice(["high_value", "velocity"])
        if fraud_type == "high_value" and user_daily_avg:
            # Exceed 3× the daily average (thesis rule 1)
            amount = round(user_daily_avg * random.uniform(3.5, 8.0), 2)
        elif fraud_type == "velocity" and prev_ts:
            # Occur within 5 seconds of the previous transaction (thesis rule 2)
            txn_ts = prev_ts + timedelta(seconds=random.randint(1, 5))

    record = {
        "transaction_id":    str(uuid.uuid4()),
        "account_id":        account["account_id"],
        "user_id":           account["user_id"],
        "transaction_type":  random.choice(TRANSACTION_TYPES),
        "amount":            str(amount),
        "currency":          account["currency"],
        "merchant_name":     fake.company(),
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "transaction_ts":    txn_ts.isoformat(),
        "source_ip":         fake.ipv4_public(),
        "device_type":       random.choice(DEVICE_TYPES),
        "status":            random.choice(["COMPLETED", "COMPLETED", "COMPLETED", "PENDING", "FAILED"]),
    }

    # Store raw JSON payload — simulates CDC source event
    record["raw_payload"] = json.dumps(record)
    return record, txn_ts


def insert_raw_transactions(conn, accounts, users_by_id):
    """
    Generate NUM_TRANSACTIONS records and insert into bronze.raw_transactions.
    A fraction (FRAUD_INJECTION_PCT) are deliberately crafted as fraud.
    """
    fraud_count = int(NUM_TRANSACTIONS * FRAUD_INJECTION_PCT)
    normal_count = NUM_TRANSACTIONS - fraud_count

    inserted = 0
    prev_ts_by_account = {}
    user_daily_avg = 500.0  # baseline average for fraud rule 1

    rows = []

    for i in range(NUM_TRANSACTIONS):
        account = random.choice(accounts)
        is_fraud = (i < fraud_count)
        prev_ts  = prev_ts_by_account.get(account["account_id"])

        record, ts = build_transaction(
            account, users_by_id,
            is_fraud=is_fraud,
            prev_ts=prev_ts,
            user_daily_avg=user_daily_avg,
        )
        prev_ts_by_account[account["account_id"]] = ts
        rows.append(record)

    with conn.cursor() as cur:
        for row in rows:
            try:
                cur.execute("""
                    INSERT INTO bronze.raw_transactions
                        (transaction_id, account_id, user_id, transaction_type,
                         amount, currency, merchant_name, merchant_category,
                         transaction_ts, source_ip, device_type, status, raw_payload)
                    VALUES
                        (%(transaction_id)s, %(account_id)s, %(user_id)s, %(transaction_type)s,
                         %(amount)s, %(currency)s, %(merchant_name)s, %(merchant_category)s,
                         %(transaction_ts)s, %(source_ip)s, %(device_type)s, %(status)s, %(raw_payload)s)
                    ON CONFLICT (transaction_id) DO NOTHING
                """, row)
                inserted += 1
            except Exception as e:
                print(f"  ⚠ Skipped duplicate: {row['transaction_id']} — {e}")
                conn.rollback()

    conn.commit()
    print(f"  ✔ Inserted {inserted} raw transactions into bronze "
          f"({fraud_count} fraud-crafted, {normal_count} normal).")
    return inserted


def run():
    print("\n══════════════════════════════════════════════")
    print("  DATA GENERATOR — Synthetic Banking Data")
    print("══════════════════════════════════════════════")

    conn = get_connection()
    try:
        print("\n[1/2] Generating users and accounts ...")
        users, accounts = insert_users_and_accounts(conn)
        users_by_id = {u["user_id"]: u for u in users}

        print("\n[2/2] Generating raw transactions (bronze layer) ...")
        insert_raw_transactions(conn, accounts, users_by_id)

        print("\n✅  Data generation complete.\n")
    finally:
        conn.close()


if __name__ == "__main__":
    run()
