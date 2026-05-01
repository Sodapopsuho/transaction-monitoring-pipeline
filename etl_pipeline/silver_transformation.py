"""
silver_transformation.py
------------------------
Stage 2 of the Medallion Pipeline: Bronze → Silver.

Thesis reference: §5.1 (Pipeline Flow), §5.2 (Fraud Detection Logic).

Responsibilities:
  1. Read unprocessed records from bronze.raw_transactions.
  2. Validate each record (type-casting, null checks, referential integrity).
  3. Apply deterministic fraud detection rules (§5.2).
  4. Write valid records to silver.transactions.
  5. Write invalid records to silver.rejected_records with a reason.
  6. Log execution to audit.pipeline_logs.

ELT principle: Raw data is preserved in bronze — silver contains
a REFINED copy, not a replacement.
"""

import sys
import os
import uuid
from datetime import datetime, timezone, date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.config import get_connection
from etl_pipeline.fraud_detection import apply_fraud_rules

VALID_TRANSACTION_TYPES = {"PURCHASE", "TRANSFER", "WITHDRAWAL", "DEPOSIT", "PAYMENT"}
VALID_STATUSES          = {"COMPLETED", "PENDING", "FAILED"}


def log_to_audit(conn, run_id, status, rows_read=0, rows_written=0,
                 rows_rejected=0, fraud_flags=0, error_msg=None,
                 started_at=None, completed_at=None):
    duration = None
    if started_at and completed_at:
        duration = (completed_at - started_at).total_seconds()
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO audit.pipeline_logs
                (run_id, pipeline_stage, status, rows_read, rows_written,
                 rows_rejected, fraud_flags_raised, error_message,
                 started_at, completed_at, duration_seconds)
            VALUES (%s,'SILVER',%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (run_id, status, rows_read, rows_written, rows_rejected,
              fraud_flags, error_msg, started_at, completed_at, duration))
    conn.commit()


def validate_record(row: dict) -> tuple:
    """
    Validate a single bronze record.
    Returns (is_valid: bool, error_reason: str | None, cleaned_row: dict | None).
    """
    cleaned = {}

    # ── Required fields ───────────────────────────────────────────
    if not row.get("transaction_id"):
        return False, "Missing transaction_id", None
    if not row.get("account_id"):
        return False, "Missing account_id", None
    if not row.get("user_id"):
        return False, "Missing user_id", None

    # ── Amount: must be a positive number ────────────────────────
    try:
        amount = float(row["amount"])
        if amount <= 0:
            return False, f"Non-positive amount: {amount}", None
    except (TypeError, ValueError):
        return False, f"Invalid amount format: {row.get('amount')}", None

    # ── Transaction type ─────────────────────────────────────────
    txn_type = str(row.get("transaction_type", "")).upper()
    if txn_type not in VALID_TRANSACTION_TYPES:
        return False, f"Unknown transaction_type: {txn_type}", None

    # ── Timestamp parsing ─────────────────────────────────────────
    try:
        ts = datetime.fromisoformat(row["transaction_ts"])
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return False, f"Unparseable timestamp: {row.get('transaction_ts')}", None

    # ── Status normalisation ───────────────────────────────────────
    status = str(row.get("status", "COMPLETED")).upper()
    if status not in VALID_STATUSES:
        status = "COMPLETED"   # graceful fallback

    cleaned = {
        "transaction_id":   row["transaction_id"],
        "account_id":       row["account_id"],
        "user_id":          row["user_id"],
        "transaction_type": txn_type,
        "amount":           round(amount, 2),
        "currency":         str(row.get("currency", "EUR"))[:8],
        "merchant_name":    str(row.get("merchant_name", ""))[:128] or None,
        "merchant_category":str(row.get("merchant_category", ""))[:64] or None,
        "transaction_ts":   ts,
        "source_ip":        str(row.get("source_ip", ""))[:45] or None,
        "device_type":      str(row.get("device_type", ""))[:32] or None,
        "status":           status,
    }
    return True, None, cleaned


def fetch_bronze_records(conn) -> list:
    """Read all bronze records not yet present in silver."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT b.*
            FROM bronze.raw_transactions b
            LEFT JOIN silver.transactions s
                   ON b.transaction_id = s.transaction_id
            WHERE s.transaction_id IS NULL
            ORDER BY b.ingested_at ASC;
        """)
        cols = [desc[0] for desc in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def run(run_id: str = None) -> dict:
    if run_id is None:
        run_id = str(uuid.uuid4())

    print("\n── STAGE 2: SILVER TRANSFORMATION ─────────────")
    started_at = datetime.now(timezone.utc)
    conn = get_connection()

    rows_written  = 0
    rows_rejected = 0
    fraud_flags   = 0

    try:
        records = fetch_bronze_records(conn)
        rows_read = len(records)
        print(f"  ✔ Records to process: {rows_read}")

        if rows_read == 0:
            completed_at = datetime.now(timezone.utc)
            log_to_audit(conn, run_id, "SKIPPED", started_at=started_at,
                         completed_at=completed_at)
            print("  ℹ No new bronze records — silver is up to date.")
            return {"status": "SKIPPED", "rows_read": 0, "run_id": run_id}

        # ── Validation pass ───────────────────────────────────────
        valid_rows   = []
        invalid_rows = []
        for record in records:
            ok, reason, cleaned = validate_record(record)
            if ok:
                valid_rows.append(cleaned)
            else:
                invalid_rows.append((record.get("transaction_id"), record.get("id"), reason))

        # ── Fraud detection pass ──────────────────────────────────
        fraud_flag_map = apply_fraud_rules(valid_rows)
        fraud_flags = len(fraud_flag_map)
        print(f"  ✔ Valid: {len(valid_rows)} | Rejected: {len(invalid_rows)} | "
              f"Fraud flags: {fraud_flags}")

        with conn.cursor() as cur:
            # Write valid records to silver.transactions
            for row in valid_rows:
                is_fraud  = row["transaction_id"] in fraud_flag_map
                fraud_why = fraud_flag_map.get(row["transaction_id"])
                try:
                    cur.execute("""
                        INSERT INTO silver.transactions
                            (transaction_id, account_id, user_id, transaction_type,
                             amount, currency, merchant_name, merchant_category,
                             transaction_ts, source_ip, device_type, status,
                             is_fraud_flagged, fraud_reason)
                        VALUES
                            (%(transaction_id)s, %(account_id)s, %(user_id)s,
                             %(transaction_type)s, %(amount)s, %(currency)s,
                             %(merchant_name)s, %(merchant_category)s,
                             %(transaction_ts)s, %(source_ip)s, %(device_type)s,
                             %(status)s, %(is_fraud_flagged)s, %(fraud_reason)s)
                        ON CONFLICT (transaction_id) DO NOTHING
                    """, {**row, "is_fraud_flagged": is_fraud, "fraud_reason": fraud_why})
                    rows_written += 1
                except Exception as e:
                    conn.rollback()
                    invalid_rows.append((row["transaction_id"], None, str(e)))

            # Write rejections
            for (tid, raw_id, reason) in invalid_rows:
                cur.execute("""
                    INSERT INTO silver.rejected_records
                        (transaction_id, raw_id, rejection_reason)
                    VALUES (%s, %s, %s)
                """, (tid, raw_id, reason))
                rows_rejected += 1

        conn.commit()
        completed_at = datetime.now(timezone.utc)
        log_to_audit(conn, run_id, "SUCCESS",
                     rows_read=rows_read, rows_written=rows_written,
                     rows_rejected=rows_rejected, fraud_flags=fraud_flags,
                     started_at=started_at, completed_at=completed_at)
        print(f"  ✔ Silver stage complete in "
              f"{(completed_at - started_at).total_seconds():.3f}s")

        return {"status": "SUCCESS", "rows_read": rows_read,
                "rows_written": rows_written, "rows_rejected": rows_rejected,
                "fraud_flags": fraud_flags, "run_id": run_id}

    except Exception as e:
        completed_at = datetime.now(timezone.utc)
        log_to_audit(conn, run_id, "FAILED", error_msg=str(e),
                     started_at=started_at, completed_at=completed_at)
        print(f"  ✘ Silver stage FAILED: {e}")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    run()
