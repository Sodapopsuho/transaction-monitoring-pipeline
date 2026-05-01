"""
gold_aggregation.py
-------------------
Stage 3 of the Medallion Pipeline: Silver → Gold.

Thesis reference: §2.4 (Medallion Architecture — Gold Layer), §5.1.

Responsibilities:
  1. Aggregate silver.transactions into business-ready Gold tables.
  2. Rebuild gold tables on every run (TRUNCATE + INSERT pattern).
     This is safe because gold is always derivable from silver.
  3. Log execution to audit.pipeline_logs.

Gold tables produced:
  gold.daily_account_summary   — per-account daily KPIs
  gold.fraud_summary           — daily fraud statistics
  gold.user_risk_profile       — rolling user risk scores
"""

import sys
import os
import uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.config import get_connection


def log_to_audit(conn, run_id, status, rows_written=0, error_msg=None,
                 started_at=None, completed_at=None):
    duration = None
    if started_at and completed_at:
        duration = (completed_at - started_at).total_seconds()
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO audit.pipeline_logs
                (run_id, pipeline_stage, status, rows_read, rows_written,
                 error_message, started_at, completed_at, duration_seconds)
            VALUES (%s,'GOLD',%s,0,%s,%s,%s,%s,%s)
        """, (run_id, status, rows_written, error_msg,
              started_at, completed_at, duration))
    conn.commit()


def build_daily_account_summary(cur) -> int:
    """
    Aggregates transactions per (date, account) into gold.daily_account_summary.
    Returns the number of rows inserted.
    """
    cur.execute("TRUNCATE TABLE gold.daily_account_summary RESTART IDENTITY;")
    cur.execute("""
        INSERT INTO gold.daily_account_summary
            (summary_date, account_id, user_id,
             total_transactions, total_amount, avg_amount, max_amount,
             fraud_flagged_count, unique_merchants)
        SELECT
            DATE(transaction_ts)        AS summary_date,
            account_id,
            user_id,
            COUNT(*)                    AS total_transactions,
            ROUND(SUM(amount), 2)       AS total_amount,
            ROUND(AVG(amount), 2)       AS avg_amount,
            ROUND(MAX(amount), 2)       AS max_amount,
            SUM(CASE WHEN is_fraud_flagged THEN 1 ELSE 0 END) AS fraud_flagged_count,
            COUNT(DISTINCT merchant_name) AS unique_merchants
        FROM silver.transactions
        GROUP BY DATE(transaction_ts), account_id, user_id
        ON CONFLICT (summary_date, account_id) DO UPDATE
            SET total_transactions  = EXCLUDED.total_transactions,
                total_amount        = EXCLUDED.total_amount,
                avg_amount          = EXCLUDED.avg_amount,
                max_amount          = EXCLUDED.max_amount,
                fraud_flagged_count = EXCLUDED.fraud_flagged_count,
                unique_merchants    = EXCLUDED.unique_merchants,
                aggregated_at       = NOW();
    """)
    cur.execute("SELECT COUNT(*) FROM gold.daily_account_summary;")
    return cur.fetchone()[0]


def build_fraud_summary(cur) -> int:
    """
    Builds daily fraud statistics into gold.fraud_summary.
    """
    cur.execute("TRUNCATE TABLE gold.fraud_summary RESTART IDENTITY;")
    cur.execute("""
        INSERT INTO gold.fraud_summary
            (summary_date, total_transactions, fraud_flagged_count,
             fraud_rate_pct, high_value_flags, velocity_flags)
        SELECT
            DATE(transaction_ts)                        AS summary_date,
            COUNT(*)                                    AS total_transactions,
            SUM(CASE WHEN is_fraud_flagged THEN 1 ELSE 0 END) AS fraud_flagged_count,
            ROUND(
                100.0 * SUM(CASE WHEN is_fraud_flagged THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0),
                4
            )                                           AS fraud_rate_pct,
            SUM(CASE WHEN fraud_reason ILIKE '%HIGH_VALUE%' THEN 1 ELSE 0 END) AS high_value_flags,
            SUM(CASE WHEN fraud_reason ILIKE '%VELOCITY%'   THEN 1 ELSE 0 END) AS velocity_flags
        FROM silver.transactions
        GROUP BY DATE(transaction_ts)
        ON CONFLICT (summary_date) DO UPDATE
            SET total_transactions  = EXCLUDED.total_transactions,
                fraud_flagged_count = EXCLUDED.fraud_flagged_count,
                fraud_rate_pct      = EXCLUDED.fraud_rate_pct,
                high_value_flags    = EXCLUDED.high_value_flags,
                velocity_flags      = EXCLUDED.velocity_flags,
                aggregated_at       = NOW();
    """)
    cur.execute("SELECT COUNT(*) FROM gold.fraud_summary;")
    return cur.fetchone()[0]


def build_user_risk_profile(cur) -> int:
    """
    Calculates a risk score for each user based on fraud flag frequency.

    Risk scoring formula (deterministic, explainable — thesis §5.2):
      risk_score = (fraud_flag_count / total_transactions) * 100
      Labels:
        LOW    : risk_score < 5
        MEDIUM : 5 ≤ risk_score < 20
        HIGH   : risk_score ≥ 20
    """
    cur.execute("TRUNCATE TABLE gold.user_risk_profile RESTART IDENTITY;")
    cur.execute("""
        INSERT INTO gold.user_risk_profile
            (user_id, full_name, total_transactions, total_amount,
             fraud_flag_count, risk_score, risk_label)
        SELECT
            t.user_id,
            u.full_name,
            COUNT(*)                                      AS total_transactions,
            ROUND(SUM(t.amount), 2)                       AS total_amount,
            SUM(CASE WHEN t.is_fraud_flagged THEN 1 ELSE 0 END) AS fraud_flag_count,
            ROUND(
                100.0 * SUM(CASE WHEN t.is_fraud_flagged THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0),
                2
            )                                             AS risk_score,
            CASE
                WHEN 100.0 * SUM(CASE WHEN t.is_fraud_flagged THEN 1 ELSE 0 END)
                     / NULLIF(COUNT(*), 0) >= 20 THEN 'HIGH'
                WHEN 100.0 * SUM(CASE WHEN t.is_fraud_flagged THEN 1 ELSE 0 END)
                     / NULLIF(COUNT(*), 0) >= 5  THEN 'MEDIUM'
                ELSE 'LOW'
            END                                           AS risk_label
        FROM silver.transactions t
        JOIN silver.users u ON t.user_id = u.user_id
        GROUP BY t.user_id, u.full_name
        ON CONFLICT (user_id) DO UPDATE
            SET total_transactions = EXCLUDED.total_transactions,
                total_amount       = EXCLUDED.total_amount,
                fraud_flag_count   = EXCLUDED.fraud_flag_count,
                risk_score         = EXCLUDED.risk_score,
                risk_label         = EXCLUDED.risk_label,
                last_updated       = NOW();
    """)
    cur.execute("SELECT COUNT(*) FROM gold.user_risk_profile;")
    return cur.fetchone()[0]


def run(run_id: str = None) -> dict:
    if run_id is None:
        run_id = str(uuid.uuid4())

    print("\n── STAGE 3: GOLD AGGREGATION ───────────────────")
    started_at = datetime.now(timezone.utc)
    conn = get_connection()
    total_rows = 0

    try:
        with conn.cursor() as cur:
            n1 = build_daily_account_summary(cur)
            print(f"  ✔ gold.daily_account_summary : {n1} rows")

            n2 = build_fraud_summary(cur)
            print(f"  ✔ gold.fraud_summary         : {n2} rows")

            n3 = build_user_risk_profile(cur)
            print(f"  ✔ gold.user_risk_profile     : {n3} rows")

            total_rows = n1 + n2 + n3

        conn.commit()
        completed_at = datetime.now(timezone.utc)
        log_to_audit(conn, run_id, "SUCCESS",
                     rows_written=total_rows,
                     started_at=started_at, completed_at=completed_at)
        print(f"  ✔ Gold stage complete in "
              f"{(completed_at - started_at).total_seconds():.3f}s")

        return {"status": "SUCCESS", "rows_written": total_rows, "run_id": run_id}

    except Exception as e:
        completed_at = datetime.now(timezone.utc)
        log_to_audit(conn, run_id, "FAILED", error_msg=str(e),
                     started_at=started_at, completed_at=completed_at)
        print(f"  ✘ Gold stage FAILED: {e}")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    run()
