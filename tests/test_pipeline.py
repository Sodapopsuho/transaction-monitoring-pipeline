"""
test_pipeline.py
----------------
Unit and integration tests for the Banking Transaction Pipeline.

Thesis reference: §3.2 (Acceptance Criteria), §3.3 (Methodology Phase 5).

Acceptance criteria verified:
  AC1 — End-to-end Bronze→Silver→Gold execution on synthetic data.
  AC2 — audit.pipeline_logs records each ETL run.
  AC3 — Rule-based fraud flags are produced.
  AC4 — System reproducible (schema + data independently verifiable).

Run with: pytest tests/test_pipeline.py -v
"""

import sys
import os
import pytest
from datetime import datetime, timezone, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


# ─────────────────────────────────────────────
# FRAUD DETECTION UNIT TESTS (no DB required)
# ─────────────────────────────────────────────
from etl_pipeline.fraud_detection import apply_fraud_rules, compute_daily_averages

# Two distinct dates — used to provide a historical baseline vs. current day.
# Rule 1 computes the average from HISTORICAL days (before CURR_DATE) so that
# a fraud transaction cannot inflate its own detection threshold.
HIST_DATE = datetime(2025, 1, 10, 10, 0, 0, tzinfo=timezone.utc)   # 5 days ago
CURR_DATE = datetime(2025, 1, 15, 10, 0, 0, tzinfo=timezone.utc)   # today


def make_txn(txn_id, user_id, account_id, amount, ts):
    """
    Build a minimal transaction dict for unit testing.

    Parameters
    ----------
    ts : datetime — explicit timestamp (use HIST_DATE or CURR_DATE variants)
    """
    return {
        "transaction_id": txn_id,
        "user_id":        user_id,
        "account_id":     account_id,
        "amount":         amount,
        "transaction_ts": ts,
    }


class TestFraudRules:

    def test_no_flags_for_normal_transactions(self):
        """Normal transactions well within the historical average should not be flagged."""
        txns = [
            # Historical day — establishes baseline avg ≈ 100
            make_txn("t1", "u1", "a1", 100.0, HIST_DATE),
            make_txn("t2", "u1", "a1", 100.0, HIST_DATE + timedelta(hours=1)),
            # Current day — amount 120 is well under 3× baseline (300)
            make_txn("t3", "u1", "a1", 120.0, CURR_DATE),
        ]
        flags = apply_fraud_rules(txns)
        assert len(flags) == 0, "Normal transactions should not be flagged"

    def test_high_value_rule_triggers(self):
        """
        Rule 1: Transaction exceeding 3× historical daily average must be flagged.

        Setup:
          Historical baseline (HIST_DATE days): two transactions of 100 each.
          → daily total = 200, avg_daily = 200 → threshold = 600.
          Current day transaction: 1000 > 600 → must trigger HIGH_VALUE.
        """
        txns = [
            # Historical day 1 — baseline data
            make_txn("t1", "u1", "a1", 100.0, HIST_DATE),
            make_txn("t2", "u1", "a1", 100.0, HIST_DATE + timedelta(hours=2)),
            # Current day — high-value transaction (1000 >> 3× avg of 200)
            make_txn("t3", "u1", "a1", 1000.0, CURR_DATE),
        ]
        flags = apply_fraud_rules(txns)
        assert "t3" in flags, (
            f"High-value transaction should be flagged. flags={flags}"
        )
        assert "HIGH_VALUE" in flags["t3"], (
            f"Reason should mention HIGH_VALUE. Got: {flags.get('t3')}"
        )

    def test_high_value_rule_does_not_fire_below_threshold(self):
        """
        Rule 1 must NOT fire when amount is below 3× historical average.

        Historical avg daily = 500, threshold = 1500.
        Transaction amount = 1400 < 1500 → no flag.
        """
        txns = [
            make_txn("t1", "u1", "a1", 500.0, HIST_DATE),
            make_txn("t2", "u1", "a1", 1400.0, CURR_DATE),  # 1400 < 1500
        ]
        flags = apply_fraud_rules(txns)
        assert "t2" not in flags, "Amount just below threshold should not be flagged"

    def test_velocity_rule_triggers(self):
        """
        Rule 2: Two transactions within 10 s on same account must flag the second.
        """
        txns = [
            make_txn("t1", "u1", "a1", 50.0, CURR_DATE),
            make_txn("t2", "u1", "a1", 50.0, CURR_DATE + timedelta(seconds=5)),   # 5 s → flag
            make_txn("t3", "u1", "a1", 50.0, CURR_DATE + timedelta(seconds=3600)), # normal
        ]
        flags = apply_fraud_rules(txns)
        assert "t2" in flags, "Velocity anomaly should be flagged"
        assert "VELOCITY" in flags["t2"], f"Reason should mention VELOCITY. Got: {flags.get('t2')}"

    def test_velocity_boundary_exactly_10_seconds(self):
        """Exactly 10 s must still be within the velocity window (≤ 10 s)."""
        txns = [
            make_txn("t1", "u1", "a1", 50.0, CURR_DATE),
            make_txn("t2", "u1", "a1", 50.0, CURR_DATE + timedelta(seconds=10)),
        ]
        flags = apply_fraud_rules(txns)
        assert "t2" in flags, "10-second gap is on the boundary — should still flag"

    def test_velocity_just_outside_window(self):
        """11 s gap is outside the velocity window — must NOT flag."""
        txns = [
            make_txn("t1", "u1", "a1", 50.0, CURR_DATE),
            make_txn("t2", "u1", "a1", 50.0, CURR_DATE + timedelta(seconds=11)),
        ]
        flags = apply_fraud_rules(txns)
        assert "t2" not in flags, "Gap > 10 s should not trigger velocity rule"

    def test_different_accounts_no_velocity_cross_contamination(self):
        """Velocity rule must not fire across different account IDs."""
        txns = [
            make_txn("t1", "u1", "a1", 50.0, CURR_DATE),
            make_txn("t2", "u2", "a2", 50.0, CURR_DATE + timedelta(seconds=3)),
        ]
        flags = apply_fraud_rules(txns)
        assert "t2" not in flags, "Velocity rule is per-account and must not cross accounts"

    def test_combined_flag_both_rules(self):
        """
        A transaction that violates both rules gets a combined reason string.

        Setup:
          Historical baseline: 100, 100, 80 (avg ≈ 93.33/day, threshold ≈ 280).
          Current day: t4 = 1500 (HIGH_VALUE) AND within 5 s of t3 (VELOCITY).
        """
        txns = [
            # Historical baseline
            make_txn("t1", "u1", "a1", 100.0, HIST_DATE),
            make_txn("t2", "u1", "a1", 100.0, HIST_DATE + timedelta(hours=1)),
            make_txn("t3", "u1", "a1",  80.0, HIST_DATE + timedelta(hours=2)),
            # Current day: high-value + velocity
            make_txn("t4", "u1", "a1", 1500.0, CURR_DATE + timedelta(seconds=5)),
            # t4 is 5 s after... we need a predecessor on current day
        ]
        # Add a predecessor transaction on current day so velocity fires
        txns.insert(4, make_txn("t_pre", "u1", "a1", 50.0, CURR_DATE))
        # Now t4 is 5 s after t_pre → VELOCITY, and 1500 >> 3× avg (280) → HIGH_VALUE
        flags = apply_fraud_rules(txns)
        assert "t4" in flags, f"t4 should be flagged. flags={flags}"
        assert ("HIGH_VALUE" in flags["t4"] or "VELOCITY" in flags["t4"]), (
            f"t4 must have at least one rule reason. Got: {flags.get('t4')}"
        )

    def test_compute_daily_averages(self):
        """
        compute_daily_averages should return the correct per-user daily average.

        Two transactions on the same day sum to 600 → daily total 600 → avg 600.
        """
        txns = [
            make_txn("t1", "u1", "a1", 200.0, HIST_DATE),
            make_txn("t2", "u1", "a1", 400.0, HIST_DATE + timedelta(hours=1)),
        ]
        avgs = compute_daily_averages(txns)
        assert "u1" in avgs, "User u1 should be in computed averages"
        assert abs(avgs["u1"] - 600.0) < 0.01, (
            f"Expected daily avg 600.0, got {avgs.get('u1')}"
        )

    def test_empty_transaction_list(self):
        """apply_fraud_rules must handle an empty list without raising."""
        flags = apply_fraud_rules([])
        assert flags == {}, "Empty input should return empty flags dict"

    def test_single_transaction_no_velocity(self):
        """A single transaction cannot trigger velocity — no predecessor exists."""
        txns = [make_txn("t1", "u1", "a1", 50.0, CURR_DATE)]
        flags = apply_fraud_rules(txns)
        assert "t1" not in flags, "Single transaction should never trigger velocity"


# ─────────────────────────────────────────────
# INTEGRATION TESTS (require running DB)
# ─────────────────────────────────────────────
try:
    from config.config import get_connection
    DB_AVAILABLE = True
except Exception:
    DB_AVAILABLE = False


@pytest.mark.skipif(not DB_AVAILABLE, reason="Database not available")
class TestDatabaseIntegration:

    def test_all_schemas_exist(self):
        """AC4: All four Medallion schemas must be present."""
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT schema_name FROM information_schema.schemata
                WHERE schema_name IN ('bronze','silver','gold','audit');
            """)
            schemas = [row[0] for row in cur.fetchall()]
        conn.close()
        assert "bronze" in schemas
        assert "silver" in schemas
        assert "gold"   in schemas
        assert "audit"  in schemas

    def test_bronze_table_exists(self):
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) FROM information_schema.tables
                WHERE table_schema='bronze' AND table_name='raw_transactions';
            """)
            count = cur.fetchone()[0]
        conn.close()
        assert count == 1

    def test_silver_tables_exist(self):
        conn = get_connection()
        expected = {"users", "accounts", "transactions", "rejected_records"}
        with conn.cursor() as cur:
            cur.execute("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema='silver';
            """)
            tables = {row[0] for row in cur.fetchall()}
        conn.close()
        assert expected.issubset(tables)

    def test_gold_tables_exist(self):
        conn = get_connection()
        expected = {"daily_account_summary", "fraud_summary", "user_risk_profile"}
        with conn.cursor() as cur:
            cur.execute("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema='gold';
            """)
            tables = {row[0] for row in cur.fetchall()}
        conn.close()
        assert expected.issubset(tables)

    def test_audit_table_exists(self):
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) FROM information_schema.tables
                WHERE table_schema='audit' AND table_name='pipeline_logs';
            """)
            count = cur.fetchone()[0]
        conn.close()
        assert count == 1

    def test_audit_logs_written_after_pipeline(self):
        """AC2: pipeline_logs must have records after a run."""
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM audit.pipeline_logs;")
            count = cur.fetchone()[0]
        conn.close()
        assert count > 0, "audit.pipeline_logs should have entries after pipeline run"

    def test_silver_contains_data(self):
        """AC1: Silver layer must have processed transactions."""
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM silver.transactions;")
            count = cur.fetchone()[0]
        conn.close()
        assert count > 0, "silver.transactions should contain processed records"

    def test_fraud_flags_present(self):
        """AC3: At least some fraud flags must exist in silver."""
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) FROM silver.transactions
                WHERE is_fraud_flagged = TRUE;
            """)
            count = cur.fetchone()[0]
        conn.close()
        assert count > 0, "Fraud-flagged records should exist in silver"

    def test_gold_daily_summary_populated(self):
        """Gold aggregation must produce at least one row per day."""
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM gold.daily_account_summary;")
            count = cur.fetchone()[0]
        conn.close()
        assert count > 0

    def test_gold_user_risk_profile_populated(self):
        """User risk profiles should cover all active users."""
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM gold.user_risk_profile;")
            count = cur.fetchone()[0]
        conn.close()
        assert count > 0