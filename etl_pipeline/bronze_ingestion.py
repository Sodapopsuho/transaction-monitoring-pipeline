"""
bronze_ingestion.py
-------------------
Stage 1 of the Medallion Pipeline: Bronze Layer.

Simulates Change Data Capture (CDC) by polling bronze.raw_transactions
for unprocessed records and verifying their presence.

In production this stage would be replaced by:
  Apache Kafka + Debezium → streaming CDC from core banking system.

Thesis reference: §2.5 (CDC), §5.1 (Pipeline Flow), §3.3 (Methodology Phase 3).

Responsibilities:
  - Validate that raw records have arrived in the bronze schema.
  - Report ingestion statistics.
  - Log the run to audit.pipeline_logs.
  - Does NOT modify or delete bronze records (immutability guarantee).
"""

import sys
import os
import uuid
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.config import get_connection


def log_to_audit(conn, run_id: str, status: str,
                 rows_read: int = 0, error_msg: str = None,
                 started_at=None, completed_at=None):
    duration = None
    if started_at and completed_at:
        duration = (completed_at - started_at).total_seconds()

    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO audit.pipeline_logs
                (run_id, pipeline_stage, status, rows_read, rows_written,
                 rows_rejected, error_message, started_at, completed_at, duration_seconds)
            VALUES (%s, 'BRONZE', %s, %s, %s, 0, %s, %s, %s, %s)
        """, (run_id, status, rows_read, rows_read, error_msg,
              started_at, completed_at, duration))
    conn.commit()


def run(run_id: str = None) -> dict:
    """
    Execute the bronze ingestion stage.
    Returns a result dict consumed by the orchestrator.
    """
    if run_id is None:
        run_id = str(uuid.uuid4())

    print("\n── STAGE 1: BRONZE INGESTION ──────────────────")
    started_at = datetime.now(timezone.utc)
    conn = get_connection()

    try:
        with conn.cursor() as cur:
            # Count all raw records (CDC simulation: we acknowledge the full table)
            cur.execute("SELECT COUNT(*) FROM bronze.raw_transactions;")
            total_raw = cur.fetchone()[0]

            # Count records ingested in the last run window (last 24 h)
            cur.execute("""
                SELECT COUNT(*)
                FROM bronze.raw_transactions
                WHERE ingested_at >= NOW() - INTERVAL '24 hours';
            """)
            recent = cur.fetchone()[0]

        completed_at = datetime.now(timezone.utc)
        log_to_audit(conn, run_id, "SUCCESS",
                     rows_read=total_raw,
                     started_at=started_at, completed_at=completed_at)

        print(f"  ✔ Total records in bronze : {total_raw}")
        print(f"  ✔ Records ingested (24 h) : {recent}")
        print(f"  ✔ Bronze stage duration   : "
              f"{(completed_at - started_at).total_seconds():.3f}s")

        return {"status": "SUCCESS", "rows_read": total_raw, "run_id": run_id}

    except Exception as e:
        completed_at = datetime.now(timezone.utc)
        log_to_audit(conn, run_id, "FAILED",
                     error_msg=str(e),
                     started_at=started_at, completed_at=completed_at)
        print(f"  ✘ Bronze stage FAILED: {e}")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    run()
