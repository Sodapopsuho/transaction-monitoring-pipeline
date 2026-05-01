"""
run_pipeline.py
---------------
Main orchestrator for the Transaction Monitoring Data Pipeline.

Thesis reference: §3.3 (Methodology Phase 3 & 4), §5.1 (Pipeline Flow).

Execution order:
  Step 1 — Data Generation  (optional flag: --generate)
  Step 2 — Bronze Ingestion
  Step 3 — Silver Transformation + Fraud Detection
  Step 4 — Gold Aggregation

Every stage logs its result to audit.pipeline_logs.
A single run_id ties all stage logs together for traceability.

Usage:
  python run_pipeline.py            # ETL only (data already in bronze)
  python run_pipeline.py --generate # Generate data first, then run ETL
  python run_pipeline.py --reset    # Wipe all data and regenerate (dev only)
"""

import sys
import os
import uuid
import argparse
from datetime import datetime

# ── Path fix so sub-modules resolve correctly ─────────────────────────────────
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from etl_pipeline.bronze_ingestion      import run as bronze_run
from etl_pipeline.silver_transformation import run as silver_run
from etl_pipeline.gold_aggregation      import run as gold_run
from data_generator.generate_transactions import run as generate_run
from config.config import get_connection


BANNER = """
╔══════════════════════════════════════════════════════════╗
║   Transaction Monitoring Data Pipeline                   ║
║   Medallion Architecture: Bronze → Silver → Gold         ║
║   BSc Computer Science | University of Nyíregyháza       ║
║   Author: Mohd Salman Gazi                               ║
╚══════════════════════════════════════════════════════════╝
"""


def reset_all_data(conn):
    """
    Development utility: wipe all pipeline data for a clean re-run.
    WARNING — only use during development/testing.
    """
    print("\n⚠  Resetting all pipeline data ...")
    with conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE gold.user_risk_profile    CASCADE;")
        cur.execute("TRUNCATE TABLE gold.fraud_summary        CASCADE;")
        cur.execute("TRUNCATE TABLE gold.daily_account_summary CASCADE;")
        cur.execute("TRUNCATE TABLE silver.rejected_records   CASCADE;")
        cur.execute("TRUNCATE TABLE silver.transactions       CASCADE;")
        cur.execute("TRUNCATE TABLE silver.accounts           CASCADE;")
        cur.execute("TRUNCATE TABLE silver.users              CASCADE;")
        cur.execute("TRUNCATE TABLE bronze.raw_transactions   CASCADE;")
        cur.execute("TRUNCATE TABLE audit.pipeline_logs       CASCADE;")
    conn.commit()
    print("  ✔ All tables wiped.\n")


def print_summary(run_id: str, results: list, start_time: datetime):
    elapsed = (datetime.now() - start_time).total_seconds()
    print("\n══════════════════════════════════════════════════════════")
    print("  PIPELINE SUMMARY")
    print("══════════════════════════════════════════════════════════")
    print(f"  Run ID   : {run_id}")
    print(f"  Duration : {elapsed:.3f}s")
    print()
    for stage, result in results:
        status = result.get("status", "UNKNOWN")
        icon   = "✅" if status in ("SUCCESS", "SKIPPED") else "❌"
        print(f"  {icon} {stage:<30} [{status}]")
        for k, v in result.items():
            if k not in ("status", "run_id"):
                print(f"       {k}: {v}")
    print("══════════════════════════════════════════════════════════\n")


def main():
    print(BANNER)

    parser = argparse.ArgumentParser(description="Banking Pipeline Orchestrator")
    parser.add_argument("--generate", action="store_true",
                        help="Generate synthetic data before running ETL")
    parser.add_argument("--reset", action="store_true",
                        help="Wipe all data before running (dev only)")
    args = parser.parse_args()

    run_id     = str(uuid.uuid4())
    start_time = datetime.now()
    results    = []

    print(f"  Starting pipeline run: {run_id}")
    print(f"  Started at           : {start_time.strftime('%Y-%m-%d %H:%M:%S')}")

    # ── Optional reset ─────────────────────────────────────────────
    if args.reset:
        conn = get_connection()
        reset_all_data(conn)
        conn.close()
        args.generate = True   # always regenerate after reset

    # ── Step 0: Data generation (optional) ────────────────────────
    if args.generate:
        print("\n[STEP 0] Generating synthetic banking data ...")
        generate_run()
        results.append(("Data Generation", {"status": "SUCCESS"}))

    # ── Step 1: Bronze ingestion ───────────────────────────────────
    print("\n[STEP 1] Bronze Ingestion ...")
    result = bronze_run(run_id=run_id)
    results.append(("Bronze Ingestion", result))
    if result["status"] == "FAILED":
        print("\n❌ Pipeline aborted at Bronze stage.")
        sys.exit(1)

    # ── Step 2: Silver transformation + fraud detection ────────────
    print("\n[STEP 2] Silver Transformation + Fraud Detection ...")
    result = silver_run(run_id=run_id)
    results.append(("Silver Transformation + Fraud Detection", result))
    if result["status"] == "FAILED":
        print("\n❌ Pipeline aborted at Silver stage.")
        sys.exit(1)

    # ── Step 3: Gold aggregation ───────────────────────────────────
    print("\n[STEP 3] Gold Aggregation ...")
    result = gold_run(run_id=run_id)
    results.append(("Gold Aggregation", result))

    print_summary(run_id, results, start_time)
    print("  ✅ Pipeline completed successfully.")
    print("  ▶  Run: streamlit run dashboard/app.py\n")


if __name__ == "__main__":
    main()
