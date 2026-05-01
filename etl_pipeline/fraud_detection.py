"""
fraud_detection.py
------------------
Deterministic, rule-based fraud detection engine.

Thesis reference: §2.6 (Fraud Detection: Rules vs ML), §5.2 (Deterministic Logic).

Regulatory justification:
  European regulations MiFID II and GDPR Article 22 require explainability
  in automated financial decision-making. Deterministic rules satisfy the
  "right to explanation" without the opacity of machine-learning models.

Rules implemented:
──────────────────────────────────────────────────────────────────
  RULE 1 — HIGH-VALUE DEVIATION
    Condition : transaction.amount > 3 × user's historical daily average
    Baseline  : Computed from all days in the batch EXCLUDING the current
                transaction's own date (historical-only baseline).
                Falls back to full-batch average when only one day exists.
    Rationale : Sudden large transactions are a primary fraud indicator.
    Flag reason: "HIGH_VALUE: amount {x} exceeds 3x daily avg {avg}"

  RULE 2 — VELOCITY ANOMALY
    Condition : >1 transaction from the same account within 10 seconds
    Rationale : Rapid repeated transactions suggest automated card skimming.
    Flag reason: "VELOCITY: {n}s since last transaction on account {id}"
──────────────────────────────────────────────────────────────────

Returns a dict of {transaction_id: fraud_reason_string}.
"""

from datetime import datetime, timezone
from collections import defaultdict


def compute_daily_averages(transactions: list) -> dict:
    """
    Calculate average daily spending per user over the full dataset.

    Groups transaction amounts by (user_id, date), sums each day,
    then averages the daily totals per user.

    Returns: {user_id: avg_daily_amount}
    """
    daily = defaultdict(list)
    for txn in transactions:
        date_key = (txn["user_id"], txn["transaction_ts"].date())
        daily[date_key].append(float(txn["amount"]))

    user_daily_totals = defaultdict(list)
    for (user_id, _), amounts in daily.items():
        user_daily_totals[user_id].append(sum(amounts))

    return {
        uid: sum(totals) / len(totals)
        for uid, totals in user_daily_totals.items()
    }


def compute_historical_averages(transactions: list, current_date) -> dict:
    """
    Calculate average daily spending per user using HISTORICAL days only.

    Excludes transactions on `current_date` from the baseline calculation
    so that a high-value fraud transaction cannot inflate its own threshold.

    This mirrors real-world fraud detection practice: the baseline is always
    derived from past behaviour, never the current day's transactions.

    Falls back to full-batch average when all transactions share the same
    date (i.e. no historical days exist in the batch).

    Parameters
    ----------
    transactions : list of transaction dicts
    current_date : datetime.date — the most recent date in the batch

    Returns: {user_id: avg_daily_amount}
    """
    historical = [
        t for t in transactions
        if t["transaction_ts"].date() != current_date
    ]

    if historical:
        return compute_daily_averages(historical)
    else:
        # Single-day batch: fall back to full average as before
        return compute_daily_averages(transactions)


def apply_fraud_rules(transactions: list) -> dict:
    """
    Apply all fraud detection rules to a list of transaction dicts.

    Parameters
    ----------
    transactions : list of dict
        Each dict must contain: transaction_id, user_id, account_id,
        amount (Decimal/float), transaction_ts (datetime).

    Returns
    -------
    dict : {transaction_id: fraud_reason_string}
        Only flagged transactions are included.
    """
    if not transactions:
        return {}

    flags = {}

    # ── Determine current date (most recent in batch) ──────────────
    current_date = max(t["transaction_ts"].date() for t in transactions)

    # ── Pre-compute historical baseline for Rule 1 ─────────────────
    # Uses days prior to current_date so the fraud transaction cannot
    # raise its own detection threshold (thesis §5.2).
    daily_avg = compute_historical_averages(transactions, current_date)

    # ── Sort transactions by account and timestamp for Rule 2 ──────
    by_account = {}
    for txn in transactions:
        aid = txn["account_id"]
        by_account.setdefault(aid, []).append(txn)
    for aid in by_account:
        by_account[aid].sort(key=lambda t: t["transaction_ts"])

    # ── RULE 1: High-value deviation ───────────────────────────────
    for txn in transactions:
        uid = txn["user_id"]
        amt = float(txn["amount"])
        avg = daily_avg.get(uid, 0)

        if avg > 0 and amt > 3 * avg:
            flags[txn["transaction_id"]] = (
                f"HIGH_VALUE: amount {amt:.2f} exceeds 3× daily avg {avg:.2f}"
            )

    # ── RULE 2: Velocity anomaly ────────────────────────────────────
    for aid, txn_list in by_account.items():
        for i in range(1, len(txn_list)):
            curr = txn_list[i]
            prev = txn_list[i - 1]

            # Ensure both are timezone-aware datetimes
            t_curr = curr["transaction_ts"]
            t_prev = prev["transaction_ts"]
            if t_curr.tzinfo is None:
                t_curr = t_curr.replace(tzinfo=timezone.utc)
            if t_prev.tzinfo is None:
                t_prev = t_prev.replace(tzinfo=timezone.utc)

            delta_seconds = (t_curr - t_prev).total_seconds()

            if 0 < delta_seconds <= 10:
                reason = (
                    f"VELOCITY: {delta_seconds:.1f}s since last txn "
                    f"on account {aid[:8]}..."
                )
                # Combine with HIGH_VALUE flag if both apply
                if curr["transaction_id"] in flags:
                    flags[curr["transaction_id"]] += " | " + reason
                else:
                    flags[curr["transaction_id"]] = reason

    return flags