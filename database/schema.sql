-- =============================================================================
-- schema.sql
-- Transaction Monitoring Data Pipeline — Medallion Architecture
-- University of Nyíregyháza | BSc Computer Science | Mohd Salman Gazi
-- =============================================================================
-- Schemas:
--   bronze  → Raw, immutable transaction landing zone
--   silver  → Cleaned, validated, enriched records
--   gold    → Aggregated, business-ready datasets
--   audit   → Pipeline execution logs (full traceability)
-- =============================================================================

-- ─────────────────────────────────────────────
-- 0. SCHEMA CREATION
-- ─────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS audit;

-- ─────────────────────────────────────────────
-- 1. BRONZE LAYER — Raw landing zone
--    Records are inserted exactly as received.
--    No transformation, no rejection.
--    Preserves full data provenance for audit.
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS bronze.raw_transactions (
    id                  SERIAL          PRIMARY KEY,
    transaction_id      VARCHAR(64)     NOT NULL,
    account_id          VARCHAR(64),
    user_id             VARCHAR(64),
    transaction_type    VARCHAR(32),
    amount              TEXT,               -- stored as TEXT; type-cast in silver
    currency            VARCHAR(8),
    merchant_name       VARCHAR(128),
    merchant_category   VARCHAR(64),
    transaction_ts      TEXT,               -- raw timestamp string
    source_ip           VARCHAR(45),
    device_type         VARCHAR(32),
    status              VARCHAR(16),
    raw_payload         TEXT,               -- full JSON backup of the source record
    ingested_at         TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- Prevent duplicate ingestion of the same transaction_id
CREATE UNIQUE INDEX IF NOT EXISTS idx_bronze_txn_id
    ON bronze.raw_transactions(transaction_id);


-- ─────────────────────────────────────────────
-- 2. SILVER LAYER — Dimension + Fact tables
--    Cleaned, validated, type-cast records.
--    Includes fraud flag enrichment.
-- ─────────────────────────────────────────────

-- 2a. Users dimension
CREATE TABLE IF NOT EXISTS silver.users (
    user_id         VARCHAR(64)     PRIMARY KEY,
    full_name       VARCHAR(128)    NOT NULL,
    email           VARCHAR(128)    UNIQUE NOT NULL,
    phone           VARCHAR(32),
    country         VARCHAR(64),
    city            VARCHAR(64),
    date_of_birth   DATE,
    kyc_verified    BOOLEAN         DEFAULT FALSE,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- 2b. Accounts dimension
CREATE TABLE IF NOT EXISTS silver.accounts (
    account_id      VARCHAR(64)     PRIMARY KEY,
    user_id         VARCHAR(64)     NOT NULL REFERENCES silver.users(user_id),
    account_type    VARCHAR(32)     NOT NULL,   -- CURRENT / SAVINGS / BUSINESS
    iban            VARCHAR(34)     UNIQUE,
    currency        VARCHAR(8)      NOT NULL DEFAULT 'EUR',
    balance         NUMERIC(18, 2)  NOT NULL DEFAULT 0.00,
    opened_at       TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    is_active       BOOLEAN         DEFAULT TRUE
);

-- 2c. Validated transactions fact table
CREATE TABLE IF NOT EXISTS silver.transactions (
    transaction_id      VARCHAR(64)     PRIMARY KEY,
    account_id          VARCHAR(64)     NOT NULL REFERENCES silver.accounts(account_id),
    user_id             VARCHAR(64)     NOT NULL REFERENCES silver.users(user_id),
    transaction_type    VARCHAR(32)     NOT NULL,
    amount              NUMERIC(18, 2)  NOT NULL,
    currency            VARCHAR(8)      NOT NULL,
    merchant_name       VARCHAR(128),
    merchant_category   VARCHAR(64),
    transaction_ts      TIMESTAMPTZ     NOT NULL,
    source_ip           VARCHAR(45),
    device_type         VARCHAR(32),
    status              VARCHAR(16)     NOT NULL DEFAULT 'COMPLETED',
    is_fraud_flagged    BOOLEAN         DEFAULT FALSE,
    fraud_reason        TEXT,
    processed_at        TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_silver_account_id
    ON silver.transactions(account_id);
CREATE INDEX IF NOT EXISTS idx_silver_user_id
    ON silver.transactions(user_id);
CREATE INDEX IF NOT EXISTS idx_silver_ts
    ON silver.transactions(transaction_ts);
CREATE INDEX IF NOT EXISTS idx_silver_fraud
    ON silver.transactions(is_fraud_flagged);

-- 2d. Validation rejection log
CREATE TABLE IF NOT EXISTS silver.rejected_records (
    id                  SERIAL          PRIMARY KEY,
    transaction_id      VARCHAR(64),
    raw_id              INTEGER,
    rejection_reason    TEXT            NOT NULL,
    rejected_at         TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);


-- ─────────────────────────────────────────────
-- 3. GOLD LAYER — Aggregated, business-ready
--    Rebuilt on every pipeline run (TRUNCATE + INSERT).
-- ─────────────────────────────────────────────

-- 3a. Daily transaction summary per account
CREATE TABLE IF NOT EXISTS gold.daily_account_summary (
    id                      SERIAL          PRIMARY KEY,
    summary_date            DATE            NOT NULL,
    account_id              VARCHAR(64)     NOT NULL,
    user_id                 VARCHAR(64)     NOT NULL,
    total_transactions      INTEGER         NOT NULL DEFAULT 0,
    total_amount            NUMERIC(18, 2)  NOT NULL DEFAULT 0.00,
    avg_amount              NUMERIC(18, 2)  NOT NULL DEFAULT 0.00,
    max_amount              NUMERIC(18, 2)  NOT NULL DEFAULT 0.00,
    fraud_flagged_count     INTEGER         NOT NULL DEFAULT 0,
    unique_merchants        INTEGER         NOT NULL DEFAULT 0,
    aggregated_at           TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    UNIQUE(summary_date, account_id)
);

-- 3b. Fraud statistics summary
CREATE TABLE IF NOT EXISTS gold.fraud_summary (
    id                      SERIAL          PRIMARY KEY,
    summary_date            DATE            NOT NULL UNIQUE,
    total_transactions      INTEGER         NOT NULL DEFAULT 0,
    fraud_flagged_count     INTEGER         NOT NULL DEFAULT 0,
    fraud_rate_pct          NUMERIC(6, 4)   NOT NULL DEFAULT 0.0000,
    high_value_flags        INTEGER         NOT NULL DEFAULT 0,
    velocity_flags          INTEGER         NOT NULL DEFAULT 0,
    aggregated_at           TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- 3c. User risk profile (rolling)
CREATE TABLE IF NOT EXISTS gold.user_risk_profile (
    user_id                 VARCHAR(64)     PRIMARY KEY,
    full_name               VARCHAR(128),
    total_transactions      INTEGER         NOT NULL DEFAULT 0,
    total_amount            NUMERIC(18, 2)  NOT NULL DEFAULT 0.00,
    fraud_flag_count        INTEGER         NOT NULL DEFAULT 0,
    risk_score              NUMERIC(5, 2)   NOT NULL DEFAULT 0.00,
    risk_label              VARCHAR(16)     NOT NULL DEFAULT 'LOW',
    last_updated            TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);


-- ─────────────────────────────────────────────
-- 4. AUDIT SCHEMA — Full pipeline traceability
--    Every ETL stage is logged here.
--    Satisfies GDPR / MiFID II audit requirements.
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS audit.pipeline_logs (
    id                  SERIAL          PRIMARY KEY,
    run_id              VARCHAR(64)     NOT NULL,   -- UUID per full pipeline run
    pipeline_stage      VARCHAR(32)     NOT NULL,   -- BRONZE / SILVER / GOLD
    status              VARCHAR(16)     NOT NULL,   -- SUCCESS / FAILED / SKIPPED
    rows_read           INTEGER         DEFAULT 0,
    rows_written        INTEGER         DEFAULT 0,
    rows_rejected       INTEGER         DEFAULT 0,
    fraud_flags_raised  INTEGER         DEFAULT 0,
    error_message       TEXT,
    started_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ,
    duration_seconds    NUMERIC(10, 3)
);

CREATE INDEX IF NOT EXISTS idx_audit_run_id
    ON audit.pipeline_logs(run_id);
CREATE INDEX IF NOT EXISTS idx_audit_stage
    ON audit.pipeline_logs(pipeline_stage);
CREATE INDEX IF NOT EXISTS idx_audit_started
    ON audit.pipeline_logs(started_at);
