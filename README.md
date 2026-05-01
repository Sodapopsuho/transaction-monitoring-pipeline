# Transaction Monitoring Data Pipeline
### BSc Computer Science Thesis | University of Nyíregyháza
**Author:** Mohd Salman Gazi | **Supervisor:** Thesis I  
**Architecture:** Medallion (Bronze → Silver → Gold) | **Stack:** Python · PostgreSQL · Streamlit · Docker

---

## Project Structure

```
thesis_banking_pipeline/
├── .env                       # Database credentials
├── config/
│   ├── __init__.py
│   └── config.py              # DB connection configuration
├── dashboard/
│   └── app.py                 # Streamlit analytical dashboard (5 pages)
├── database/
│   └── schema.sql             # All schemas: bronze, silver, gold, audit
├── data_generator/
│   ├── __init__.py
│   └── generate_transactions.py  # Faker-based synthetic banking data
├── docker-compose.yml         # PostgreSQL 16 + pgAdmin
├── etl_pipeline/
│   ├── __init__.py
│   ├── bronze_ingestion.py    # Stage 1: CDC simulation / ingestion audit
│   ├── fraud_detection.py     # Rule-based fraud engine (MiFID II compliant)
│   ├── gold_aggregation.py    # Stage 3: Aggregation into business KPIs
│   └── silver_transformation.py  # Stage 2: Validation + fraud detection
├── README.md
├── requirements.txt
├── run_pipeline.py            # Main orchestrator
├── tests/
│   └── test_pipeline.py       # Unit + integration tests (pytest)
└── venv/                      # Local virtual environment (do not submit)
```

---

## Prerequisites

| Tool | Version | Install |
|------|---------|---------|
| Python | 3.10+ | https://python.org |
| Docker Desktop | Latest | https://docker.com |
| pip | Latest | `python -m pip install --upgrade pip` |

---

## Setup Guide (Step by Step)

### Step 1 — Start the Database

```bash
docker-compose up -d
```

Wait ~15 seconds for PostgreSQL to initialise. The `schema.sql` file is
automatically executed on first startup, creating all four schemas.

Verify it's running:
```bash
docker ps
# Should show: banking_pipeline_db (running)
```

### Step 2 — Install Python Dependencies

```bash
pip install -r requirements.txt
```

### Step 3 — Run the Full Pipeline

```bash
# First run — generate synthetic data + execute all ETL stages
python run_pipeline.py --generate
```

Expected output:
```
╔══════════════════════════════════════════════════════════╗
║   Transaction Monitoring Data Pipeline                   ║
╚══════════════════════════════════════════════════════════╝

[STEP 0] Generating synthetic banking data ...
  ✔ Inserted 50 users and ~110 accounts into silver.
  ✔ Inserted 600 raw transactions into bronze (~48 fraud-crafted).

[STEP 1] Bronze Ingestion ...
  ✔ Total records in bronze : 600

[STEP 2] Silver Transformation + Fraud Detection ...
  ✔ Valid: 598 | Rejected: 2 | Fraud flags: ~48

[STEP 3] Gold Aggregation ...
  ✔ gold.daily_account_summary : ~300 rows
  ✔ gold.fraud_summary         : ~30 rows
  ✔ gold.user_risk_profile     : 50 rows

✅  Pipeline completed successfully.
```

### Step 4 — Launch the Dashboard

```bash
streamlit run dashboard/app.py
```

Open your browser at: **http://localhost:8501**

Dashboard pages:
- 📊 **Overview** — KPI cards, daily volume, merchant breakdown
- 🚨 **Fraud Monitor** — Rule breakdown, flagged transactions
- 👤 **User Risk** — Risk profiles (LOW / MEDIUM / HIGH)
- 🗄️ **Audit Log** — Full pipeline execution history
- 🏦 **Bronze Raw** — Raw data inspection

### Step 5 — Run Tests

```bash
pytest tests/test_pipeline.py -v
```

Fraud unit tests run without a database connection.
Integration tests require the pipeline to have been executed first.

---

## Re-running the Pipeline

```bash
# Run ETL only (without regenerating data)
python run_pipeline.py

# Full reset + regenerate (development)
python run_pipeline.py --reset
```

---

## Database Access (pgAdmin)

| Setting | Value |
|---------|-------|
| URL | http://localhost:5050 |
| Email | admin@thesis.com |
| Password | admin123 |
| DB Host | banking_pipeline_db |
| DB Port | 5432 |
| DB Name | banking_pipeline |
| DB User | pipeline_user |
| DB Pass | pipeline_pass |

---

## Fraud Detection Rules (Thesis §5.2)

| Rule | Condition | Regulatory Basis |
|------|-----------|-----------------|
| **HIGH_VALUE** | `amount > 3 × user daily average` | MiFID II Article 26 |
| **VELOCITY** | `>1 txn from same account within 10 seconds` | GDPR Article 22 |

Both rules are **deterministic and fully explainable** — satisfying the
"right to explanation" required under European financial regulations.

---

## Stopping the Database

```bash
docker-compose down          # Stop containers (data preserved)
docker-compose down -v       # Stop and delete all data
```
