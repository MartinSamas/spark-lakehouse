# CorpTech Enterprise Lakehouse & Medallion Pipeline

Student starter repository for the **Apache Spark Lakehouse & Medallion Architecture** course project.

- **Assignment Specification:** [`docs/STUDENT_ASSIGNMENT.md`](./docs/STUDENT_ASSIGNMENT.md)
- **14-Day Data Sanity Checks & KPI Glossary:** [`docs/SANITY_CHECKS.md`](./docs/SANITY_CHECKS.md)
- **Architecture Design Template (Student Deliverable):** [`docs/architecture.md`](./docs/architecture.md)
- **Operations Runbook (Student Deliverable):** [`docs/runbook.md`](./docs/runbook.md)

---

## Repository Layout

```text
spark-lakehouse-starter/
├── .github/workflows/ci.yml      # Out-of-the-box CI & security workflow (uv, pytest, Gitleaks, Semgrep, Trivy)
├── .gitleaks.toml                # Gitleaks secret scan configuration
├── .semgrepignore                # Semgrep OSS exclusion list
├── docker/
│   ├── airflow/Dockerfile        # Airflow 2.10.5 (LocalExecutor) + PySpark 3.5.5 + Delta JARs
│   ├── reporting/Dockerfile      # Streamlit + DuckDB (with pre-installed delta extension)
│   └── spark/Dockerfile          # Spark 3.5.5 + Delta Lake 3.3.0 + Hadoop-AWS 3.3.4 JARs
├── docker-compose.yml            # Reproducible stack (+ optional --profile minio)
├── pyproject.toml                # Python dependency specification & pytest/ruff config
├── uv.lock                       # Reproducible dependency lockfile
├── .env.example                  # Environment variable template
├── scripts/
│   ├── download_data.py          # Manifest-driven Cloudflare R2 downloader & verifier
│   ├── download_data.sh          # Linux/macOS wrapper (uses uv / python3 / docker)
│   ├── download_data.ps1         # Windows PowerShell wrapper (uses uv / python / docker)
│   ├── run_pipeline.py           # Date-range runner (bulk backfill in one Spark session)
│   ├── skew_benchmark.py         # crm_events join skew benchmark (docs/architecture.md §5)
│   └── table_fingerprint.py      # Row-count + content hash per Delta table (idempotency proof)
├── dags/
│   └── medallion_daily_dag.py    # Daily DAG: sensor → Bronze → gate → Silver → gate → Gold → gate → reporting
├── spark_jobs/
│   ├── common/spark_session.py   # Shared Delta/S3A SparkSession builder & path helpers
│   ├── bronze/                   # 5 ingestion jobs, idempotent per `_batch_date`
│   ├── silver/                   # Cleansing, quarantine, SCD2, FX spine, skew-aware CRM join
│   ├── gold/                     # 5 Gold marts (point-in-time joins, leak-free churn features)
│   └── ml/                       # Out-of-time churn model (Spark MLlib, bonus)
├── dq/
│   ├── framework.py              # `DQCheckResult`, `dq_audit_results` Delta writer, gate runner
│   ├── checks.py                 # Reusable HARD/SOFT checks
│   └── gates.py                  # Bronze / Silver / Gold gates run between layers
├── reporting/
│   ├── db.py                     # DuckDB `delta_scan` helper
│   └── app.py                    # Finance, HR/eNPS, CRM and DQ-health views (Gold + DQ only)
├── tests/
│   ├── conftest.py               # PySpark local session fixture
│   ├── test_clients_pipeline.py  # Reference `clients` Bronze/Silver & DQ audit
│   ├── test_bronze_ingestion.py  # Bronze jobs
│   ├── test_silver_transforms.py # Silver rules, SCD2, FX, dedup, quarantine
│   ├── test_gold_marts.py        # Gold KPIs, point-in-time logic, leakage, idempotency
│   ├── test_dq_gates.py          # Gates block bad batches
│   ├── test_churn_model.py       # Out-of-time split, planted-signal model test
│   ├── test_dag.py               # DAG structure (run in the Airflow container)
│   └── test_download_data.py     # Unit tests for manifest-driven R2 downloader & verification
└── docs/
    ├── STUDENT_ASSIGNMENT.md
    ├── SANITY_CHECKS.md
    ├── architecture.md
    └── runbook.md
```

---

## Quickstart

### 1. Prerequisites
- **Docker Desktop** with **Docker Compose v2** (`docker compose`)
- *(Optional)* [`uv`](https://docs.astral.sh/uv/) for local linting/formatting without containers

> **Windows Note:** Running Spark and `pytest` inside the provided Docker containers avoids local Hadoop `winutils.exe` and JVM version issues.

### 2. Configure & Start the Local Stack
```bash
cp .env.example .env
docker compose up -d --build
```
*(To also start a local S3-compatible MinIO server, run `docker compose --profile minio up -d --build`.)*

### 3. Download & Verify the Landing Dataset
The course dataset contains **200 development days** (`2026-01-01` – `2026-07-19`) distributed via **Cloudflare R2** using a SHA-256 manifest (`MANIFEST.sha256`) under `R2_PREFIX=course-2026`. *(An additional **70-day holdout**, `2026-07-20` – `2026-09-27`, is reserved for final grading and out-of-time evaluation.)*

Fill in the `R2_*` variables provided by your instructor in `.env`, then run:

**macOS / Linux / Git Bash:**
```bash
./scripts/download_data.sh
```

**Windows (PowerShell):**
```powershell
.\scripts\download_data.ps1
```

*(Both wrappers invoke `scripts/download_data.py`, which reads `MANIFEST.sha256` from Cloudflare R2, downloads and SHA-256-verifies the listed archive before extracting it into `./data/landing`, and checks all 10 required dataset folders. Pass `--verify-only` / `-VerifyOnly` to re-verify locally without downloading, or `--url` / `-Url` for a direct HTTP mirror.)*

### 4. Run the Reference `clients` Mini-Pipeline
```bash
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01
```

### 5. Run Unit Tests
```bash
docker compose run --rm spark-master pytest -v
```

---

## CI & Security Checks

An out-of-the-box GitHub Actions workflow ([`.github/workflows/ci.yml`](./.github/workflows/ci.yml)) runs automatically on pushes and pull requests to `main` and `develop` without requiring paid tokens or external SaaS licenses:

| Job | Checks |
| :--- | :--- |
| **`lint-and-uv`** | `uv lock --check`, `uv sync --frozen --dev`, `ruff check .`, `ruff format --check .`, `bash -n scripts/download_data.sh`, `docker compose config --quiet` |
| **`unit-tests`** | `uv run pytest -v` on Python 3.11 + Temurin Java 17 |
| **`gitleaks`** | Full Git history secret scan via OSS Gitleaks binary ([`.gitleaks.toml`](./.gitleaks.toml)) |
| **`semgrep`** | OSS SAST across Python, Dockerfiles, Compose, and secrets (`semgrep scan`) |
| **`trivy`** | `CRITICAL,HIGH` vulnerability, secret, and Dockerfile/Compose IaC scans (`aquasecurity/trivy-action`) |

Run the local `uv` and Ruff checks before committing:
```bash
uv lock --check
uv run --no-project --with ruff ruff check .
uv run --no-project --with ruff ruff format --check .
```

---

## Local Service URLs

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Apache Airflow** | http://localhost:8080 | `admin` / `admin` |
| **Spark Master UI** | http://localhost:8081 | — |
| **Spark Worker UI** | http://localhost:8082 | — |
| **Spark History Server** | http://localhost:18080 | — |
| **Streamlit Reporting UI** | http://localhost:8501 | — |
| **MinIO Console** *(optional)* | http://localhost:9001 | `minioadmin` / `minioadmin` |

---

## Implementation Status

| Area | Where | Notes |
| :--- | :--- | :--- |
| Bronze ingestion (10 tables) | `spark_jobs/bronze/` | Zero-loss raw + `_batch_date` / `_ingested_at` / `_source_file`; `replaceWhere` per date |
| Silver + quarantine | `spark_jobs/silver/` | Deterministic dedup, `dq_reasons[]` quarantine, SCD2 employees, FX LOCF spine, EUR normalization, broadcast CRM join |
| Gold marts | `spark_jobs/gold/` | Project profitability, department finance, client engagement, HR eNPS/attrition (+ drivers, comments), churn features |
| Data quality | `dq/checks.py`, `dq/gates.py` | Per-job checks + gates between layers, all logged to `dq_audit_results` |
| Orchestration | `dags/medallion_daily_dag.py` | Weekend-aware sensor, retries/timeouts, gates never retried, `max_active_runs=1` |
| Reporting | `reporting/app.py` | 4 Streamlit views over Gold + DQ via DuckDB `delta_scan` |
| Bonus: churn model | `spark_jobs/ml/train_churn_model.py` | Out-of-time ROC-AUC 0.83 (logistic regression), feature importances in the HR view |
| Design & evidence | `docs/architecture.md`, `docs/runbook.md` | Diagram, SCD2, skew benchmark, DQ catalogue, 200-day validation, backfill & idempotency procedure |

Run all Spark/DQ tests with `docker compose exec spark-master pytest -q` and the DAG tests with `docker compose exec airflow-scheduler pytest -q /opt/workspace/tests/test_dag.py`.
