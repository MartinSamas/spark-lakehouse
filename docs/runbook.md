# Operations Runbook

> **Instructions:** Keep this runbook up to date with your verified commands, backfill procedures, and troubleshooting notes.

---

## 1. Prerequisites & Environment Setup

- **Required:** Docker Desktop (with Docker Compose v2)
- **Optional (local linting / IDE support):** [`uv`](https://docs.astral.sh/uv/) (Python 3.11–3.12)

1. Create your local environment file from the template:
   ```bash
   cp .env.example .env
   ```
   *(On Linux/macOS, update `AIRFLOW_UID` in `.env` with `id -u` so container logs/outputs match your host user.)*

2. Build and start the local stack:
   ```bash
   docker compose up -d --build
   ```
   To include the optional local **MinIO** S3-compatible object store:
   ```bash
   docker compose --profile minio up -d --build
   ```

3. Verify all services are healthy:
   ```bash
   docker compose ps
   ```

---

## 2. Downloading & Verifying the Landing Dataset

Configure the Cloudflare R2 credentials provided by your instructor in `.env` (`R2_ACCOUNT_ID`, `R2_BUCKET_NAME`, `R2_PREFIX=course-2026`, `R2_STUDENT_ACCESS_KEY_ID`, `R2_STUDENT_SECRET_ACCESS_KEY`). The downloader reads `MANIFEST.sha256` under `R2_PREFIX`, downloads and verifies the ZIP archive, and extracts the 200-day dataset (`2026-01-01` – `2026-07-19`) into `./data/landing`.

### macOS / Linux / Git Bash
```bash
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
./scripts/download_data.sh

# Force re-download if ./data/landing already exists
./scripts/download_data.sh --force

# Verify existing ./data/landing without re-downloading
./scripts/download_data.sh --verify-only
```

### Windows (PowerShell)
```powershell
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
.\scripts\download_data.ps1

# Force re-download if .\data\landing already exists
.\scripts\download_data.ps1 -Force

# Verify existing .\data\landing without re-downloading
.\scripts\download_data.ps1 -VerifyOnly
```

### Inside the Spark Container (no local Python/uv required)
```bash
docker compose run --rm spark-master python3 /opt/workspace/scripts/download_data.py
```

---

## 3. Running Individual PySpark Jobs

Execute PySpark jobs inside the `spark-master` container against the local Spark cluster (or `local[*]`):

```bash
# Reference Bronze job (clients)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

# Reference Silver job (clients + quarantine + sample DQ audit)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01
```

### Running a Date Range Without Airflow (dev / backfill helper)

`scripts/run_pipeline.py` runs Bronze and/or Silver for every date in a range, sequentially, in one SparkSession. Silver jobs run in dependency order: clients → projects → fx_rates → employees_scd2 → timesheets → invoices/expenses → crm_events → surveys.

```bash
# 14-day slice, Bronze + Silver (about 12 min on a laptop with local[4])
docker compose exec spark-master python3 scripts/run_pipeline.py \
  --start 2026-01-01 --end 2026-01-14 --master 'local[4]'

# Re-run only some Silver jobs for one date
docker compose exec spark-master python3 scripts/run_pipeline.py \
  --start 2026-01-05 --end 2026-01-05 --layers silver \
  --only silver.timesheets silver.invoices_expenses
```

Gold marts rebuild from all of Silver, so after a backfill run them once (for the last loaded date):

```bash
docker compose exec spark-master python3 scripts/run_pipeline.py \
  --start 2026-07-19 --end 2026-07-19 --layers gold --master 'local[4]'

# Extra churn snapshot for out-of-time evaluation (label filled once its 90-day horizon is loaded)
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/gold/build_employee_churn_features.py \
  --batch-date 2026-07-19 --cut-date 2026-01-17 --cut-date 2026-07-20
```

Individual Silver jobs also accept `--batch-date` via `spark-submit`. `transform_crm_events.py` also takes `--strategy {broadcast,salted,sort_merge}` for the skew comparison.

### Churn Model (bonus)
```bash
# Add a snapshot whose 90-day label horizon is fully loaded (cut + 90 days <= last loaded date)
docker compose exec spark-master python3 spark_jobs/gold/build_employee_churn_features.py \
  --batch-date 2026-07-19 --cut-date 2026-01-17 --cut-date 2026-04-20
# Train on snapshots whose label was known on the latest snapshot, test on that snapshot
docker compose exec spark-master python3 spark_jobs/ml/train_churn_model.py --master 'local[4]'
```

### Running Unit Tests
```bash
docker compose exec spark-master pytest -q                                  # Spark, DQ, ML tests
docker compose exec airflow-scheduler pytest -q /opt/workspace/tests/test_dag.py   # DAG structure
```

---

## 4. Daily Runs & Historical Backfills (Airflow)

1. Open the Airflow UI at `http://localhost:8080` (default credentials: `admin` / `admin`).
2. Unpause the `medallion_daily_pipeline` DAG.
3. Trigger a single logical date or run a backfill via CLI:

```bash
# Trigger a single batch date (DAG must be unpaused for the scheduler to pick it up)
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline --logical-date 2026-01-01

# Run one date end-to-end in the foreground without unpausing (logs to the terminal)
docker compose exec airflow-scheduler airflow dags test medallion_daily_pipeline 2026-07-19

# 14-day slice / 200-day history / 70-day holdout as Airflow backfills
# (dates run strictly in order: max_active_runs=1)
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-01 -e 2026-01-14
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-01 -e 2026-07-19
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-07-20 -e 2026-09-27

# Re-run a failed date from the failed task onward (e.g. after fixing data)
docker compose exec airflow-scheduler airflow tasks clear medallion_daily_pipeline -s 2026-03-02 -e 2026-03-02 --downstream --yes
```

How the DAG behaves:
- **Weekends:** `sense_landing_files` does not wait for `fx_rates` on Saturdays/Sundays, and `dq_bronze_gate` accepts an empty weekend `fx_rates` partition. Silver forward-fills FX rates over the gap.
- **Concurrency:** each Airflow run submits to `spark://spark-master:7077` with `--total-executor-cores 1`. With `max_active_tasks=2`, two Spark apps share the 2-core worker; raise both together if you give the worker more cores (`SPARK_WORKER_CORES`).
- **Gate failures:** a red `dq_*_gate` means an `ERROR` check failed. The task log names the table and check. Query details in `dq_audit_results` or the Streamlit "Pipeline & DQ Health" tab. Gates are not retried.

**Timings (laptop, Docker Desktop, 2-core worker, 200 days already loaded):**

| Run | Duration |
| :--- | :--- |
| One date through Airflow, `airflow dags test` (tasks run one at a time, 21 `spark-submit`s) | ~22 min |
| 14-day slice with `scripts/run_pipeline.py --layers bronze silver` (`local[4]`) | ~12 min |

Most of a run is spark-submit/JVM start-up (~20–30 s per task) plus the full rebuilds of Silver dimensions and Gold marts. Per-date cost therefore stays roughly flat as history grows, which keeps the 70-day holdout feasible as a daily backfill.

The 200-day history was first loaded with `scripts/run_pipeline.py` (one Spark session for all dates, much faster than ~20 `spark-submit`s per date), then validated through Airflow. Both run the same job code, so either path produces the same tables.

---

## 5. Idempotency Verification Procedure

`scripts/table_fingerprint.py` records, for every Delta table in `bronze/`, `silver/`, `silver_quarantine/`, `gold/` and `dq/`, its row count and an order-independent content hash. Columns that change on every run by design (`_ingested_at`, `_*_updated_at`, `checked_at`, `run_id`) are excluded.

```bash
fp() { docker compose exec spark-master python3 scripts/table_fingerprint.py "$@"; }
fp --out lakehouse/fp_before.json
docker compose exec airflow-scheduler airflow dags test medallion_daily_pipeline 2026-07-19   # re-run
fp --out lakehouse/fp_after.json
fp --compare lakehouse/fp_before.json lakehouse/fp_after.json     # exit code 1 if anything changed
```

**Verified on the 200-day lakehouse:** `2026-07-19` was run end-to-end through Airflow (all gates green), fingerprinted, run again with `airflow dags test`, and fingerprinted again. Result: `39 tables compared, 0 changed`. That covers 10 Bronze, 10 Silver, 10 quarantine and 8 Gold tables plus `dq_audit_results`, with identical row counts (e.g. `silver_timesheets` 370,596, `silver_quarantine/timesheets` 136,786, `dq_audit_results` 8,251) and identical content hashes.

Why it holds: daily Bronze/Silver/quarantine partitions are replaced with `replaceWhere _batch_date = '<date>'`, dimensions and Gold marts are rebuilt from all upstream data, the churn table replaces only its `snapshot_date` partition, and `dq_audit_results` replaces records per `(batch_date, layer, table_name)`. In addition, `dq_silver_gate` checks on every run that fact primary keys are unique across **all** partitions.

---

## 6. Service Web UIs

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | Default login: `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Cluster workers & active applications |
| **Spark Worker UI** | `http://localhost:8082` | Worker executors & logs |
| **Spark History Server** | `http://localhost:18080` | Completed job stages & skew inspection |
| **Streamlit Reporting App** | `http://localhost:8501` | Reads Gold & DQ tables via DuckDB |
| **MinIO Console** *(optional profile)* | `http://localhost:9001` | Default login: `minioadmin` / `minioadmin` |

---

## 7. Troubleshooting & Resetting State

- **Clean Lakehouse Outputs (keep downloaded `./data/landing`):**
  ```bash
  rm -rf ./lakehouse/*
  ```
- **Full Stack Reset (wipes Airflow Postgres metadata database):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
- **`airflow-init` exits 0 but the webserver/scheduler crash-loop ("no username" / DB not migrated):** the init container must keep the image's `/entrypoint` (which registers the host UID) and run its script with `set -e`; both are fixed in `docker-compose.yml`. After changing `AIRFLOW_UID`, run `docker compose up -d airflow-init` again.
- **`ModuleNotFoundError: pyarrow` in Spark tests:** rebuild the Spark image (`docker compose build spark-master`); `pyarrow` is part of the image.
- **Tests fail locally with `JAVA_GATEWAY_EXITED`:** PySpark needs a JVM. Run tests in the container: `docker compose exec spark-master pytest -q`.
- **Spark tasks hang with "Initial job has not accepted any resources":** either `spark-worker` is not running (`docker compose up -d spark-worker`; check `http://localhost:8081`), or another Spark app holds the worker's cores (e.g. a `run_pipeline.py --master spark://...` session). Stop it or run ad-hoc jobs with `--master 'local[4]'`.
- **Weekend dates:** no `fx_rates` landing folder exists on Saturdays/Sundays. This is expected; the sensor and the Bronze gate allow it, and Silver forward-fills the rate (`is_forward_filled`). A stale-rate WARN fires if a rate is carried for ≥ 4 days.
- **Streamlit shows old numbers:** queries are cached for 5 minutes and keyed on `lakehouse/reporting/last_refresh.json`, which `refresh_reporting_layer` rewrites. Use the sidebar **Refresh** button after manual (non-Airflow) runs. DuckDB reads Delta snapshots, so reading while Spark writes is safe; it sees the last committed version.
- **A Gold gate fails on reconciliation:** compare the Gold total with Silver for the named table (`dq_audit_results`, `layer = 'gold_gate'`). It usually means a mart was built before the latest Silver re-run; re-run `gold_marts` from the Airflow grid (clear with downstream).
