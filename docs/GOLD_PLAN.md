# Gold Layer — Implementation Plan & Results Guide

> Working document for the Gold phase. **Section 6** says where to look at the results;
> **section 7** records what was actually verified.

## 1. Goal

Turn the cleaned Silver tables into **business-ready Gold tables**, so that:

- the 4 Streamlit views can read **only Gold + `dq_audit_results`** (assignment §4.5);
- the Airflow DAG can run `gold_marts → dq_gold_gate` (§4.4);
- the bonus churn model can train on a **leak-free** feature table (§6 bonus).

Rubric weight: part of *PySpark Medallion Pipelines* (35 pts), plus DQ (20), orchestration
idempotency (20) and reporting (15), which all build on Gold.

## 2. What gets built

| # | Table (`lakehouse/gold/…`) | Grain | Source (Silver) | Key rule |
|---|---|---|---|---|
| 1 | `gold_project_profitability` | `project_id × year_month` | timesheets, invoices, employees_scd2, projects, clients | labor cost uses the **hourly rate valid on each `work_date`** (SCD2 point-in-time join); credit notes reduce net revenue; margin % NULL when revenue = 0 |
| 1b | `gold_project_profitability_summary` | `project_id` | gold #1 + projects/clients | lifetime totals, **cumulative budget burn**, over-budget flag; every project listed |
| 2 | `gold_department_finance` | `department × category × year_month` | expenses, employees_scd2, timesheets | expenses + department headcount, capacity (8 h × weekday) and billable utilization (`dept_*` columns repeat per category: don't sum them) |
| 3 | `gold_client_engagement` | `client_id × client_tier × event_type × event_date` | crm_events | event count, API latency (api_call only), critical tickets, pipeline ARR (+ weighted, closed-won) |
| 4 | `gold_hr_enps_analytics` | `department × seniority_level × work_mode × survey_wave` | survey_responses/answers, employees_scd2 | eNPS = %promoters − %detractors; Q02–Q10 averages; headcount; voluntary/involuntary attrition within 90 days after the wave snapshot |
| 4b | `gold_hr_survey_comments` | `survey_id × question_id` | survey_responses/answers, employees_scd2 | written comments with segment attributes, **no `emp_id`** (needed for the "filterable comments" HR view) |
| 5 | `gold_employee_churn_features` | `emp_id × survey_wave` | employees_scd2, timesheets, survey tables | features only from data known on the snapshot day (day 17 for Wave 1); label `churned_within_quarter` |

## 3. Design decisions (and why)

1. **Gold reads only Silver.** It never reads Bronze, which keeps the lineage clean.
2. **Idempotency, two patterns:**
   - *Incremental* (#1, #2, #3): the months or days touched by the batch's Silver rows, plus
     the batch's own month/day, are **recomputed from all Silver history** and replaced with
     Delta `replaceWhere`. Re-runs, late-arriving rows and out-of-order backfills all give the
     same result. `--full-refresh` rebuilds everything (initial load, schema change).
   - *Full rebuild* (#4, #5): small tables whose attrition windows and labels mature every day,
     so they are overwritten on each run.
3. **Silver watermark** = latest processed `_batch_date` of `silver_timesheets`. Open-ended
   SCD2 versions (`valid_to = 9999-12-31`) are clipped to it for rosters, attrition windows
   and churn labels.
4. **Survey-wave snapshots.** Snapshot day = the day after the wave's last drop
   (Wave 1: 2026-01-09..16 → **2026-01-17 = day 17**; Wave 2: 2026-02-20..27 → 2026-02-28).
   A wave is "closed" once Silver has processed its snapshot day.
5. **Churn table grain `(emp_id, survey_wave)`.** `WHERE survey_wave = 1` is exactly the
   spec's emp-grain day-17 table. Later waves (Wave 2, and waves that drop in the 70-day
   holdout) give out-of-time snapshots with identical feature code.
6. **Leakage guards** (churn): population = employees active on the snapshot day; attributes
   come from the SCD2 version valid that day (a later raise or promotion is ignored);
   timesheet features use `work_date` in the 17 days ending on the snapshot **and**
   `_batch_date ≤ snapshot` (no late arrivals); survey features use the wave's own answers.
   Label: 1 if the first `termination_date` is in `(snapshot, snapshot + 90 d]`, 0 once that
   window is fully observed, NULL while it is still open (`label_is_final`).
7. **Gold DQ** goes to `dq_audit_results` with `layer = 'gold'`, through the same
   audit-then-gate mechanism as Silver. Hard checks fail the job.
   - **Hard (ERROR):** expected schema, non-null and unique keys, every timesheet priced by
     the point-in-time join, **Silver→Gold reconciliation** (hours, labor cost, net revenue,
     expense count/EUR, event count, ARR, respondents), KPI bounds (eNPS ∈ [−100, 100],
     attrition rates ∈ [0, 1], driver averages ∈ [1, 5], avg daily hours ∈ [0, 24]), and churn
     leakage guards (no employee who left before the snapshot, no NULL final label).
   - **Soft (WARN):** missing project attributes, utilization > 150%, response rate > 100%,
     compa-ratio outliers.

### Assumptions to confirm

| Assumption | Where | Easy to change? |
|---|---|---|
| "Quarter" = 90 days after the snapshot | `QUARTER_HORIZON_DAYS` in `spark_jobs/gold/_common.py` | yes, one constant |
| All Silver timesheet hours are billable (each one has a validated `project_id`) | project profitability, department finance | yes |
| Capacity = 8 h per active employee per weekday | `STANDARD_DAILY_HOURS` | yes, one constant |
| Attrition rate = leavers within 90 days after the wave snapshot ÷ snapshot headcount (same definition as the churn label) | HR eNPS | moderate |
| Churn table has one snapshot per closed wave, not only Wave 1 | churn features | filter `survey_wave = 1` |

## 4. Files

| File | Change |
|---|---|
| `spark_jobs/gold/_common.py` | **new**: GoldContext, watermark, point-in-time join, wave calendar, partition writer |
| `spark_jobs/gold/build_*.py` (5) | implemented (pure `build_*` functions + `run()` with writes & DQ) |
| `dq/checks.py` | + `check_value_range`, `check_reconciliation` |
| `scripts/run_pipeline.py` | + `gold` layer (`--layers gold`) |
| `dags/medallion_daily_dag.py` | Gold placeholders → 5 parallel `spark-submit` tasks |
| `reporting/app.py` | Home page lists the 2 extra Gold tables |
| `tests/test_gold_marts.py` | **new**: 11 tests (hand-computed KPIs, leakage, idempotency, audit) |

## 5. Steps

- [x] Study Silver schemas and profile the data (1,200 employees, 113 departures in 200 days, first on 2026-02-24; 2 survey waves)
- [x] Shared helpers + Gold DQ checks
- [x] 5 Gold jobs (+ summary & comments tables)
- [x] Unit/integration tests, ruff lint + format
- [x] Runner `--layers gold` + DAG wiring
- [ ] Run the test suite in Docker
- [ ] Run Gold on the 14-day slice and sanity-check the numbers
- [ ] Next phases (not part of this step): the 4 Streamlit views, Bronze/Silver/Gold DQ gate tasks in the DAG, architecture.md Gold section

## 6. Where to see the results

**Code:** the `spark_jobs/gold/` folder. Each file's docstring explains its metrics.

**Run Gold** (needs Bronze and Silver for the same dates; Airflow can stay stopped):

```powershell
# first build: full refresh of the incremental marts, then the normal daily run
docker compose exec spark-master python3 spark_jobs/gold/build_project_profitability.py --batch-date 2026-01-14 --full-refresh
docker compose exec spark-master python3 spark_jobs/gold/build_department_finance.py --batch-date 2026-01-14 --full-refresh
docker compose exec spark-master python3 spark_jobs/gold/build_client_engagement.py --batch-date 2026-01-14 --full-refresh
# all five marts for one day (what a daily DAG run does)
docker compose exec spark-master python3 scripts/run_pipeline.py --start 2026-01-14 --end 2026-01-14 --layers gold --master local[2]
```

**Tables on disk:** `lakehouse/gold/<table>/` (Delta).

**Dashboard:** http://localhost:8501 → *Home / Overview* shows every Gold table as **Ready**
with its row count. The 4 business tabs are the next phase.

**Query from the host (DuckDB, no Spark needed):**

```powershell
uv run python -c "import duckdb; print(duckdb.sql(\"SELECT project_id, year_month, net_revenue_eur, labor_cost_eur, gross_margin_pct FROM delta_scan('lakehouse/gold/gold_project_profitability') ORDER BY gross_margin_eur DESC LIMIT 10\"))"
uv run python -c "import duckdb; print(duckdb.sql(\"SELECT table_name, check_name, status, failed_count, total_count FROM delta_scan('lakehouse/dq/dq_audit_results') WHERE layer='gold' AND batch_date='2026-01-14' ORDER BY 1,2\"))"
```

**Tests:** `docker compose run --rm spark-master pytest -q tests/test_gold_marts.py`

## 7. Verification log

_Filled in after the 14-day run and the tests._
