# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

<!-- TODO: Expand this Mermaid diagram to reflect all 10 Bronze tables, your Silver cleansed & quarantine tables, the 5 Gold marts, DQ gates, Airflow orchestration, and the Streamlit/DuckDB reporting layer. -->

```mermaid
flowchart LR
    Landing["Landing Zone (./data/landing)"] --> Bronze["Bronze Layer (Delta - Raw)"]
    Bronze --> DQBronze{"DQ Bronze Gate"}
    DQBronze --> Silver["Silver Layer (Delta - Conformed)"]
    DQBronze --> Quarantine["Silver Quarantine (Delta)"]
    Silver --> DQSilver{"DQ Silver Gate"}
    DQSilver --> Gold["Gold Layer (5 Data Marts)"]
    DQSilver --> Audit["dq_audit_results (Delta)"]
    Gold --> DQGold{"DQ Gold Gate"}
    DQGold --> Reporting["Reporting Layer (Streamlit + DuckDB)"]
```

---

## 2. Storage Format & Partitioning Strategy

All zones are Delta Lake tables under `LAKEHOUSE_ROOT`. Every job takes `--batch-date` and is idempotent: re-running a date rewrites exactly what that date owns.

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot (older snapshots via Delta time travel) |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | `replaceWhere _batch_date = '<batch_date>'` |
| **Silver facts** (`silver_timesheets`, `silver_invoices`, `silver_expenses`, `silver_crm_events`, `silver_survey_*`) | `lakehouse/silver/<table>` | `_batch_date` | `replaceWhere _batch_date = '<batch_date>'` (an empty result clears the partition) |
| **Silver dimensions** (`silver_clients`, `silver_projects`, `silver_employees_scd2`, `silver_fx_rates_daily`) | `lakehouse/silver/<table>` | None | Rebuilt from **all** Bronze and overwritten, so re-running an old date never truncates later history |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | `replaceWhere _batch_date = '<batch_date>'` |
| **Gold marts** (`gold_project_profitability`, `gold_project_summary`, `gold_department_finance`, `gold_client_engagement`, `gold_hr_enps_analytics`, `gold_hr_enps_drivers`) | `lakehouse/gold/<table>` | None (small aggregates) | Rebuilt from **all** Silver and overwritten: idempotent, and re-running an old date never shrinks a mart |
| **Gold ML features** (`gold_employee_churn_features`) | `lakehouse/gold/gold_employee_churn_features` | `snapshot_date` | `replaceWhere snapshot_date IN (<cuts>)`: adding a new cut keeps earlier snapshots |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

**Reconciliation guarantee:** for every Silver fact table, `bronze rows = silver rows + quarantine rows` per batch. Superseded duplicates are quarantined with `duplicate_superseded` instead of being dropped. This was verified on the 14-day slice: timesheets `36,368 = 26,711 + 9,657`.

**Verified idempotency:** I fingerprinted all Silver, quarantine and DQ tables (row count + content hash excluding timestamps/run ids), re-ran Silver for `2026-01-05`, and fingerprinted again: every Silver table I wrote was identical. (The provided reference `silver_clients` job re-stamps `_batch_date` with the latest run; its content is unchanged.)

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

- **Source & rebuild:** all daily full snapshots in `bronze/employees`. The table is rebuilt and overwritten on each run, which is idempotent for a given Bronze state and cheap (1,200 employees × days).
- **Interval Convention:** closed `[valid_from, valid_to]` at day grain; `valid_to` = the day before the next version starts.
- **Open-End Sentinel:** `9999-12-31` (`is_current = true`), so point-in-time joins need no `NULL` handling.
- **Tracked attributes:** the required `department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, `churn_type`, plus `seniority_level`, `work_mode`, `manager_id`, `last_promotion_date`, `distance_km` (needed for point-in-time HR and churn features). `full_name` and `hire_date` are carried from the snapshot that opened the version.
- **Collapsing unchanged snapshots:** `record_hash = sha2(to_json(struct(tracked...)))`; a snapshot opens a new version only when its hash differs from the employee's previous snapshot (`lag` over `snapshot_date`).
- **Validation:** typed snapshot rows failing domain/type rules (e.g. unknown department, unparseable rate, `is_active = false` without `termination_date`) are excluded from history and quarantined to `silver_quarantine/employees`.
- **DQ (ERROR):** unique `(emp_id, valid_from)`, no overlapping intervals, exactly one current version per employee, non-null keys.
- **Point-in-Time Join Condition:**
  ```sql
  ts.emp_id = emp.emp_id
  AND ts.work_date BETWEEN emp.valid_from AND emp.valid_to
  ```
  The same predicate drives the zombie-timesheet check in Silver (`work_date >= emp.termination_date` on the version valid at `work_date`).

---

## 4. Near-Duplicate Tie-Breaker Policy

All dedup uses `Window.partitionBy(key).orderBy(...)` + `row_number() = 1` (helper `spark_jobs/silver/_common.py::deduplicate`). Validation runs **before** dedup, so the first sort key is always `size(dq_reasons) ASC`: a valid copy always beats an invalid one. The remaining keys form a total order over every column that can differ, so the kept row never depends on file or partition order, and re-runs keep the same record. Superseded rows go to quarantine (`duplicate_superseded`).

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | valid first → `hours ASC` → `project_id`, `emp_id`, `work_date` | Near-duplicates differ only in `hours` (e.g. 1.75 vs 2.25); keeping the lowest valid value is the conservative billing choice |
| `expenses` | `exp_id` | valid first → `amount ASC` → `department`, `category`, `currency`, `expense_date` | Near-duplicates differ only in `amount`; lowest valid amount is conservative for cost reporting |
| `employee_surveys` | `survey_id` | valid first → `submitted_ts ASC` → `sha2(answers)` | Duplicates are exact re-submissions; the earliest submission is the canonical answer |
| `invoices` / `crm_events` / `fx_rates` | `inv_id` / `event_id` / `(rate_date, pair)` | valid first → latest `_ingested_at` → value columns | Defensive (no duplicates observed); latest ingestion wins |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

<!-- TODO: Document:
1. Baseline skewed run behavior (what went wrong / long tail task durations).
2. Skew mitigation technique implemented (e.g., Broadcast Join, Spark AQE skew join, or Key Salting — explain why and include Spark configs/salting factor).
3. Before vs. After metrics from the Spark UI / Spark History Server (`http://localhost:18080`).
4. Embed or link Spark UI screenshots saved under `docs/images/` (do not commit huge binaries if avoidable; keep compressed PNGs small).
-->

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (Your Strategy) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join (default) | <!-- TODO --> |
| **Stage Duration** | <!-- TODO --> | <!-- TODO --> |
| **Max Task Duration vs. Median** | <!-- TODO --> | <!-- TODO --> |
| **Max Shuffle Read Size per Task** | <!-- TODO --> | <!-- TODO --> |
| **Spill (Memory / Disk)** | <!-- TODO --> | <!-- TODO --> |

### Spark UI Screenshots

<!-- TODO: Add screenshots showing stage task summary / event timeline before and after optimization. -->
- **Baseline (Skewed):** `<!-- TODO: add screenshot link -->`
- **Optimized:** `<!-- TODO: add screenshot link -->`

---

## 6. Data Quality & Quarantine Architecture

Each Silver job writes all of its checks for a table to `dq_audit_results` in one call, then calls `enforce_dq_gate` (any `ERROR` failure raises `DQGateFailedError` and fails the task). Reusable checks live in `dq/checks.py`.

**Quarantine routing:** invalid rows go to `silver_quarantine/<table>` with every failed rule in `dq_reasons` and the `_batch_date`. Nothing is silently dropped.

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Silver | all Silver tables | `not_null_<pk>` | `ERROR` | Primary-key columns are never NULL | Fail task |
| Silver | all Silver tables | `unique_<pk>` | `ERROR` | PK unique within the batch (`(emp_id, valid_from)` for SCD2) | Fail task |
| Silver | `silver_employees_scd2` | `scd2_no_overlapping_intervals` | `ERROR` | Next `valid_from` > current `valid_to`; `valid_to >= valid_from` | Fail task |
| Silver | `silver_employees_scd2` | `scd2_exactly_one_current_version` | `ERROR` | One `is_current` row per `emp_id` | Fail task |
| Silver | `silver_invoices`, `silver_expenses` | `zero_null_amount_eur` | `ERROR` | No NULL `amount_eur` after FX conversion (a missing rate is a pipeline fault, so it fails rather than quarantines) | Fail task |
| Silver | `silver_fx_rates_daily` | `not_null_..._rate` | `ERROR` | Spine has 0 NULL rates | Fail task |
| Silver | every quarantining table | `quarantine_ratio` | `WARN` | Validation failures / distinct rows > 8% | Log, continue |
| Silver | timesheets, expenses, invoices, survey responses | `duplicate_rate` | `WARN` | Superseded duplicates / bronze rows > 5% | Log, continue |
| Silver | `silver_invoices` | `orphan_project_id_rate` | `WARN` | Orphan invoices / bronze rows > 2% (~1% observed) | Log, continue |
| Silver | `silver_timesheets` | `zombie_timesheet_count` | `WARN` | Any `work_date >= termination_date` row | Log, continue |
| Silver | `silver_survey_answers` | `score_out_of_range_rate` | `WARN` | Out-of-bounds answers > 1% | Log, continue |
| Silver | `silver_survey_answers` | `missing_written_comment_rate` | `WARN` | Blank `written_answer` > 2% (flagged `has_written_comment = false`, not quarantined) | Log, continue |
| Silver | `silver_fx_rates_daily` | `stale_forward_filled_rate` | `WARN` | Any rate carried forward ≥ 4 days (a missing weekday file) | Log, continue |
| Silver | `silver_crm_events` | `skewed_key_share_vip_corp_001` | `WARN` | Informational: `VIP_CORP_001` share > 60% (~45% expected) | Log, continue |
| Gold | all marts | `not_null_<grain>` / `unique_<grain>` | `ERROR` | Grain columns non-null and unique | Fail task |
| Gold | `gold_project_profitability` | `labor_cost_point_in_time_complete` | `ERROR` | Every Silver timesheet finds an SCD2 version on `work_date` (no un-costed hours) | Fail task |
| Gold | `gold_project_profitability` | `range_billable_hours`, `range_labor_cost_eur` | `ERROR` | `>= 0` | Fail task |
| Gold | `gold_department_finance` | `range_total_expense_eur`, `range_billable_utilization_pct` | `ERROR` | `>= 0` | Fail task |
| Gold | `gold_department_finance` | `not_null_avg_headcount` | `WARN` | Spend in a department-month with no active employee | Log, continue |
| Gold | `gold_client_engagement` | `events_reconcile_with_silver` | `ERROR` | `sum(event_count)` = Silver event rows | Fail task |
| Gold | `gold_hr_enps_analytics` | `range_enps_score`, `range_*_attrition_rate` | `ERROR` | eNPS in `[-100, 100]`, rates in `[0, 100]` | Fail task |
| Gold | `gold_hr_enps_analytics` | `respondents_reconcile_with_silver` | `ERROR` | Every Silver response lands in a cell | Fail task |
| Gold | `gold_hr_enps_drivers` | `range_avg_score` | `ERROR` | Driver averages in `[1, 5]` | Fail task |
| Gold | `gold_employee_churn_features` | `no_terminated_employee_in_population` | `ERROR` | Leakage guard: nobody terminated on/before the cut is in the snapshot | Fail task |
| Gold | `gold_employee_churn_features` | `label_present_when_horizon_observed` | `ERROR` | `churned_within_quarter` non-NULL once the 90-day horizon is fully loaded | Fail task |
| Gold | `gold_employee_churn_features` | `range_compa_ratio`, `range_avg_daily_hours`, `range_enps_score` | `ERROR` | `> 0`, `[0, 24]`, `[0, 10]` | Fail task |
| <!-- TODO: Bronze gate --> | | | | | |

**Observed on the 14-day slice:** all `ERROR` checks pass. WARN fires daily for the timesheet quarantine ratio (~19% of distinct entries invalid) and for timesheet/expense duplicate rates (~9%). These are genuine source issues, so the warnings are the intended signal.

> **Dataset drift vs. `SANITY_CHECKS.md`:** distinct-key counts match exactly (33,051 timesheets, 6,552 expenses, 746 surveys, 43 orphan invoices, 42,507 CRM events / 19,151 VIP, 84 FX rows). Duplicate and anomaly counts in the downloaded landing files are about 2× the documented ones (e.g. 36,368 raw timesheets vs 34,675; 441 European `issued_at` strings vs 211), verified directly on the raw files. Silver reconciles exactly against the actual data.

## 6a. Gold Layer Design

All marts read only Silver, take employee attributes **point-in-time** from `silver_employees_scd2`, store additive counts/sums next to every ratio (so dashboards can roll up without averaging percentages), and return NULL instead of dividing by zero. Shared helpers: `spark_jobs/gold/_common.py`.

| Mart | Grain | Key definitions |
| :--- | :--- | :--- |
| `gold_project_profitability` | `(project_id, year_month)` | Revenue by `issued_date` month (credit notes kept negative); labor = `hours × hourly_rate_eur` valid on `work_date`; revenue and labor months full-outer-joined; `budget_utilization_pct` = **cumulative** labor cost to date ÷ `budget_eur` (budget burn). `gold_project_summary` = lifetime totals per project. |
| `gold_department_finance` | `(department, category, year_month)` | Expenses by `expense_date` month. Department-month workforce metrics are repeated on each category row: `avg_headcount` (average daily active employees), `capacity_hours` (active weekdays × 8h), `billable_hours` (timesheets attributed to the employee's department on `work_date`), `billable_utilization_pct`. |
| `gold_client_engagement` | `(client_id, client_tier, event_type, event_date)` | `event_count`, `avg_api_latency_ms` (`api_call` only), `api_error_count` (5xx), `critical_ticket_count`, `pipeline_arr_delta_eur` and probability-`weighted_arr_delta_eur` (`contract_renewal`). The VIP skew is harmless here because partial aggregation collapses the hot key before the shuffle. |
| `gold_hr_enps_analytics` | `(department, seniority_level, work_mode, survey_wave)` | Attributes as of `survey_date`; promoter/passive/detractor counts and `enps_score`; `avg_q02_*`..`avg_q10_*`; attrition cohort = active on the wave's first day, leavers = cohort `termination_date` in `[wave_start, next_wave_start)` split by `churn_type` (`attrition_window_days` exposes the window length; the last wave runs to the latest loaded date, so compare rates per window day); `response_rate_pct`. `gold_hr_enps_drivers` holds the same drivers in long format (`answer_count`, `score_sum`, `avg_score`). |
| `gold_employee_churn_features` | `(emp_id, snapshot_date)` | See below. |

**Churn feature table (leakage control).** Default cut `2026-01-17` (day 17, right after Wave 1); `--cut-date` adds snapshots for out-of-time evaluation on the holdout.
- **Population:** employees whose SCD2 version valid on the cut is active.
- **Features:** all from data available on the cut:
  - attributes and `compa_ratio` (rate ÷ the `(department, seniority_level)` median among the cut-date population)
  - `tenure_years`, and `months_since_promotion` (falls back to hire date if never promoted)
  - 17-day timesheet window (`work_date` and `_batch_date` ≤ cut): `avg_daily_hours`, `weekend_work_days`, …
  - latest survey response on or before the cut: `enps_score`, `q02_*`..`q10_*`; non-respondents keep NULLs plus `responded_survey = false`
- **Target:** `churned_within_quarter` = termination in `(cut, cut + 90 days]`. It stays **NULL, not 0**, until the horizon is fully loaded (`label_complete`); termination data is used only for the label.

**Validated on the 200-day dataset** (Gold rebuilt for `2026-07-19`, each KPI recomputed independently from Silver in Spark SQL):

| Check | Gold | Independent from Silver |
| :--- | ---: | ---: |
| Net revenue / credit notes (EUR) | 354,424,355 / −43,876,148 | identical |
| Labor cost, point-in-time (EUR) | 60,758,511 | 60,758,509 (per-month rounding); the *current* rate would give 60,916,945 |
| Expenses (EUR) | 31,845,317 | identical |
| Company eNPS wave 1 / wave 2 (cell roll-up) | −68.0 / −69.5 | identical |
| Leavers attributed to waves | 113 | 113 terminated employees in SCD2 |
| CRM events / `VIP_CORP_001` share | 601,497 / 45.03% | `SANITY_CHECKS.md`: 45.05% |

Churn snapshot `2026-01-17`: 1,200 employees, 40 churned within 90 days (35 voluntary, 5 involuntary), label complete, 82.5% Wave-1 response rate. The features carry plausible signal: churn is 4.2% among detractors vs 0% among promoters, and 7.1% for `compa_ratio < 0.9` vs 0.7% above 1.1.

Data observations (source properties, not defects): 395 of 800 projects have cumulative labor above budget (median burn 97%); company gross margin is 82.9%.

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->
