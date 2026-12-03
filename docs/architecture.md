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
| **Gold (date-grained marts)** (`gold_project_profitability`, `gold_department_finance`, `gold_client_engagement`) | `lakehouse/gold/<table>` | `year_month` / `year_month` / `event_date` | Months/days touched by the batch's Silver rows (+ the batch's own month/day) are recomputed from **all** Silver history and replaced via `replaceWhere <col> IN (...)`; `--full-refresh` overwrites everything |
| **Gold (snapshot marts)** (`gold_project_profitability_summary`, `gold_hr_enps_analytics`, `gold_hr_survey_comments`, `gold_employee_churn_features`) | `lakehouse/gold/<table>` | None | Small; rebuilt from Silver and overwritten each run (attrition windows / churn labels mature with the Silver watermark) |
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
| Gold | all Gold tables | `expected_schema`, `not_null_<grain>`, `unique_<grain>` | `ERROR` | Column names/types as documented; grain keys non-null and unique | Fail task |
| Gold | `gold_project_profitability` | `unpriced_timesheet_rows` | `ERROR` | Every Silver timesheet finds an SCD2 rate valid on its `work_date` | Fail task |
| Gold | profitability, department finance, client engagement, HR eNPS | `reconcile_*` | `ERROR` | Silver total = Gold total for the recomputed slice (hours, labor cost, net revenue, expense count/EUR, event count, ARR, respondents; tolerance = cent rounding) | Fail task |
| Gold | HR eNPS / churn / profitability / client engagement | `range_*` | `ERROR` | eNPS ∈ [−100, 100]; attrition rates ∈ [0, 1]; Q02–Q10 averages ∈ [1, 5]; avg daily hours ∈ [0, 24]; hours, costs, latency ≥ 0 | Fail task |
| Gold | `gold_employee_churn_features` | `terminated_before_snapshot`, `final_label_not_null` | `ERROR` | Leakage guard: no employee who left on/before the snapshot; a final label is never NULL | Fail task |
| Gold | department finance / HR eNPS / churn / profitability | `range_*`, `not_null_*` | `WARN` | Utilization > 150%, response rate > 100%, compa-ratio outside [0.2, 5], missing project attributes | Log, continue |
| <!-- TODO: Bronze gate --> | | | | | |

**Observed on the 14-day slice:** all `ERROR` checks pass. WARN fires daily for the timesheet quarantine ratio (~19% of distinct entries invalid) and for timesheet/expense duplicate rates (~9%). These are genuine source issues, so the warnings are the intended signal.

> **Dataset drift vs. `SANITY_CHECKS.md`:** distinct-key counts match exactly (33,051 timesheets, 6,552 expenses, 746 surveys, 43 orphan invoices, 42,507 CRM events / 19,151 VIP, 84 FX rows). Duplicate and anomaly counts in the downloaded landing files are about 2× the documented ones (e.g. 36,368 raw timesheets vs 34,675; 441 European `issued_at` strings vs 211), verified directly on the raw files. Silver reconciles exactly against the actual data.

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->

---

## 8. Gold Layer Design

All Gold jobs live in `spark_jobs/gold/` (shared helpers in `_common.py`), read **only Silver**, and write their DQ results to `dq_audit_results` with `layer = 'gold'` before the hard gate runs. The KPI formulas follow `SANITY_CHECKS.md` §2.

| Table | Grain | Highlights |
| :--- | :--- | :--- |
| `gold_project_profitability` | `(project_id, year_month)` | Revenue by `issued_date` month: positive invoices vs. negative credit notes, `net_revenue_eur`. Labor by `work_date` month: `labor_cost_eur = Σ hours × hourly_rate_eur`, with the rate taken from the SCD2 version valid on `work_date` (broadcast range join). `gross_margin_pct` is NULL when net revenue = 0. |
| `gold_project_profitability_summary` | `project_id` | Lifetime totals for **every** project (inactive ones included), cumulative budget burn, `remaining_budget_eur`, `is_over_budget`. |
| `gold_department_finance` | `(department, category, year_month)` | Expenses per category. `dept_*` columns are department-level (repeated per category, never summed): average daily headcount from an SCD2 daily roster, capacity = 8 h × active weekday, billable utilization from point-in-time department attribution of hours. |
| `gold_client_engagement` | `(client_id, client_tier, event_type, event_date)` | Event count, API latency (`api_call` only), critical tickets, pipeline ARR (raw / probability-weighted / closed-won). Amount columns are 0 rather than NULL, so they stay additive. |
| `gold_hr_enps_analytics` | `(department, seniority_level, work_mode, survey_wave)` | Latest response per employee per wave. eNPS = (promoters − detractors) / respondents × 100. Q02–Q10 averages. Snapshot headcount, response rate, voluntary/involuntary attrition within 90 days after the wave snapshot. Promoter/passive/detractor counts let the dashboard re-aggregate exactly. |
| `gold_hr_survey_comments` | `(survey_id, question_id)` | Non-blank written answers + overall comments with segment attributes and `enps_category`, **without `emp_id`** (anonymized for the dashboard). |
| `gold_employee_churn_features` | `(emp_id, survey_wave)` | Point-in-time ML table, one snapshot per closed survey wave (Wave 1 → **day 17 = 2026-01-17**). See below. |

**Silver watermark:** the latest processed `_batch_date` of `silver_timesheets`. Open-ended SCD2 versions are clipped to it when building rosters, attrition windows and labels, so a Gold run never assumes facts Silver has not seen yet.

**Survey-wave snapshots:** the snapshot day is the day after the wave's last drop. A wave is *closed* once Silver has processed that day (no further answers can arrive for it). Outcomes are observed in `(snapshot, snapshot + 90 d]`, clipped to the watermark (`attrition_observed_until`, `label_is_final`).

**Churn feature leakage controls:**
- Population = employees active on the snapshot day. Attributes come from the SCD2 version valid that day, so a later raise, promotion or department move is invisible.
- `compa_ratio` divides by the median rate of the active peers in the same `(department, seniority_level)` **on that day**. Employees who already left are excluded from the median.
- Timesheet features cover the 17 days ending on the snapshot **and** only rows with `_batch_date ≤ snapshot` (late arrivals are excluded).
- Survey features come only from the snapshot's own wave.
- Label `churned_within_quarter`: 1 if the first `termination_date` falls in `(snapshot, snapshot + 90 d]`; 0 once that window is fully observed; NULL until then. `label_churn_type` is for analysis only and is never a feature.
- Enforced by the ERROR checks `terminated_before_snapshot` and `final_label_not_null`, and by unit tests covering a post-snapshot raise, a post-snapshot timesheet and a late-arriving timesheet.
- `WHERE survey_wave = 1` gives the specified day-17 table. Later waves (Wave 2, and waves in the 70-day holdout) give out-of-time evaluation snapshots built by the same code.

**Skew in Gold:** `gold_client_engagement` aggregates the skewed `VIP_CORP_001` key without salting. Hash aggregation pre-aggregates map-side, so each input partition sends at most one partial row per group to the shuffle. The skew-sensitive enrichment join is handled in Silver (section 5).
