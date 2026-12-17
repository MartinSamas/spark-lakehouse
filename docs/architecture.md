# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

Airflow (`medallion_daily_pipeline`, one run per `batch_date`) drives every arrow below. Each Spark job writes its own checks to `dq_audit_results`, and a central gate (`dq/gates.py`) between layers blocks promotion when any `ERROR` check fails.

```mermaid
flowchart LR
    subgraph LZ["Landing zone (data/landing, R2 download)"]
        L1["Daily: employees, timesheets, invoices,<br/>expenses, crm_events, fx_rates (weekdays),<br/>employee_surveys (waves only)"]
        L2["Full loads: clients, projects,<br/>survey_questions"]
    end
    subgraph BR["Bronze (Delta, raw + _batch_date/_ingested_at/_source_file)"]
        B["10 tables, replaceWhere per _batch_date<br/>JSON: _corrupt_record kept"]
    end
    subgraph SV["Silver (Delta, conformed)"]
        SD["Dimensions (rebuilt from all Bronze):<br/>silver_clients, silver_projects,<br/>silver_employees_scd2, silver_fx_rates_daily"]
        SF["Facts (per _batch_date):<br/>silver_timesheets, silver_invoices, silver_expenses,<br/>silver_crm_events, silver_survey_responses/answers"]
        Q["silver_quarantine/*<br/>dq_reasons[] + duplicate_superseded"]
    end
    subgraph GD["Gold (Delta, rebuilt from all Silver)"]
        G1["gold_project_profitability + _summary"]
        G2["gold_department_finance"]
        G3["gold_client_engagement"]
        G4["gold_hr_enps_analytics + _drivers<br/>+ gold_hr_survey_comments"]
        G5["gold_employee_churn_features<br/>(snapshot_date)"]
    end
    LZ --> B --> GB{{"dq_bronze_gate"}}
    GB --> SD --> SF
    SF -. invalid / duplicate rows .-> Q
    SF --> GS{{"dq_silver_gate"}}
    GS --> G1 & G2 & G3 & G4 & G5 --> GG{{"dq_gold_gate"}}
    GG --> R["refresh_reporting_layer<br/>(last_refresh.json)"]
    R --> UI["Streamlit + DuckDB delta_scan<br/>4 views: Finance, HR/eNPS, CRM, DQ health"]
    A[("dq/dq_audit_results")]
    B & SD & SF & G1 & GB & GS & GG -.-> A
    A -.-> UI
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
| **Gold marts** (`gold_project_profitability`, `gold_project_summary`, `gold_department_finance`, `gold_client_engagement`, `gold_hr_enps_analytics`, `gold_hr_enps_drivers`, `gold_hr_survey_comments`) | `lakehouse/gold/<table>` | None (small aggregates) | Rebuilt from **all** Silver and overwritten: idempotent, and re-running an old date never shrinks a mart |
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

`VIP_CORP_001` accounts for **45.03%** of all `crm_events` rows (270,855 of 601,497 over the 200-day dataset), so any shuffle keyed on `client_id` sends nearly half the data to a single task.

**Method.** `scripts/skew_benchmark.py` parses all 200 days of Bronze `crm_events` once (cached), then runs the Silver enrichment join (`join_clients` in `transform_crm_events.py`) against `silver_clients` under each strategy, forcing full execution with the `noop` sink. It reads the join stage's task metrics from the Spark REST API (`/api/v1/.../taskSummary`). Every run uses `spark.sql.shuffle.partitions = 32` and `local[4]`; each strategy runs twice and the second (warm) run is reported. Raw results are written to `lakehouse/skew_benchmark.json`.

1. **Baseline (`sort_merge`, AQE off):** the shuffle hash-partitions on `client_id`, so the VIP partition (26 MB) lands in one task while the median task reads 1.1 MB. That task runs about 20× longer than the median and is the only one that spills (80 MB memory / 14 MB disk). That long tail is the stage's critical path.
2. **Mitigations compared:**
   - **AQE skew join (`aqe_skew`):** Spark splits partitions larger than 3× the median into `advisoryPartitionSizeInBytes` chunks. The defaults (256 MB threshold, 64 MB chunks) never trigger at this data size, so the benchmark lowers them to 1 MB / 2 MB. The hot partition is split into 7 tasks (32 → 38).
   - **Key salting (`salted`):** each event gets `salt = pmod(xxhash64(event_id), 16)` and the client dimension is replicated 16×; the join key becomes `(client_id, salt)`. This works on any Spark version and for dimensions too large to broadcast, at the cost of 16× dimension rows.
   - **Broadcast join (`broadcast`), the production choice:** `silver_clients` is 300 rows, so broadcasting it removes the shuffle on the skewed key entirely. The join runs map-side inside the input tasks.
3. **Why broadcast in production:** the dimension is tiny and stable, so broadcasting is the simplest, fastest and most robust option, with no threshold tuning and no data replication. Salting and AQE are kept as selectable strategies (`--strategy`) in case the dimension ever outgrows `spark.sql.autoBroadcastJoinThreshold`.

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (`sort_merge`) | AQE skew join | Key salting | **Broadcast (production)** |
| :--- | :---: | :---: | :---: | :---: |
| **Strategy / Config** | Sort-merge join, AQE off | `skewJoin.enabled`, threshold 1 MB, factor 3, advisory 2 MB | 16 salt buckets, merge hint | `F.broadcast(silver_clients)` |
| **Join stage duration** | 536 ms | 323 ms | 297 ms | 169 ms |
| **Tasks in join stage** | 32 | 38 | 32 | 7 (no shuffle) |
| **Max Task Duration vs. Median** | 399 / 20 ms (**19.9×**) | 81 / 21 ms (3.9×) | 66 / 23 ms (2.9×) | 103 / 81 ms (1.3×) |
| **Max Shuffle Read Size per Task** | **26.07 MB** (median 1.09) | 4.26 MB (median 1.1) | 4.66 MB (median 1.28) | 0 MB |
| **Spill (Memory / Disk)** | **79.69 / 14.15 MB** | 0.0 / 0.0 MB | 0.0 / 0.0 MB | 0.0 / 0.0 MB |

Absolute times are small because the full 200-day CRM history fits in memory on a laptop; the **ratios** (straggler vs. median, hot-partition size, spill) are what scale with data volume.

### Spark UI Screenshots

The benchmark's event log is in the History Server (`docker compose up -d spark-history` → `http://localhost:18080`, application `local-1797517073119`; each run is labelled `skew-benchmark <strategy> run <n>` in the Jobs tab). Capture the join stage's **Summary Metrics** and **Event Timeline** for `sort_merge` run 2 and `broadcast` run 2 and save them as small PNGs:

- **Baseline (Skewed):** `docs/images/skew_sort_merge.png` <!-- TODO: capture screenshot -->
- **Optimized:** `docs/images/skew_broadcast.png` <!-- TODO: capture screenshot -->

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
| Bronze gate | `employees`, `timesheets`, `invoices`, `expenses`, `crm_events` | `non_empty_partition` | `ERROR` | Mandatory daily partition has rows | Fail `dq_bronze_gate` |
| Bronze gate | `fx_rates` | `non_empty_partition` (weekend-aware) | `ERROR` | Rows on weekdays; empty Saturday/Sunday allowed | Fail `dq_bronze_gate` |
| Bronze gate | all daily tables | `not_null__batch_date__ingested_at__source_file` | `ERROR` | Technical metadata populated | Fail `dq_bronze_gate` |
| Bronze gate | JSON tables | `corrupt_json_records` | `WARN` | `_corrupt_record IS NULL` | Log |
| Bronze gate | `clients`, `projects` / `survey_questions` | `full_load_present` / `row_count_eq_10` | `ERROR` | Reference snapshot loaded (10 questions) | Fail `dq_bronze_gate` |
| Silver gate | every Silver job | `job_audit_present_and_passing` | `ERROR` | Each job wrote audit rows for this batch, none `FAIL` | Fail `dq_silver_gate` |
| Silver gate | Silver facts | `unique_across_all_batches_<key>` | `ERROR` | PK unique over **all** partitions (backfill / re-run guard) | Fail `dq_silver_gate` |
| Silver gate | Silver facts | `bronze_reconciles_silver_plus_quarantine` | `ERROR` | Bronze rows = Silver + quarantine rows for the batch (zero loss) | Fail `dq_silver_gate` |
| Gold gate | every Gold table | `job_audit_present_and_passing`, `non_empty` | `ERROR` | Mart rebuilt and audited for this batch, has rows | Fail `dq_gold_gate` |
| Gold gate | `gold_project_profitability` / `gold_department_finance` | `net_revenue_eur_reconciles_with_silver_invoices` / `total_expense_eur_reconciles_with_silver_expenses` | `ERROR` | Gold totals = Silver totals (± cent rounding) | Fail `dq_gold_gate` |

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

**DAG** `dags/medallion_daily_dag.py` (`medallion_daily_pipeline`): `@daily` from 2026-01-01, `catchup=False`, every task parameterized by `{{ ds }}` (→ `--batch-date`) and `{{ run_id }}` (→ audit `run_id`), so scheduled runs, manual triggers and `airflow dags backfill` follow one code path.

```text
sense_landing_files → bronze_ingest (5 parallel) → dq_bronze_gate
  → silver_transform: clients → projects ─┬→ timesheets ← employees_scd2 → surveys
                      clients → crm_events └→ invoices_expenses ← fx_rates
  → dq_silver_gate → gold_marts (5 parallel) → dq_gold_gate → refresh_reporting_layer
```

| Concern | Choice | Why |
| :--- | :--- | :--- |
| Landing sensor | `PythonSensor`, `mode="reschedule"`, poke 5 min, timeout 6 h | Checks every daily folder for `ds` plus the full loads; skips `fx_rates` on Saturdays/Sundays. Reschedule mode frees the worker slot while waiting. |
| Concurrency | `max_active_runs=1`, `max_active_tasks=2`, `--total-executor-cores 1` per submit | Silver dimensions rebuild from all of Bronze, so dates must run in order. The local worker has 2 cores, so at most 2 Spark apps run at once instead of starving each other. |
| Retries / timeouts | Spark tasks: 2 retries, 2 min apart, 30 min `execution_timeout`; DQ gates and the sensor: 0 retries | Retries absorb transient cluster/IO errors. A failed data check is deterministic, so retrying it would only delay the alert. |
| Failure handling | `on_failure_callback` logs dag/task/date/run/try/error; a gate raises `DQGateFailedError` | Downstream layers never run on a bad batch. The failing checks are in `dq_audit_results` and the task log. |
| Idempotency | Bronze/Silver facts `replaceWhere` per date; dimensions and Gold rebuilt from all upstream data | Re-running or backfilling any date converges to the same tables (verified by fingerprinting). |
| Gold refresh | Full rebuild of each mart from all Silver every run, then the gold gate | Marts are small aggregates; a full rebuild cannot drift, and a re-run of an old date never shrinks a mart. The churn table instead keeps one partition per `snapshot_date`. |

**Backfill** (e.g. the 200-day dataset): `airflow dags backfill medallion_daily_pipeline -s 2026-01-01 -e 2026-07-19`. With `max_active_runs=1` the dates run in order. `scripts/run_pipeline.py` runs the same jobs in one Spark session, which is faster for a first bulk load (see the runbook).

**Reporting.** `refresh_reporting_layer` checks that the required Gold tables exist and writes `lakehouse/reporting/last_refresh.json` (batch date, run id, each Gold table's Delta version). The Streamlit app (`reporting/app.py`) reads Delta directly with DuckDB's `delta` extension (`delta_scan('<path>')`), with no Spark and no copy. `reporting.db.query()` resolves only `gold_*` and `dq_*` table names, so the UI cannot read Bronze or Silver. Query results are cached for 5 minutes and keyed on the refresh marker, so a new pipeline run invalidates the cache. All ratios on screen are recomputed from the additive Gold counts and sums, so any filter combination rolls up correctly.

| View | Source | Content |
| :--- | :--- | :--- |
| 1. Finance & Profitability | `gold_project_profitability`, `gold_project_summary`, `gold_department_finance` | Net revenue vs. credit notes, point-in-time labor cost and margin by month; top/bottom 10 projects by margin; budget-burn distribution; expenses by department × category with headcount, cost per head and utilization |
| 2. HR, Attrition & eNPS | `gold_hr_enps_analytics`, `gold_hr_enps_drivers`, `gold_employee_churn_features`, `gold_hr_survey_comments` | Company eNPS by wave, eNPS by department, Q02–Q10 drivers, attrition by department / `work_mode`, 90-day churn by `compa_ratio` bucket, anonymous comments filterable by wave, department, work mode, eNPS category and text |
| 3. CRM Engagement | `gold_client_engagement` | Events by tier × `event_type`, `VIP_CORP_001` share (KPI and weekly trend), event-weighted API latency, critical tickets per week, top clients |
| 4. Pipeline & DQ Health | `dq_audit_results` | Daily rows ingested vs. quarantined (from the Silver `duplicate_rate` / `quarantine_ratio` audit counts), PASS/WARN/FAIL history per batch, non-passing checks by rule and table, latest run per layer |

---

## 8. Bonus: Churn Model (Spark MLlib)

`spark_jobs/ml/train_churn_model.py` trains on `gold_employee_churn_features` and writes `gold_churn_model_metrics` and `gold_churn_feature_importance`, which the HR view shows.

**Out-of-time, leak-free split.** Snapshots are repeated cuts of the same workforce, so a random split would put the same person on both sides. The trainer uses the latest labelled snapshot as the test set and trains only on snapshots whose label was fully known on that date (`snapshot_date + horizon_days ≤ test_cut`). A closer training snapshot would leak: someone leaving after the test cut would be a positive in both sets. With the 200-day data this means training on the `2026-01-17` cut (1,200 employees, 40 churned within 90 days) and testing on the `2026-04-20` cut (1,157 employees, 70 churned), the last cut whose 90-day horizon is fully loaded. Once the 70-day holdout is loaded, later cuts (up to `2026-06-29`) become available the same way.

**Features:** every Gold feature except identifiers, labels and snapshot bookkeeping. `department`, `seniority_level` and `work_mode` are one-hot encoded. NULL survey answers (non-respondents) are median-imputed, with `responded_survey` kept as a feature.

| Model | ROC-AUC | PR-AUC | Test base rate |
| :--- | ---: | ---: | ---: |
| Logistic regression (L2, standardized) | **0.830** | **0.301** | 0.061 |
| Gradient-boosted trees (depth 3, 60 iterations) | 0.803 | 0.182 | 0.061 |

PR-AUC is about 5× the base rate. The linear model wins, which is expected with only 40 training positives.

| Rank | Logistic regression (standardized coefficient) | Gradient-boosted trees (importance) |
| ---: | :--- | :--- |
| 1 | `months_since_promotion` +0.24 | `compa_ratio` 0.122 |
| 2 | `compa_ratio` −0.21 | `months_since_promotion` 0.094 |
| 3 | `q05_career_growth` −0.19 | `avg_daily_hours` 0.080 |
| 4 | `enps_score` −0.17 | `total_hours` 0.070 |
| 5 | `q02_work_life_balance` −0.16 | `distance_km` 0.069 |
| 6 | `work_mode=Onsite` +0.14 | `hourly_rate_eur` 0.066 |
| 7 | `weekend_work_days` +0.11 | `tenure_years` 0.053 |
| 8 | `distance_km` +0.11 | `department=Sales` 0.045 |

Both models tell the same story, and it matches the survey comments: people leave when promotions stall and pay falls below their peers, with low career-growth and work-life-balance scores, onsite work, long commutes and weekend work as further risk factors.
