"""Unit & integration tests for the Gold marts and Gold DQ checks.

Pure builder functions are tested on tiny hand-computed Silver frames; one integration test
runs every Gold job twice against a temporary lakehouse to prove idempotency and auditing.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from dq.checks import check_reconciliation, check_value_range
from spark_jobs.gold import (
    build_client_engagement,
    build_department_finance,
    build_employee_churn_features,
    build_hr_enps_analytics,
    build_project_profitability,
)
from spark_jobs.gold._common import survey_wave_calendar
from spark_jobs.gold.build_client_engagement import build_client_engagement as client_mart
from spark_jobs.gold.build_department_finance import build_department_finance as dept_mart
from spark_jobs.gold.build_employee_churn_features import (
    build_employee_churn_features as churn_mart,
)
from spark_jobs.gold.build_hr_enps_analytics import build_hr_enps_analytics as enps_mart
from spark_jobs.gold.build_hr_enps_analytics import build_survey_comments
from spark_jobs.gold.build_project_profitability import (
    build_project_profitability as profit_mart,
)
from spark_jobs.gold.build_project_profitability import build_project_summary

D = date.fromisoformat
OPEN = D("9999-12-31")
DQ = dict(run_id="t", batch_date="2026-01-05", layer="gold", table_name="t")

SCD2_DDL = (
    "emp_id string, full_name string, hire_date date, department string, role string, "
    "hourly_rate_eur double, is_active boolean, termination_date date, churn_type string, "
    "seniority_level string, work_mode string, manager_id string, last_promotion_date date, "
    "distance_km double, valid_from date, valid_to date, is_current boolean"
)
TS_DDL = (
    "ts_id string, emp_id string, project_id string, work_date date, hours double, "
    "is_weekend boolean, _batch_date date"
)
INV_DDL = (
    "inv_id string, client_id string, project_id string, amount double, currency string, "
    "issued_date date, paid_date date, is_credit_note boolean, is_paid boolean, "
    "amount_eur double, _batch_date date"
)
EXP_DDL = (
    "exp_id string, department string, category string, amount_eur double, "
    "expense_date date, _batch_date date"
)
PROJ_DDL = "project_id string, client_id string, budget_eur double, status string"
CLIENT_DDL = "client_id string, client_name string, tier string"
CRM_DDL = (
    "event_id string, client_id string, client_name string, client_tier string, "
    "event_type string, event_date date, latency_ms bigint, is_critical_ticket boolean, "
    "arr_delta_eur double, probability double, stage string, _batch_date date"
)
RESP_DDL = (
    "survey_id string, emp_id string, submitted_ts timestamp, survey_date date, "
    "survey_wave int, enps_score bigint, enps_category string, overall_comment string, "
    "has_overall_comment boolean, _batch_date date"
)
ANS_DDL = (
    "survey_id string, emp_id string, question_id string, dimension string, "
    "numeric_score bigint, written_answer string, has_written_comment boolean, "
    "survey_date date, survey_wave int, _batch_date date"
)


def _emp(
    emp_id: str,
    valid_from: str,
    valid_to: str | None = None,
    *,
    dept: str = "Engineering",
    rate: float = 50.0,
    active: bool = True,
    term: str | None = None,
    churn: str | None = None,
    seniority: str = "Mid",
    mode: str = "Remote",
    manager: str | None = None,
    hire: str = "2020-01-01",
    promo: str = "2024-01-01",
) -> tuple:
    end = D(valid_to) if valid_to else OPEN
    return (
        emp_id, f"Name {emp_id}", D(hire), dept, "Engineer", rate, active,
        D(term) if term else None, churn, seniority, mode, manager, D(promo), 12.5,
        D(valid_from), end, end == OPEN,
    )  # fmt: skip


def _ts(ts_id: str, emp: str, project: str, work: str, hours: float, batch: str | None = None):
    work_date = D(work)
    return (ts_id, emp, project, work_date, hours, work_date.weekday() >= 5, D(batch or work))


def _response(survey_id, emp, day, wave, score, comment=None, batch=None):
    category = "Promoter" if score >= 9 else "Passive" if score >= 7 else "Detractor"
    ts = f"{day} 10:00:00"
    return (
        survey_id, emp, ts, D(day), wave, score, category, comment, comment is not None,
        D(batch or day),
    )  # fmt: skip


def _answer(survey_id, emp, day, wave, qid, score, text=None):
    return (survey_id, emp, qid, "dim", score, text, text is not None, D(day), wave, D(day))


def _event(
    event_id: str,
    client: str,
    event_type: str,
    *,
    latency: int | None = None,
    critical: bool = False,
    arr: float | None = None,
    prob: float | None = None,
    stage: str | None = None,
    day: str = "2026-01-02",
) -> tuple:
    name, tier = ("VIP", "Enterprise") if client == "VIP_CORP_001" else (f"Name {client}", "Gold")
    return (
        event_id, client, name, tier, event_type, D(day), latency, critical, arr, prob, stage,
        D(day),
    )  # fmt: skip


def _responses(spark, rows):
    """Survey responses; `submitted_ts` is given as a string and parsed here."""
    ddl = RESP_DDL.replace("submitted_ts timestamp", "_ts string")
    df = spark.createDataFrame(rows, ddl)
    return df.withColumn("submitted_ts", F.to_timestamp("_ts")).drop("_ts")


def _by(df, *keys) -> dict:
    return {tuple(r[k] for k in keys) if len(keys) > 1 else r[keys[0]]: r for r in df.collect()}


# --------------------------------------------------------------------------- profitability


@pytest.fixture()
def finance_inputs(spark):
    scd2 = spark.createDataFrame(
        [_emp("E1", "2026-01-01", "2026-01-14", rate=50.0), _emp("E1", "2026-01-15", rate=60.0)],
        SCD2_DDL,
    )
    timesheets = spark.createDataFrame(
        [
            _ts("T1", "E1", "P1", "2026-01-10", 8.0),
            _ts("T2", "E1", "P1", "2026-01-20", 8.0),
            _ts("T3", "E1", "P1", "2026-02-02", 4.0),
        ],
        TS_DDL,
    )
    invoices = spark.createDataFrame(
        [
            ("I1", "C1", "P1", 2000.0, "EUR", D("2026-01-31"), D("2026-02-05"), False, True,
             2000.0, D("2026-01-31")),
            ("I2", "C1", "P1", -300.0, "EUR", D("2026-01-31"), None, True, False,
             -300.0, D("2026-01-31")),
            ("I3", "C1", "P2", 500.0, "EUR", D("2026-01-15"), None, False, False,
             500.0, D("2026-01-15")),
        ],
        INV_DDL,
    )  # fmt: skip
    projects = spark.createDataFrame(
        [
            ("P1", "C1", 10000.0, "Active"),
            ("P2", "C1", 0.0, "Active"),
            ("P3", "C1", 5.0, "Planned"),
        ],
        PROJ_DDL,
    )
    clients = spark.createDataFrame([("C1", "Client One", "Gold")], CLIENT_DDL)
    return timesheets, invoices, scd2, projects, clients


def test_project_profitability_point_in_time_cost_credit_notes_and_safe_margin(
    spark, finance_inputs
) -> None:
    timesheets, invoices, scd2, projects, clients = finance_inputs
    rows = _by(
        profit_mart(timesheets, invoices, scd2, projects, clients), "project_id", "year_month"
    )

    jan = rows[("P1", "2026-01")]
    # 8h before the raise at 50 EUR + 8h after it at 60 EUR (point-in-time rate per work_date).
    assert jan["billable_hours"] == 16.0
    assert jan["labor_cost_eur"] == 880.0
    assert (jan["invoiced_revenue_eur"], jan["credit_notes_eur"]) == (2000.0, -300.0)
    assert jan["net_revenue_eur"] == 1700.0
    assert jan["gross_margin_eur"] == 820.0
    assert jan["gross_margin_pct"] == 48.24
    assert jan["budget_utilization_pct"] == 8.8
    assert (jan["invoice_count"], jan["credit_note_count"], jan["contributor_count"]) == (1, 1, 1)
    assert jan["open_receivables_eur"] == 0.0  # the credit note is unpaid but not a receivable
    assert (jan["client_name"], jan["client_tier"]) == ("Client One", "Gold")

    feb = rows[("P1", "2026-02")]  # hours, no invoices: margin % must be NULL, not a crash
    assert (feb["labor_cost_eur"], feb["net_revenue_eur"]) == (240.0, 0.0)
    assert feb["gross_margin_pct"] is None
    assert feb["gross_margin_eur"] == -240.0

    p2 = rows[("P2", "2026-01")]  # invoices, no hours; zero budget -> NULL utilization
    assert (p2["billable_hours"], p2["labor_cost_eur"]) == (0.0, 0.0)
    assert (p2["gross_margin_pct"], p2["open_receivables_eur"]) == (100.0, 500.0)
    assert p2["budget_utilization_pct"] is None
    assert ("P3", "2026-01") not in rows


def test_project_summary_lists_all_projects_with_cumulative_budget_burn(
    spark, finance_inputs
) -> None:
    timesheets, invoices, scd2, projects, clients = finance_inputs
    monthly = profit_mart(timesheets, invoices, scd2, projects, clients)
    summary = _by(build_project_summary(monthly, projects, clients), "project_id")

    p1 = summary["P1"]
    assert (p1["billable_hours"], p1["labor_cost_eur"], p1["net_revenue_eur"]) == (
        20.0,
        1120.0,
        1700.0,
    )
    assert p1["budget_utilization_pct"] == 11.2
    assert (p1["first_activity_month"], p1["last_activity_month"], p1["active_months"]) == (
        "2026-01",
        "2026-02",
        2,
    )
    assert p1["is_over_budget"] is False
    assert summary["P3"]["active_months"] == 0  # inactive projects are still listed
    assert summary["P3"]["net_revenue_eur"] == 0.0


# --------------------------------------------------------------------------- department finance


def test_department_finance_headcount_capacity_and_point_in_time_utilization(spark) -> None:
    # 2026-01-01 is a Thursday: days 1-2 are weekdays, 3-4 the weekend.
    scd2 = spark.createDataFrame(
        [
            _emp("E1", "2026-01-01"),
            _emp("E2", "2026-01-01", "2026-01-02"),
            _emp("E2", "2026-01-03", active=False, term="2026-01-03", churn="voluntary"),
            _emp("E3", "2026-01-01", "2026-01-02", dept="Data"),
            _emp("E3", "2026-01-03"),  # moves Data -> Engineering
        ],
        SCD2_DDL,
    )
    timesheets = spark.createDataFrame(
        [
            _ts("T1", "E1", "P1", "2026-01-01", 8.0),
            _ts("T2", "E3", "P1", "2026-01-02", 8.0),  # billed while in Data
            _ts("T3", "E3", "P1", "2026-01-03", 4.0),  # billed while in Engineering
        ],
        TS_DDL,
    )
    expenses = spark.createDataFrame(
        [
            ("X1", "Engineering", "Cloud Infrastructure", 100.0, D("2026-01-02"), D("2026-01-02")),
            ("X2", "Engineering", "Cloud Infrastructure", 50.0, D("2026-01-03"), D("2026-01-03")),
            ("X3", "Engineering", "Training", 30.0, D("2026-01-03"), D("2026-01-03")),
            ("X4", "Data", "Hardware", 200.0, D("2026-01-01"), D("2026-01-01")),
        ],
        EXP_DDL,
    )
    rows = _by(
        dept_mart(expenses, timesheets, scd2, ["2026-01"], D("2026-01-04")),
        "department",
        "category",
    )

    cloud = rows[("Engineering", "Cloud Infrastructure")]
    assert (cloud["total_expense_eur"], cloud["expense_count"], cloud["avg_expense_eur"]) == (
        150.0,
        2,
        75.0,
    )
    # Engineering employee-days: E1 x4, E2 x2 (days 1-2), E3 x2 (days 3-4) over 4 observed days.
    assert cloud["dept_avg_headcount"] == 2.0
    assert cloud["dept_headcount_eom"] == 2  # E1 + E3 on day 4
    assert cloud["dept_capacity_hours"] == 32.0  # 4 weekday employee-days x 8h
    assert cloud["dept_billable_hours"] == 12.0  # E1 8h + E3 4h after moving in
    assert cloud["dept_billable_utilization_pct"] == 37.5
    assert cloud["dept_expense_eur_per_head"] == 90.0  # (150 + 30) / 2.0
    # Department-level metrics repeat on every category row of the department.
    assert rows[("Engineering", "Training")]["dept_avg_headcount"] == 2.0

    data = rows[("Data", "Hardware")]
    assert (data["dept_avg_headcount"], data["dept_headcount_eom"]) == (0.5, 0)
    assert (data["dept_billable_hours"], data["dept_billable_utilization_pct"]) == (8.0, 50.0)


# --------------------------------------------------------------------------- client engagement


def test_client_engagement_metrics_per_type_and_vip_client(spark) -> None:
    events = spark.createDataFrame(
        [
            _event("E1", "VIP_CORP_001", "api_call", latency=100),
            _event("E2", "VIP_CORP_001", "api_call", latency=300),
            _event("E3", "VIP_CORP_001", "support_ticket", critical=True),
            _event("E4", "VIP_CORP_001", "support_ticket"),
            _event("E5", "C2", "contract_renewal", arr=1000.0, prob=0.5, stage="closed_won"),
            _event("E6", "C2", "contract_renewal", arr=500.0, prob=0.2, stage="discovery"),
        ],
        CRM_DDL,
    )
    rows = _by(client_mart(events), "client_id", "event_type")

    api = rows[("VIP_CORP_001", "api_call")]
    assert (api["event_count"], api["avg_api_latency_ms"], api["client_tier"]) == (
        2,
        200.0,
        "Enterprise",
    )
    tickets = rows[("VIP_CORP_001", "support_ticket")]
    assert (tickets["critical_ticket_count"], tickets["avg_api_latency_ms"]) == (1, None)
    assert tickets["pipeline_arr_delta_eur"] == 0.0  # additive zero, not NULL
    renewals = rows[("C2", "contract_renewal")]
    assert renewals["pipeline_arr_delta_eur"] == 1500.0
    assert renewals["weighted_pipeline_arr_eur"] == 600.0  # 1000*0.5 + 500*0.2
    assert renewals["closed_won_arr_eur"] == 1000.0


# --------------------------------------------------------------------------- HR eNPS


@pytest.fixture()
def hr_inputs(spark):
    scd2 = spark.createDataFrame(
        [
            _emp("E1", "2026-01-01"),
            _emp("E2", "2026-01-01"),
            _emp("E3", "2026-01-01"),
            _emp("E4", "2026-01-01", "2026-04-30"),
            _emp("E4", "2026-05-01", active=False, term="2026-05-01", churn="involuntary"),
            _emp("E5", "2026-01-01", "2026-01-31"),
            _emp("E5", "2026-02-01", active=False, term="2026-02-01", churn="voluntary"),
            _emp("E6", "2026-01-01", dept="Data", seniority="Senior", mode="Onsite"),
        ],
        SCD2_DDL,
    )
    responses = _responses(
        spark,
        [
            _response("S1", "E1", "2026-01-09", 1, 10, comment="Love it"),
            _response("S2a", "E2", "2026-01-09", 1, 3),  # superseded by E2's later answer
            _response("S2b", "E2", "2026-01-10", 1, 9),
            _response("S3", "E3", "2026-01-10", 1, 7),
            _response("S4", "E4", "2026-01-10", 1, 2),
        ],
    )
    answers = spark.createDataFrame(
        [
            _answer("S1", "E1", "2026-01-09", 1, "Q02", 5, text="Great balance"),
            _answer("S2a", "E2", "2026-01-09", 1, "Q02", 1),
            _answer("S2b", "E2", "2026-01-10", 1, "Q02", 4),
            _answer("S3", "E3", "2026-01-10", 1, "Q02", 3),
            _answer("S4", "E4", "2026-01-10", 1, "Q02", 1),
        ],
        ANS_DDL,
    )
    return responses, answers, scd2


def test_survey_wave_calendar_snapshot_and_horizon(spark, hr_inputs) -> None:
    responses, _, _ = hr_inputs
    open_wave = survey_wave_calendar(responses, D("2026-01-10")).first()
    assert open_wave["snapshot_date"] == D("2026-01-11")
    assert open_wave["is_wave_closed"] is False
    done = survey_wave_calendar(responses, D("2026-06-01")).first()
    assert (done["is_wave_closed"], done["is_horizon_complete"]) == (True, True)
    assert done["horizon_end_date"] == D("2026-04-11")


def test_hr_enps_formula_drivers_and_attrition(spark, hr_inputs) -> None:
    responses, answers, scd2 = hr_inputs
    rows = _by(enps_mart(responses, answers, scd2, D("2026-06-01")), "department")

    eng = rows["Engineering"]
    # Latest answers: E1=10 (P), E2=9 (P, supersedes 3), E3=7 (passive), E4=2 (D).
    assert (eng["respondent_count"], eng["promoter_count"], eng["passive_count"]) == (4, 2, 1)
    assert eng["detractor_count"] == 1
    assert eng["enps_score"] == 25.0  # (2 - 1) / 4 * 100
    assert eng["avg_enps_rating"] == 7.0
    assert eng["avg_q02_work_life_balance"] == 3.25  # (5 + 4 + 3 + 1) / 4
    assert eng["avg_q03_compensation_fairness"] is None
    # Headcount on snapshot day 2026-01-11: E1-E5. E5 leaves (voluntary) inside the 90-day
    # horizon; E4 leaves on 2026-05-01, after the horizon end (2026-04-11).
    assert (eng["headcount"], eng["voluntary_leavers"], eng["involuntary_leavers"]) == (5, 1, 0)
    assert (eng["voluntary_attrition_rate"], eng["involuntary_attrition_rate"]) == (0.2, 0.0)
    assert eng["response_rate"] == 0.8
    assert eng["attrition_window_complete"] is True

    data = rows["Data"]  # headcount without respondents is kept
    assert (data["respondent_count"], data["headcount"], data["enps_score"]) == (0, 1, None)


def test_hr_survey_comments_are_anonymized(spark, hr_inputs) -> None:
    responses, answers, scd2 = hr_inputs
    comments = build_survey_comments(responses, answers, scd2)
    assert "emp_id" not in comments.columns
    rows = _by(comments, "survey_id", "question_id")
    assert set(rows) == {("S1", "Q02"), ("S1", "OVERALL")}
    assert rows[("S1", "OVERALL")]["comment_text"] == "Love it"
    assert rows[("S1", "Q02")]["department"] == "Engineering"
    assert rows[("S1", "Q02")]["enps_category"] == "Promoter"


# --------------------------------------------------------------------------- churn features


@pytest.fixture()
def churn_inputs(spark):
    scd2 = spark.createDataFrame(
        [
            # E1: raise after the snapshot must not leak into the day-17 features.
            _emp("E1", "2026-01-01", "2026-01-31", rate=40.0, manager="E2",
                 hire="2020-01-17", promo="2025-07-17"),
            _emp("E1", "2026-02-01", rate=80.0, manager="E2", hire="2020-01-17",
                 promo="2026-02-01"),
            _emp("E2", "2026-01-01", rate=60.0),
            _emp("E3", "2026-01-01", "2026-02-28", dept="Data", rate=50.0),
            _emp("E3", "2026-03-01", dept="Data", rate=50.0, active=False, term="2026-03-01",
                 churn="voluntary"),
            # E4 left before the snapshot: not in the population, not in the peer median.
            _emp("E4", "2026-01-01", "2026-01-09", rate=1000.0),
            _emp("E4", "2026-01-10", rate=1000.0, active=False, term="2026-01-10",
                 churn="involuntary"),
        ],
        SCD2_DDL,
    )  # fmt: skip
    timesheets = spark.createDataFrame(
        [
            _ts("T1", "E1", "P1", "2026-01-01", 8.0),
            _ts("T2", "E1", "P2", "2026-01-03", 5.0),  # Saturday
            _ts("T3", "E1", "P1", "2026-01-17", 8.0),  # snapshot day: included
            _ts("T4", "E1", "P1", "2026-01-18", 8.0),  # after the snapshot: excluded
            _ts("T5", "E1", "P1", "2026-01-10", 8.0, batch="2026-01-20"),  # late arrival
        ],
        TS_DDL,
    )
    responses = _responses(
        spark,
        [
            _response("S1", "E1", "2026-01-09", 1, 3),
            _response("S9", "E3", "2026-01-16", 1, 8),
            _response("W2", "E2", "2026-03-15", 2, 10),  # wave 2 still open on 2026-03-15
        ],
    )
    answers = spark.createDataFrame([_answer("S1", "E1", "2026-01-09", 1, "Q02", 2)], ANS_DDL)
    return scd2, timesheets, responses, answers


def test_churn_features_are_point_in_time_and_leak_free(spark, churn_inputs) -> None:
    scd2, timesheets, responses, answers = churn_inputs
    features = churn_mart(scd2, timesheets, responses, answers, D("2026-03-15"))
    rows = _by(features, "emp_id")

    assert set(rows) == {"E1", "E2", "E3"}  # E4 left before day 17; wave 2 not closed yet
    e1 = rows["E1"]
    assert (e1["survey_wave"], e1["snapshot_date"]) == (1, D("2026-01-17"))
    assert e1["hourly_rate_eur"] == 40.0  # not the February raise
    assert e1["peer_median_hourly_rate_eur"] == 50.0  # median(40, 60) among active Eng/Mid
    assert e1["compa_ratio"] == 0.8
    assert e1["tenure_years"] == pytest.approx(6.0, abs=0.01)
    assert e1["months_since_promotion"] == 6.0
    assert e1["manager_id"] == "E2" and rows["E2"]["direct_report_count"] == 1
    # Days 1-17 only, and only rows that had arrived by the snapshot day.
    assert (e1["total_hours"], e1["days_worked"], e1["avg_daily_hours"]) == (21.0, 3, 7.0)
    assert (e1["weekend_work_days"], e1["weekend_hours"], e1["distinct_projects"]) == (1, 5.0, 2)
    assert (e1["has_survey_response"], e1["enps_score"], e1["enps_category"]) == (
        True,
        3,
        "Detractor",
    )
    assert e1["q02_work_life_balance"] == 2.0

    e2 = rows["E2"]
    assert (e2["has_survey_response"], e2["enps_score"], e2["total_hours"]) == (False, None, 0.0)
    assert e2["avg_daily_hours"] is None

    # Horizon (2026-01-17, 2026-04-17] is still open on 2026-03-15.
    assert (rows["E3"]["churned_within_quarter"], rows["E3"]["label_is_final"]) == (1, True)
    assert rows["E3"]["label_churn_type"] == "voluntary"
    assert (e1["churned_within_quarter"], e1["label_is_final"]) == (None, False)


def test_churn_labels_become_final_after_horizon(spark, churn_inputs) -> None:
    scd2, timesheets, responses, answers = churn_inputs
    features = churn_mart(scd2, timesheets, responses, answers, D("2026-05-01"))
    rows = _by(features.where("survey_wave = 1"), "emp_id")
    assert (rows["E1"]["churned_within_quarter"], rows["E1"]["label_is_final"]) == (0, True)
    assert rows["E3"]["churned_within_quarter"] == 1
    assert features.where("survey_wave = 2").count() == 2  # wave 2 closed on 2026-03-16


# --------------------------------------------------------------------------- DQ checks


def test_gold_value_range_and_reconciliation_checks(spark) -> None:
    df = spark.createDataFrame([(-100.0,), (25.0,), (None,), (130.0,)], "enps_score double")
    result = check_value_range(df, "enps_score", min_value=-100, max_value=100, **DQ)
    assert (result.status, result.failed_count, result.check_name) == (
        "FAIL",
        1,
        "range_enps_score",
    )
    soft = check_value_range(df, "enps_score", max_value=100, severity="WARN", **DQ)
    assert soft.status == "WARN"

    assert check_reconciliation(100.0, 100.0, check_name="r", **DQ).status == "PASS"
    within = check_reconciliation(100.0, 100.004, check_name="r", abs_tolerance=0.01, **DQ)
    assert within.status == "PASS"
    off = check_reconciliation(100.0, 99.7, check_name="r", **DQ)
    assert (off.status, off.failed_count) == ("FAIL", 1)  # sub-unit gap still counts as failed


# --------------------------------------------------------------------------- integration


def _write(df, root: Path, table: str, partition: str | None = None) -> None:
    writer = df.write.format("delta").mode("overwrite")
    if partition:
        writer = writer.partitionBy(partition)
    writer.save(str(root / "silver" / table))


def test_gold_jobs_are_idempotent_and_audited(spark, tmp_path: Path, finance_inputs) -> None:
    timesheets, invoices, scd2, projects, clients = finance_inputs
    root = tmp_path / "lakehouse"
    expenses = spark.createDataFrame(
        [("X1", "Engineering", "Training", 30.0, D("2026-01-20"), D("2026-01-20"))], EXP_DDL
    )
    events = spark.createDataFrame(
        [_event("E1", "C1", "api_call", latency=120, day="2026-02-02")], CRM_DDL
    )
    for df, table in (
        (timesheets, "silver_timesheets"),
        (invoices, "silver_invoices"),
        (scd2, "silver_employees_scd2"),
        (projects, "silver_projects"),
        (clients, "silver_clients"),
        (expenses, "silver_expenses"),
        (events, "silver_crm_events"),
    ):
        _write(df, root, table)

    incremental_jobs = (
        build_project_profitability,
        build_department_finance,
        build_client_engagement,
    )
    snapshot_jobs = (
        build_hr_enps_analytics,  # no survey tables yet: must produce empty, typed tables
        build_employee_churn_features,
    )
    kwargs = dict(lakehouse_root=str(root), run_id="it")
    gold_tables = (
        "gold_project_profitability",
        "gold_project_profitability_summary",
        "gold_department_finance",
        "gold_client_engagement",
        "gold_hr_enps_analytics",
        "gold_hr_survey_comments",
        "gold_employee_churn_features",
    )

    def snapshot() -> dict[str, list]:
        out = {}
        for table in gold_tables:
            df = spark.read.format("delta").load(str(root / "gold" / table))
            out[table] = sorted(map(str, df.drop("_gold_updated_at").collect()))
        return out

    # Initial load: full refresh of the incremental marts, then the snapshot marts.
    for job in incremental_jobs:
        job.run(spark, "2026-02-02", full_refresh=True, **kwargs)
    for job in snapshot_jobs:
        job.run(spark, "2026-02-02", **kwargs)
    baseline = snapshot()
    assert len(baseline["gold_project_profitability"]) == 3  # P1 Jan/Feb + P2 Jan
    assert len(baseline["gold_project_profitability_summary"]) == 3  # incl. inactive P3
    assert len(baseline["gold_department_finance"]) == 1
    assert len(baseline["gold_client_engagement"]) == 1
    assert baseline["gold_hr_enps_analytics"] == []
    assert baseline["gold_employee_churn_features"] == []

    # Incremental re-runs (twice, and for an older batch) must reproduce the full refresh.
    for batch_date in ("2026-02-02", "2026-02-02", "2026-01-31"):
        for job in (*incremental_jobs, *snapshot_jobs):
            job.run(spark, batch_date, **kwargs)
        assert snapshot() == baseline

    audit = spark.read.format("delta").load(str(root / "dq" / "dq_audit_results"))
    gold_audit = audit.where("layer = 'gold'")
    assert gold_audit.where("status = 'FAIL'").count() == 0
    assert {r[0] for r in gold_audit.select("table_name").distinct().collect()} == set(gold_tables)
    # Re-runs replace audit rows per (batch_date, layer, table) instead of appending.
    per_check = gold_audit.groupBy("batch_date", "table_name", "check_name").count()
    assert per_check.where("count > 1").count() == 0
