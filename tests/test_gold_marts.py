"""Unit and end-to-end tests for the Gold marts (point-in-time joins, KPIs, leakage rules)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from dq.framework import DQGateFailedError
from spark_jobs.common.spark_session import join_path
from spark_jobs.gold import (
    build_client_engagement,
    build_department_finance,
    build_employee_churn_features,
    build_hr_enps_analytics,
    build_project_profitability,
)
from spark_jobs.gold.build_client_engagement import build_client_engagement as client_mart
from spark_jobs.gold.build_department_finance import build_department_finance as dept_mart
from spark_jobs.gold.build_employee_churn_features import build_churn_features
from spark_jobs.gold.build_hr_enps_analytics import build_hr_enps, survey_comments
from spark_jobs.gold.build_project_profitability import (
    build_monthly,
    build_summary,
    costed_timesheets,
    labor_by_month,
    revenue_by_month,
)

D = date.fromisoformat
OPEN = D("9999-12-31")
TS = datetime(2026, 1, 1, 9, 0, 0)

SCD2_SCHEMA = (
    "emp_id string, full_name string, hire_date date, department string, role string, "
    "hourly_rate_eur double, is_active boolean, termination_date date, churn_type string, "
    "seniority_level string, work_mode string, manager_id string, last_promotion_date date, "
    "distance_km double, valid_from date, valid_to date, is_current boolean, "
    "version_number int, record_hash string"
)


def _emp(
    emp_id,
    valid_from,
    valid_to,
    *,
    rate=50.0,
    dept="Data",
    active=True,
    term=None,
    churn=None,
    seniority="Mid",
    mode="Remote",
    hire="2024-01-01",
    promo="2025-01-01",
):
    return (
        emp_id, emp_id, D(hire), dept, "Engineer", rate, active, D(term) if term else None,
        churn, seniority, mode, "EMP_M", D(promo) if promo else None, 10.0, D(valid_from),
        D(valid_to) if valid_to else OPEN, valid_to is None, 1, "h",
    )  # fmt: skip


def _scd2(spark):
    """EMP_A: rate 50 -> 60 on Jan 16. EMP_B: Sales, leaves voluntarily on Feb 10.
    EMP_C: Data Senior, never promoted. EMP_D: terminated before the cut (Jan 10)."""
    rows = [
        _emp("EMP_A", "2026-01-01", "2026-01-15", rate=50.0),
        _emp("EMP_A", "2026-01-16", None, rate=60.0),
        _emp("EMP_B", "2026-01-01", "2026-02-09", rate=40.0, dept="Sales"),
        _emp("EMP_B", "2026-02-10", None, rate=40.0, dept="Sales", active=False,
             term="2026-02-10", churn="voluntary"),
        _emp("EMP_C", "2026-01-01", None, rate=80.0, seniority="Senior", promo=None),
        _emp("EMP_D", "2026-01-01", "2026-01-09", rate=45.0),
        _emp("EMP_D", "2026-01-10", None, rate=45.0, active=False, term="2026-01-10",
             churn="involuntary"),
    ]  # fmt: skip
    return spark.createDataFrame(rows, SCD2_SCHEMA)


def _timesheets(spark):
    rows = [
        ("T1", "EMP_A", "PRJ_1", D("2026-01-15"), 10.0, False),  # rate 50
        ("T2", "EMP_A", "PRJ_1", D("2026-01-16"), 10.0, False),  # rate 60 (point-in-time)
        ("T3", "EMP_A", "PRJ_1", D("2026-01-17"), 4.0, True),  # Saturday
        ("T4", "EMP_B", "PRJ_1", D("2026-02-02"), 5.0, False),
        ("T5", "EMP_C", "PRJ_2", D("2026-01-20"), 8.0, False),  # after the default cut
    ]
    return spark.createDataFrame(
        rows,
        "ts_id string, emp_id string, project_id string, work_date date, hours double, "
        "is_weekend boolean",
    ).withColumn("_batch_date", F.col("work_date"))


def _invoices(spark):
    rows = [
        ("I1", "PRJ_1", 1000.0, D("2026-01-10"), False),
        ("I2", "PRJ_1", -200.0, D("2026-01-20"), True),
        ("I3", "PRJ_1", 300.0, D("2026-02-05"), False),
        ("I4", "PRJ_3", 0.0, D("2026-01-05"), False),  # zero revenue -> NULL margin %
    ]
    return spark.createDataFrame(
        rows,
        "inv_id string, project_id string, amount_eur double, issued_date date, "
        "is_credit_note boolean",
    )


def _projects(spark):
    return spark.createDataFrame(
        [("PRJ_1", "CLI_1", 10000.0, "Active"), ("PRJ_2", "CLI_1", 0.0, "Planned"),
         ("PRJ_3", "CLI_2", 5000.0, "Active")],
        "project_id string, client_id string, budget_eur double, status string",
    )  # fmt: skip


# --------------------------------------------------------------------------- profitability


def test_project_profitability_uses_point_in_time_rate_and_cumulative_budget(spark) -> None:
    costed = costed_timesheets(_timesheets(spark), _scd2(spark))
    monthly = build_monthly(
        revenue_by_month(_invoices(spark)), labor_by_month(costed), _projects(spark)
    )
    rows = {(r.project_id, r.year_month): r for r in monthly.collect()}

    jan = rows[("PRJ_1", "2026-01")]
    # 10h @ 50 (Jan 15) + 10h @ 60 (Jan 16) + 4h @ 60 (Jan 17) = 500 + 600 + 240
    assert jan.labor_cost_eur == 1340.0
    assert jan.billable_hours == 24.0
    assert (jan.invoiced_revenue_eur, jan.credit_notes_eur, jan.net_revenue_eur) == (
        1000.0,
        -200.0,
        800.0,
    )
    assert jan.gross_margin_eur == -540.0
    assert jan.gross_margin_pct == -67.5
    assert jan.budget_utilization_pct == 13.4

    feb = rows[("PRJ_1", "2026-02")]
    assert feb.labor_cost_eur == 200.0  # 5h @ 40
    assert feb.cumulative_labor_cost_eur == 1540.0  # cumulative budget burn
    assert feb.budget_utilization_pct == 15.4

    assert rows[("PRJ_2", "2026-01")].budget_utilization_pct is None  # budget 0 -> NULL
    assert rows[("PRJ_2", "2026-01")].invoice_count == 0  # labor-only month (outer join)
    assert rows[("PRJ_3", "2026-01")].gross_margin_pct is None  # revenue 0 -> NULL

    summary = {r.project_id: r for r in build_summary(monthly).collect()}
    assert summary["PRJ_1"].labor_cost_eur == 1540.0
    assert summary["PRJ_1"].net_revenue_eur == 1100.0


# --------------------------------------------------------------------------- department finance


def test_department_finance_headcount_capacity_and_utilization(spark) -> None:
    expenses = spark.createDataFrame(
        [("Data", "Training", 100.0, D("2026-01-05")), ("Data", "Training", 50.0, D("2026-01-06")),
         ("Sales", "Travel & Lodging", 70.0, D("2026-02-01"))],
        "department string, category string, amount_eur double, expense_date date",
    )  # fmt: skip
    mart = dept_mart(expenses, _timesheets(spark), _scd2(spark), "2026-02-28")
    rows = {(r.department, r.category, r.year_month): r for r in mart.collect()}

    data_jan = rows[("Data", "Training", "2026-01")]
    assert (data_jan.total_expense_eur, data_jan.expense_count) == (150.0, 2)
    # Data in Jan: EMP_A + EMP_C all 31 days, EMP_D Jan 1-9 -> (31+31+9)/31 = 2.3
    assert data_jan.avg_headcount == 2.3
    # Weekdays in Jan 2026: 22 (A, C) + 7 (D, Jan 1-9) -> 51 x 8h
    assert data_jan.capacity_hours == 408.0
    assert data_jan.billable_hours == 32.0  # 24h (A) + 8h (C)
    assert data_jan.billable_utilization_pct == round(32 / 408 * 100, 2)

    sales_feb = rows[("Sales", "Travel & Lodging", "2026-02")]
    assert sales_feb.billable_hours == 5.0
    # EMP_B active Feb 1-9 only (inactive from Feb 10); Feb 1 is a Sunday -> 6 weekdays
    assert sales_feb.capacity_hours == 6 * 8.0


# --------------------------------------------------------------------------- client engagement


def test_client_engagement_metrics(spark) -> None:
    events = spark.createDataFrame(
        [
            ("VIP", "Enterprise", "api_call", D("2026-01-05"), 100, 200, False, None, None),
            ("VIP", "Enterprise", "api_call", D("2026-01-05"), 300, 503, False, None, None),
            ("VIP", "Enterprise", "support_ticket", D("2026-01-05"), None, None, True, None, None),
            ("C2", "Gold", "contract_renewal", D("2026-01-05"), None, None, False, 1000.0, 0.5),
            ("C2", "Gold", "contract_renewal", D("2026-01-05"), None, None, False, -200.0, 1.0),
        ],
        "client_id string, client_tier string, event_type string, event_date date, "
        "latency_ms long, status_code long, is_critical_ticket boolean, arr_delta_eur double, "
        "probability double",
    )
    rows = {(r.client_id, r.event_type): r for r in client_mart(events).collect()}
    api = rows[("VIP", "api_call")]
    assert (api.event_count, api.avg_api_latency_ms, api.api_error_count) == (2, 200.0, 1)
    assert rows[("VIP", "support_ticket")].critical_ticket_count == 1
    assert rows[("VIP", "support_ticket")].avg_api_latency_ms is None
    renewal = rows[("C2", "contract_renewal")]
    assert (renewal.pipeline_arr_delta_eur, renewal.weighted_arr_delta_eur) == (800.0, 300.0)


# --------------------------------------------------------------------------- HR eNPS


def _surveys(spark):
    responses = spark.createDataFrame(
        [
            ("S1", "EMP_A", D("2026-01-09"), 1, 10, "Promoter", "Great team."),
            ("S2", "EMP_C", D("2026-01-10"), 1, 3, "Detractor", "Pay is below market."),
            ("S3", "EMP_B", D("2026-01-09"), 1, 8, "Passive", "Fine."),
            ("S4", "EMP_A", D("2026-02-20"), 2, 6, "Detractor", None),
        ],
        "survey_id string, emp_id string, survey_date date, survey_wave int, enps_score long, "
        "enps_category string, overall_comment string",
    ).withColumn("submitted_ts", F.to_timestamp("survey_date"))
    answers = spark.createDataFrame(
        [
            ("S1", "EMP_A", D("2026-01-09"), 1, "Q02", "work_life_balance", 4),
            ("S1", "EMP_A", D("2026-01-09"), 1, "Q03", "compensation_fairness", 2),
            ("S2", "EMP_C", D("2026-01-10"), 1, "Q02", "work_life_balance", 2),
            ("S3", "EMP_B", D("2026-01-09"), 1, "Q02", "work_life_balance", 5),
            ("S4", "EMP_A", D("2026-02-20"), 2, "Q02", "work_life_balance", 1),
        ],
        "survey_id string, emp_id string, survey_date date, survey_wave int, "
        "question_id string, dimension string, numeric_score long",
    )
    return responses, answers


def test_hr_enps_cells_drivers_and_attrition(spark) -> None:
    responses, answers = _surveys(spark)
    mart, drivers = build_hr_enps(responses, answers, _scd2(spark), "2026-02-28")
    cells = {(r.department, r.seniority_level, r.survey_wave): r for r in mart.collect()}

    data_mid_w1 = cells[("Data", "Mid", 1)]
    # Wave-1 cohort (active on Jan 9): EMP_A and EMP_D (terminated Jan 10, in window)
    assert data_mid_w1.headcount_at_wave_start == 2
    assert data_mid_w1.involuntary_leavers == 1
    assert data_mid_w1.involuntary_attrition_rate == 50.0
    assert (data_mid_w1.respondent_count, data_mid_w1.enps_score) == (1, 100.0)
    assert data_mid_w1.avg_q02_work_life_balance == 4.0
    assert data_mid_w1.avg_q03_compensation_fairness == 2.0

    sales_w1 = cells[("Sales", "Mid", 1)]
    # EMP_B leaves Feb 10, before Wave 2 starts (Feb 20) -> counted in Wave 1's window
    assert (sales_w1.voluntary_leavers, sales_w1.voluntary_attrition_rate) == (1, 100.0)
    assert sales_w1.enps_score == 0.0  # one Passive

    assert cells[("Data", "Senior", 1)].enps_score == -100.0
    assert cells[("Data", "Mid", 2)].headcount_at_wave_start == 1  # EMP_D gone, EMP_B Sales

    q02_w1 = {
        (r.department, r.seniority_level): (r.answer_count, r.score_sum)
        for r in drivers.filter("question_id = 'Q02' AND survey_wave = 1").collect()
    }
    assert q02_w1 == {("Data", "Mid"): (1, 4), ("Data", "Senior"): (1, 2), ("Sales", "Mid"): (1, 5)}


# --------------------------------------------------------------------------- churn features


def test_survey_comments_are_anonymous_and_point_in_time(spark) -> None:
    responses, _ = _surveys(spark)
    comments = survey_comments(responses, _scd2(spark))
    assert "emp_id" not in comments.columns
    rows = {r.survey_id: r for r in comments.collect()}
    assert set(rows) == {"S1", "S2", "S3"}  # S4 has no comment
    assert (rows["S2"].department, rows["S2"].seniority_level) == ("Data", "Senior")
    assert rows["S2"].comment == "Pay is below market."


def test_churn_features_are_point_in_time_and_leak_free(spark) -> None:
    responses, answers = _surveys(spark)
    df = build_churn_features(
        _scd2(spark), _timesheets(spark), responses, answers, "2026-01-17", D("2026-07-19")
    )
    rows = {r.emp_id: r for r in df.collect()}

    assert set(rows) == {"EMP_A", "EMP_B", "EMP_C"}  # EMP_D terminated before the cut
    a = rows["EMP_A"]
    assert a.hourly_rate_eur == 60.0  # version valid on the cut, not today's
    assert a.compa_ratio == 1.0  # only Data/Mid employee at the cut
    assert (a.days_logged, a.total_hours, a.weekend_work_days) == (3, 24.0, 1)
    assert a.avg_daily_hours == 8.0
    assert a.enps_score == 10  # Wave 1, not the later Wave 2 answer
    assert a.q02_work_life_balance == 4
    assert (a.churned_within_quarter, a.label_complete) == (0, True)

    b = rows["EMP_B"]
    assert (b.churned_within_quarter, b.churn_type_label) == (1, "voluntary")
    assert b.department == "Sales"

    c = rows["EMP_C"]
    assert c.days_logged == 0  # Jan 20 timesheet is after the cut
    assert c.was_ever_promoted is False
    assert c.months_since_promotion == pytest.approx(24.5, abs=0.1)  # falls back to hire date


def test_churn_label_is_null_until_horizon_observed(spark) -> None:
    responses, answers = _surveys(spark)
    df = build_churn_features(
        _scd2(spark), _timesheets(spark), responses, answers, "2026-01-17", D("2026-02-28")
    )
    labels = {r.emp_id: r.churned_within_quarter for r in df.collect()}
    # EMP_B's churn (Feb 10) is already observed -> 1; others unknown, not 0.
    assert labels == {"EMP_A": None, "EMP_B": 1, "EMP_C": None}


# --------------------------------------------------------------------------- end to end


def _write(df, root: Path, zone: str, table: str) -> None:
    df.write.format("delta").mode("overwrite").save(join_path(str(root), zone, table))


def test_all_gold_jobs_run_end_to_end_and_are_idempotent(spark, tmp_path: Path) -> None:
    root = tmp_path / "lakehouse"
    responses, answers = _surveys(spark)
    events = spark.createDataFrame(
        [("VIP", "Enterprise", "api_call", D("2026-01-05"), 100, 200, False, None, None)],
        "client_id string, client_tier string, event_type string, event_date date, "
        "latency_ms long, status_code long, is_critical_ticket boolean, arr_delta_eur double, "
        "probability double",
    )
    expenses = spark.createDataFrame(
        [("Data", "Training", 100.0, D("2026-01-05"))],
        "department string, category string, amount_eur double, expense_date date",
    )
    for table, df in {
        "silver_employees_scd2": _scd2(spark),
        "silver_timesheets": _timesheets(spark),
        "silver_invoices": _invoices(spark),
        "silver_projects": _projects(spark),
        "silver_expenses": expenses,
        "silver_crm_events": events,
        "silver_survey_responses": responses,
        "silver_survey_answers": answers,
    }.items():
        _write(df, root, "silver", table)

    jobs = (
        build_project_profitability,
        build_department_finance,
        build_client_engagement,
        build_hr_enps_analytics,
        build_employee_churn_features,
    )

    def run_all() -> dict[str, int]:
        for job in jobs:
            job.run(spark, "2026-02-02", lakehouse_root=str(root), run_id="test")
        return {
            t: spark.read.format("delta").load(join_path(str(root), "gold", t)).count()
            for t in (
                "gold_project_profitability",
                "gold_project_summary",
                "gold_department_finance",
                "gold_client_engagement",
                "gold_hr_enps_analytics",
                "gold_hr_enps_drivers",
                "gold_hr_survey_comments",
                "gold_employee_churn_features",
            )
        }

    first = run_all()
    assert all(n > 0 for n in first.values()), first
    assert run_all() == first  # idempotent re-run

    audit = spark.read.format("delta").load(join_path(str(root), "dq", "dq_audit_results"))
    assert audit.filter("layer = 'gold' AND status = 'FAIL'").count() == 0
    churn = spark.read.format("delta").load(
        join_path(str(root), "gold", "gold_employee_churn_features")
    )
    # Data only through Feb 2 -> horizon (to Apr 17) not observed -> labels incomplete.
    assert churn.filter("label_complete").count() == 0


def test_gold_gate_fails_on_uncosted_timesheet(spark, tmp_path: Path) -> None:
    root = tmp_path / "lakehouse"
    orphan_ts = _timesheets(spark).withColumn("emp_id", F.lit("EMP_UNKNOWN"))
    for table, df in {
        "silver_employees_scd2": _scd2(spark),
        "silver_timesheets": orphan_ts,
        "silver_invoices": _invoices(spark),
        "silver_projects": _projects(spark),
    }.items():
        _write(df, root, "silver", table)
    with pytest.raises(DQGateFailedError, match="labor_cost_point_in_time_complete"):
        build_project_profitability.run(spark, "2026-02-02", lakehouse_root=str(root))
