"""CorpTech Enterprise Lakehouse reporting layer (Streamlit + DuckDB `delta_scan`).

Four views, read strictly from Gold marts and `dq_audit_results` (via `reporting.db.query`,
which refuses any other table):

1. Finance & Project Profitability
2. HR, Attrition & eNPS Pulse
3. CRM Client Engagement
4. Pipeline & Data Quality Health

Ratios are always recomputed from the additive counts/sums stored in Gold (never averaged),
so every filter combination rolls up correctly.
"""

from __future__ import annotations

import json

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting.db import get_lakehouse_root, get_table_row_count, query, table_exists

EXPECTED_TABLES: list[tuple[str, str, str]] = [
    ("Gold", "gold/gold_project_profitability", "Project x month revenue, labor cost & margin"),
    ("Gold", "gold/gold_project_summary", "Project lifetime totals & budget burn"),
    ("Gold", "gold/gold_department_finance", "Department expenses, headcount & utilization"),
    ("Gold", "gold/gold_client_engagement", "CRM events, API latency & ARR delta"),
    ("Gold", "gold/gold_hr_enps_analytics", "eNPS, Q02-Q10 drivers & attrition per cell"),
    ("Gold", "gold/gold_hr_enps_drivers", "Driver scores per cell x question"),
    ("Gold", "gold/gold_hr_survey_comments", "Anonymous written survey comments"),
    ("Gold", "gold/gold_employee_churn_features", "Point-in-time ML churn features"),
    ("Gold", "gold/gold_churn_model_metrics", "Churn model ROC-AUC / PR-AUC (bonus)"),
    ("Gold", "gold/gold_churn_feature_importance", "Churn model feature importances (bonus)"),
    ("DQ", "dq/dq_audit_results", "Pipeline data quality audit log"),
]
STATUS_COLORS = {"PASS": "#2e7d32", "WARN": "#f9a825", "FAIL": "#c62828"}
EUR = "€{:,.0f}"


@st.cache_data(ttl=300, show_spinner=False)
def q(sql: str, _cache_key: str = "") -> pd.DataFrame:
    return query(sql)


def refresh_marker() -> dict | None:
    path = get_lakehouse_root() / "reporting" / "last_refresh.json"
    return json.loads(path.read_text()) if path.exists() else None


def cache_key() -> str:
    """Changes whenever the pipeline publishes, which invalidates cached queries."""
    marker = refresh_marker()
    return marker["refreshed_at"] if marker else ""


def run(sql: str) -> pd.DataFrame:
    return q(sql, cache_key())


def missing(*tables: str) -> bool:
    absent = [t for t in tables if not table_exists(t)]
    if absent:
        st.info(f"Not built yet: {', '.join(f'`{t}`' for t in absent)}. Run the pipeline first.")
    return bool(absent)


def sql_list(values) -> str:
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def kpi_row(items: list[tuple[str, str]]) -> None:
    for col, (label, value) in zip(st.columns(len(items)), items):
        col.metric(label, value)


# --------------------------------------------------------------------------- Overview
def render_overview_tab() -> None:
    st.subheader("Lakehouse Table Availability")
    st.caption(f"Reading Delta Lake tables from `{get_lakehouse_root().resolve()}`")
    marker = refresh_marker()
    if marker:
        st.success(
            f"Data as of batch **{marker['batch_date']}**, published by Airflow run "
            f"`{marker['run_id']}` at {marker['refreshed_at'][:19]} UTC."
        )
    rows = []
    for layer, rel_path, description in EXPECTED_TABLES:
        exists = table_exists(rel_path)
        rows.append(
            {
                "Layer": layer,
                "Table": rel_path,
                "Status": "Ready" if exists else "Not built yet",
                "Rows": get_table_row_count(rel_path) if exists else 0,
                "Delta version": (marker or {})
                .get("gold_table_versions", {})
                .get(rel_path.split("/")[-1]),
                "Purpose": description,
            }
        )
    st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)


# --------------------------------------------------------------------------- 1. Finance
def render_finance_tab() -> None:
    if missing(
        "gold/gold_project_profitability",
        "gold/gold_project_summary",
        "gold/gold_department_finance",
    ):
        return
    months = run("SELECT DISTINCT year_month FROM {gold_project_profitability} ORDER BY 1")[
        "year_month"
    ].tolist()
    start, end = st.select_slider("Months", months, value=(months[0], months[-1]), key="fin_m")
    in_range = f"year_month BETWEEN '{start}' AND '{end}'"

    monthly = run(
        f"""
        SELECT year_month,
               sum(invoiced_revenue_eur) AS invoiced_revenue_eur,
               sum(credit_notes_eur)     AS credit_notes_eur,
               sum(net_revenue_eur)      AS net_revenue_eur,
               sum(labor_cost_eur)       AS labor_cost_eur,
               sum(gross_margin_eur)     AS gross_margin_eur
        FROM {{gold_project_profitability}} WHERE {in_range}
        GROUP BY 1 ORDER BY 1"""
    )
    expenses = run(
        f"""SELECT department, category, year_month, total_expense_eur
            FROM {{gold_department_finance}} WHERE {in_range}"""
    )
    t = monthly.sum(numeric_only=True)
    margin_pct = t.gross_margin_eur / t.net_revenue_eur * 100 if t.net_revenue_eur else 0
    kpi_row(
        [
            ("Net revenue", EUR.format(t.net_revenue_eur)),
            ("Credit notes", EUR.format(t.credit_notes_eur)),
            ("Labor cost (point-in-time)", EUR.format(t.labor_cost_eur)),
            ("Gross margin", f"{EUR.format(t.gross_margin_eur)} ({margin_pct:.1f}%)"),
            ("Expenses", EUR.format(expenses.total_expense_eur.sum())),
        ]
    )

    long = monthly.melt(
        id_vars="year_month",
        value_vars=["net_revenue_eur", "credit_notes_eur", "labor_cost_eur", "gross_margin_eur"],
        var_name="measure",
        value_name="eur",
    )
    st.plotly_chart(
        px.bar(long, x="year_month", y="eur", color="measure", barmode="group",
               title="Net revenue vs. credit notes, labor cost and margin (EUR)"),
        width="stretch",
    )  # fmt: skip

    st.markdown("#### Project margins & budget burn (project lifetime)")
    statuses = run("SELECT DISTINCT project_status FROM {gold_project_summary} ORDER BY 1")[
        "project_status"
    ].tolist()
    chosen = st.multiselect("Project status", statuses, default=statuses, key="fin_status")
    if not chosen:
        return
    summary = run(
        f"""SELECT project_id, client_id, project_status, budget_eur, net_revenue_eur,
                   labor_cost_eur, gross_margin_eur, gross_margin_pct, budget_utilization_pct
            FROM {{gold_project_summary}} WHERE project_status IN ({sql_list(chosen)})"""
    )
    left, right = st.columns(2)
    left.markdown("**Top 10 projects by gross margin**")
    left.dataframe(summary.nlargest(10, "gross_margin_eur"), hide_index=True)
    right.markdown("**Bottom 10 projects by gross margin**")
    right.dataframe(summary.nsmallest(10, "gross_margin_eur"), hide_index=True)

    burn = summary.assign(
        burn_bucket=pd.cut(
            summary.budget_utilization_pct,
            [-1, 50, 80, 100, 150, 300, float("inf")],
            labels=["<50%", "50–80%", "80–100%", "100–150%", "150–300%", ">300%"],
        )
    )
    over = (summary.budget_utilization_pct > 100).sum()
    st.plotly_chart(
        px.histogram(burn, x="burn_bucket", color="project_status",
                     category_orders={"burn_bucket": list(burn.burn_bucket.cat.categories)},
                     title=f"Budget burn: cumulative labor cost / budget "
                           f"({over} of {len(summary)} projects over budget)"),
        width="stretch",
    )  # fmt: skip

    st.markdown("#### Departmental expenses")
    left, right = st.columns([3, 2])
    left.plotly_chart(
        px.bar(expenses.groupby(["department", "category"], as_index=False).total_expense_eur.sum(),
               x="department", y="total_expense_eur", color="category",
               title="Expenses by department and category (EUR)"),
        width="stretch",
    )  # fmt: skip
    # Headcount/capacity repeat on every category row: take them once per department-month.
    dept = run(
        f"""
        WITH dm AS (
            SELECT department, year_month, sum(total_expense_eur) AS expense_eur,
                   max(avg_headcount) AS avg_headcount, max(capacity_hours) AS capacity_hours,
                   max(billable_hours) AS billable_hours
            FROM {{gold_department_finance}} WHERE {in_range} GROUP BY 1, 2)
        SELECT department,
               round(sum(expense_eur), 0) AS expense_eur,
               round(avg(avg_headcount), 1) AS avg_headcount,
               round(sum(expense_eur) / nullif(sum(avg_headcount), 0), 0)
                   AS expense_per_head_month_eur,
               round(100 * sum(billable_hours) / nullif(sum(capacity_hours), 0), 1)
                   AS billable_utilization_pct
        FROM dm GROUP BY 1 ORDER BY expense_eur DESC"""
    )
    right.dataframe(dept, hide_index=True, width="stretch")


# --------------------------------------------------------------------------- 2. HR
def compa_bucket_sql() -> str:
    return """CASE WHEN compa_ratio < 0.9 THEN '1. < 0.90 (underpaid)'
                   WHEN compa_ratio <= 1.1 THEN '2. 0.90–1.10'
                   ELSE '3. > 1.10 (overpaid)' END"""


def render_hr_tab() -> None:
    if missing("gold/gold_hr_enps_analytics", "gold/gold_hr_enps_drivers"):
        return
    waves = run(
        """SELECT survey_wave, min(wave_start) AS wave_start,
                  max(attrition_window_end) AS window_end,
                  max(attrition_window_days) AS window_days
           FROM {gold_hr_enps_analytics} WHERE survey_wave IS NOT NULL GROUP BY 1 ORDER BY 1"""
    )
    labels = {
        int(r.survey_wave): f"Wave {int(r.survey_wave)} (from {r.wave_start:%Y-%m-%d})"
        for r in waves.itertuples()
    }
    c1, c2 = st.columns(2)
    wave = c1.selectbox("Survey wave", list(labels), format_func=labels.get, key="hr_wave")
    depts = run("SELECT DISTINCT department FROM {gold_hr_enps_analytics} ORDER BY 1")[
        "department"
    ].tolist()
    chosen = c2.multiselect("Departments", depts, default=depts, key="hr_dept")
    if not chosen:
        return
    where = f"survey_wave = {int(wave)} AND department IN ({sql_list(chosen)})"

    by_wave = run(
        """SELECT survey_wave, sum(respondent_count) AS respondents,
                  round(100.0 * (sum(promoter_count) - sum(detractor_count))
                        / nullif(sum(respondent_count), 0), 1) AS enps
           FROM {gold_hr_enps_analytics} GROUP BY 1 ORDER BY 1"""
    )
    cells = run(f"SELECT * FROM {{gold_hr_enps_analytics}} WHERE {where}")
    resp = cells.respondent_count.sum()
    head = cells.headcount_at_wave_start.sum()
    enps = (cells.promoter_count.sum() - cells.detractor_count.sum()) / resp * 100 if resp else 0
    window = waves.set_index("survey_wave").loc[wave]
    kpi_row(
        [
            ("eNPS (selection)", f"{enps:+.1f}"),
            ("Respondents", f"{resp:,} ({resp / head:.0%} of {head:,})" if head else f"{resp:,}"),
            ("Voluntary leavers", f"{cells.voluntary_leavers.sum():,}"),
            ("Involuntary leavers", f"{cells.involuntary_leavers.sum():,}"),
        ]
    )
    st.caption(
        f"Attrition window for this wave: {window.wave_start:%Y-%m-%d} → "
        f"{window.window_end:%Y-%m-%d} ({int(window.window_days)} days); cohort = employees "
        "active on the wave's first day. Windows differ by wave, so compare rates per day."
    )

    left, right = st.columns(2)
    left.plotly_chart(
        px.line(by_wave, x="survey_wave", y="enps", markers=True, text="enps",
                title="Company eNPS by wave", range_y=[-100, 100]),
        width="stretch",
    )  # fmt: skip
    dept_enps = run(
        f"""SELECT department, sum(respondent_count) AS respondents,
                   round(100.0 * (sum(promoter_count) - sum(detractor_count))
                         / nullif(sum(respondent_count), 0), 1) AS enps
            FROM {{gold_hr_enps_analytics}} WHERE {where} GROUP BY 1 ORDER BY enps"""
    )
    right.plotly_chart(
        px.bar(dept_enps, x="enps", y="department", orientation="h", text="enps",
               hover_data=["respondents"], title="eNPS by department", range_x=[-100, 100]),
        width="stretch",
    )  # fmt: skip

    drivers = run(
        f"""SELECT question_id || ' ' || dimension AS driver,
                   round(sum(score_sum) / sum(answer_count), 2) AS avg_score,
                   sum(answer_count) AS answers
            FROM {{gold_hr_enps_drivers}} WHERE {where} GROUP BY 1 ORDER BY 1 DESC"""
    )
    st.plotly_chart(
        px.bar(drivers, x="avg_score", y="driver", orientation="h", text="avg_score",
               range_x=[1, 5], hover_data=["answers"],
               title="Driver breakdown Q02–Q10 (average score, 1–5)"),
        width="stretch",
    )  # fmt: skip

    st.markdown("#### Attrition breakdown")
    left, mid = st.columns(2)
    for col, dim in ((left, "department"), (mid, "work_mode")):
        attr = run(
            f"""SELECT {dim}, sum(headcount_at_wave_start) AS headcount,
                       sum(voluntary_leavers) AS voluntary, sum(involuntary_leavers) AS involuntary
                FROM {{gold_hr_enps_analytics}} WHERE {where} GROUP BY 1 ORDER BY 1"""
        )
        for kind in ("voluntary", "involuntary"):
            attr[f"{kind}_pct"] = (
                100 * attr[kind] / attr.headcount.where(attr.headcount > 0)
            ).round(2)
        attr = attr.drop(columns=["voluntary", "involuntary"])
        col.plotly_chart(
            px.bar(attr.melt(id_vars=[dim, "headcount"], var_name="type", value_name="pct"),
                   x=dim, y="pct", color="type", hover_data=["headcount"],
                   title=f"Attrition % by {dim} (wave window)"),
            width="stretch",
        )  # fmt: skip
    if table_exists("gold/gold_employee_churn_features"):
        snapshots = run(
            "SELECT DISTINCT snapshot_date FROM {gold_employee_churn_features} ORDER BY 1 DESC"
        )["snapshot_date"]
        snap = st.selectbox(
            "Churn snapshot (compa_ratio view)", snapshots,
            format_func=lambda d: f"{d:%Y-%m-%d}", key="hr_snap",
        )  # fmt: skip
        compa = run(
            f"""SELECT {compa_bucket_sql()} AS compa_ratio_bucket, count(*) AS employees,
                       round(100.0 * avg(churned_within_quarter), 2) AS churn_pct_next_90d,
                       bool_and(label_complete) AS label_complete
                FROM {{gold_employee_churn_features}}
                WHERE snapshot_date = DATE '{pd.Timestamp(snap):%Y-%m-%d}'
                  AND department IN ({sql_list(chosen)})
                GROUP BY 1 ORDER BY 1"""
        )
        st.plotly_chart(
            px.bar(compa, x="compa_ratio_bucket", y="churn_pct_next_90d", text="churn_pct_next_90d",
                   hover_data=["employees", "label_complete"],
                   title="Churn within 90 days by compa_ratio bucket (pay vs. peer median)"),
            width="stretch",
        )  # fmt: skip

    render_churn_model()

    st.markdown("#### Written employee comments")
    if missing("gold/gold_hr_survey_comments"):
        return
    c1, c2, c3 = st.columns([1, 1, 2])
    mode_values = run("SELECT DISTINCT work_mode FROM {gold_hr_survey_comments} ORDER BY 1")
    modes = c1.multiselect("Work mode", mode_values["work_mode"].tolist(), key="hr_c_mode")
    cats = c2.multiselect("eNPS category", ["Promoter", "Passive", "Detractor"], key="hr_c_cat")
    text = c3.text_input("Search text", key="hr_c_text")
    filters = [where]
    if modes:
        filters.append(f"work_mode IN ({sql_list(modes)})")
    if cats:
        filters.append(f"enps_category IN ({sql_list(cats)})")
    if text:
        filters.append(f"comment ILIKE '%' || {sql_list([text])} || '%'")
    comments = run(
        f"""SELECT survey_date, department, seniority_level, work_mode, enps_score, enps_category,
                   comment
            FROM {{gold_hr_survey_comments}} WHERE {" AND ".join(filters)}
            ORDER BY survey_date DESC"""
    )
    st.caption(f"{len(comments):,} comments (anonymous: no employee identifiers are published).")
    st.dataframe(comments, hide_index=True, width="stretch", height=320)


def render_churn_model() -> None:
    """Bonus: out-of-time churn model results (`spark_jobs/ml/train_churn_model.py`)."""
    if not table_exists("gold/gold_churn_model_metrics"):
        return
    st.markdown("#### Churn model (out-of-time, Spark MLlib)")
    metrics = run("SELECT * FROM {gold_churn_model_metrics}")
    first = metrics.iloc[0]
    st.caption(
        f"Trained on snapshot(s) {first.train_snapshots} ({first.train_rows:,} employees, "
        f"{first.train_positives} churned), evaluated on {first.test_snapshot} "
        f"({first.test_rows:,} employees, {first.test_positives} churned within 90 days). "
        "Only snapshots whose label was known on the test date are used for training."
    )
    wide = metrics.pivot_table(index="model", columns="metric", values="value").round(3)
    st.dataframe(wide, width="stretch")
    imp = run(
        """SELECT model, feature, importance, rank FROM {gold_churn_feature_importance}
           WHERE rank <= 10"""
    )
    left, right = st.columns(2)
    for col, model, label in (
        (left, "logistic_regression", "Logistic regression: standardized coefficient"),
        (right, "gradient_boosted_trees", "Gradient-boosted trees: feature importance"),
    ):
        part = imp[imp.model == model].sort_values("rank", ascending=False)
        col.plotly_chart(
            px.bar(part, x="importance", y="feature", orientation="h", title=label),
            width="stretch",
        )


# --------------------------------------------------------------------------- 3. CRM
def render_crm_tab() -> None:
    if missing("gold/gold_client_engagement"):
        return
    bounds = run(
        "SELECT min(event_date) AS lo, max(event_date) AS hi FROM {gold_client_engagement}"
    )
    lo, hi = bounds.lo[0].date(), bounds.hi[0].date()
    c1, c2 = st.columns([2, 2])
    dates = c1.date_input("Event dates", (lo, hi), min_value=lo, max_value=hi, key="crm_d")
    if not isinstance(dates, tuple) or len(dates) != 2:
        return
    tiers = run("SELECT DISTINCT client_tier FROM {gold_client_engagement} ORDER BY 1")[
        "client_tier"
    ].tolist()
    chosen = c2.multiselect("Client tier", tiers, default=tiers, key="crm_tier")
    if not chosen:
        return
    where = (
        f"event_date BETWEEN DATE '{dates[0]}' AND DATE '{dates[1]}' "
        f"AND client_tier IN ({sql_list(chosen)})"
    )
    k = run(
        f"""SELECT sum(event_count) AS events,
                   sum(event_count) FILTER (WHERE client_id = 'VIP_CORP_001') AS vip_events,
                   sum(avg_api_latency_ms * event_count) FILTER (WHERE event_type = 'api_call')
                     / sum(event_count) FILTER (WHERE event_type = 'api_call') AS latency_ms,
                   sum(critical_ticket_count) AS critical_tickets,
                   sum(weighted_arr_delta_eur) AS weighted_arr
            FROM {{gold_client_engagement}} WHERE {where}"""
    ).iloc[0]
    events = k.events or 0
    kpi_row(
        [
            ("Events", f"{events:,.0f}"),
            ("VIP_CORP_001 share", f"{(k.vip_events or 0) / events:.2%}" if events else "–"),
            ("Avg API latency", f"{k.latency_ms:,.0f} ms" if pd.notna(k.latency_ms) else "–"),
            ("Critical tickets", f"{k.critical_tickets or 0:,.0f}"),
            ("Weighted ARR pipeline Δ", EUR.format(k.weighted_arr or 0)),
        ]
    )

    mix = run(
        f"""SELECT client_tier, event_type, sum(event_count) AS events
            FROM {{gold_client_engagement}} WHERE {where} GROUP BY 1, 2"""
    )
    left, right = st.columns(2)
    left.plotly_chart(
        px.bar(mix, x="client_tier", y="events", color="event_type",
               title="Event volume by client tier and event type"),
        width="stretch",
    )  # fmt: skip
    weekly = run(
        f"""SELECT date_trunc('week', event_date) AS week,
                   100.0 * sum(event_count) FILTER (WHERE client_id = 'VIP_CORP_001')
                     / sum(event_count) AS vip_share_pct,
                   sum(avg_api_latency_ms * event_count) FILTER (WHERE event_type = 'api_call')
                     / sum(event_count) FILTER (WHERE event_type = 'api_call') AS avg_latency_ms,
                   sum(critical_ticket_count) AS critical_tickets
            FROM {{gold_client_engagement}} WHERE {where} GROUP BY 1 ORDER BY 1"""
    )
    right.plotly_chart(
        px.line(weekly, x="week", y="vip_share_pct", markers=True,
                title="VIP_CORP_001 share of events (% per week)"),
        width="stretch",
    )  # fmt: skip
    left, right = st.columns(2)
    left.plotly_chart(
        px.line(weekly, x="week", y="avg_latency_ms", markers=True,
                title="Average API latency (ms, weekly, event-weighted)"),
        width="stretch",
    )  # fmt: skip
    right.plotly_chart(
        px.bar(weekly, x="week", y="critical_tickets", title="Critical support tickets per week"),
        width="stretch",
    )  # fmt: skip
    top = run(
        f"""SELECT client_id, client_tier, sum(event_count) AS events,
                   sum(critical_ticket_count) AS critical_tickets
            FROM {{gold_client_engagement}} WHERE {where}
            GROUP BY 1, 2 ORDER BY events DESC LIMIT 10"""
    )
    st.markdown("**Top 10 clients by event volume**")
    st.dataframe(top, hide_index=True, width="stretch")


# --------------------------------------------------------------------------- 4. DQ
def render_dq_tab() -> None:
    if missing("dq/dq_audit_results"):
        return
    layers = run("SELECT DISTINCT layer FROM {dq_audit_results} ORDER BY 1")["layer"].tolist()
    chosen = st.multiselect("Layers", layers, default=layers, key="dq_layers")
    if not chosen:
        return
    where = f"layer IN ({sql_list(chosen)})"
    status = run(
        f"""SELECT status, count(*) AS n FROM {{dq_audit_results}} WHERE {where} GROUP BY 1"""
    ).set_index("status")["n"]
    latest = run("SELECT max(batch_date) AS d FROM {dq_audit_results}").d[0]
    kpi_row(
        [
            ("Latest batch audited", f"{latest:%Y-%m-%d}"),
            ("PASS", f"{status.get('PASS', 0):,}"),
            ("WARN", f"{status.get('WARN', 0):,}"),
            ("FAIL", f"{status.get('FAIL', 0):,}"),
        ]
    )

    # Silver jobs log `duplicate_rate` (total = rows ingested, failed = superseded duplicates)
    # and `quarantine_ratio` (on de-duplicated rows, failed = invalid rows quarantined).
    volumes = run(
        """
        WITH a AS (
            SELECT batch_date, table_name,
                   max(total_count) FILTER (WHERE check_name = 'duplicate_rate')    AS dup_total,
                   max(failed_count) FILTER (WHERE check_name = 'duplicate_rate')   AS dup_failed,
                   max(total_count) FILTER (WHERE check_name = 'quarantine_ratio')  AS q_total,
                   max(failed_count) FILTER (WHERE check_name = 'quarantine_ratio') AS q_failed
            FROM {dq_audit_results}
            WHERE layer = 'silver' AND check_name IN ('duplicate_rate', 'quarantine_ratio')
            GROUP BY 1, 2)
        SELECT batch_date, table_name,
               coalesce(dup_total, q_total)                   AS ingested_rows,
               coalesce(q_failed, 0) + coalesce(dup_failed, 0) AS quarantined_rows
        FROM a WHERE coalesce(dup_total, q_total) IS NOT NULL"""
    )
    if not volumes.empty:
        tables = sorted(volumes.table_name.unique())
        default = [t for t in tables if t == "silver_timesheets"] or tables[:1]
        pick = st.multiselect("Tables (ingested vs. quarantined)", tables, default=default,
                              key="dq_vol")  # fmt: skip
        daily = (
            volumes[volumes.table_name.isin(pick)]
            .groupby("batch_date", as_index=False)[["ingested_rows", "quarantined_rows"]]
            .sum()
        )
        daily["quarantine_pct"] = (100 * daily.quarantined_rows / daily.ingested_rows).round(2)
        st.plotly_chart(
            px.bar(daily.melt(id_vars=["batch_date", "quarantine_pct"], var_name="rows",
                              value_name="count"),
                   x="batch_date", y="count", color="rows", barmode="overlay",
                   hover_data=["quarantine_pct"],
                   title="Daily rows ingested (Bronze) vs. quarantined (Silver)"),
            width="stretch",
        )  # fmt: skip

    history = run(
        f"""SELECT batch_date, status, count(*) AS checks
            FROM {{dq_audit_results}} WHERE {where} GROUP BY 1, 2 ORDER BY 1"""
    )
    st.plotly_chart(
        px.bar(history, x="batch_date", y="checks", color="status",
               color_discrete_map=STATUS_COLORS, title="Check outcomes per batch (run history)"),
        width="stretch",
    )  # fmt: skip

    failures = run(
        f"""SELECT layer, table_name, check_name, severity, status,
                   count(*) AS batches, sum(failed_count) AS failed_rows
            FROM {{dq_audit_results}} WHERE {where} AND status <> 'PASS'
            GROUP BY ALL ORDER BY batches DESC, failed_rows DESC"""
    )
    st.markdown("**Non-passing checks by rule and table**")
    if failures.empty:
        st.success("Every check passed for the selected layers.")
    else:
        st.plotly_chart(
            px.bar(failures, x="batches", y=failures.table_name + " · " + failures.check_name,
                   color="status", color_discrete_map=STATUS_COLORS, orientation="h",
                   hover_data=["failed_rows", "severity"],
                   labels={"y": "table · rule"}),
            width="stretch",
        )  # fmt: skip
        st.dataframe(failures, hide_index=True, width="stretch")

    st.markdown("**Latest run per layer**")
    st.dataframe(
        run(
            f"""SELECT * FROM {{dq_audit_results}}
                WHERE {where}
                QUALIFY batch_date = max(batch_date) OVER (PARTITION BY layer)
                ORDER BY layer, status DESC, table_name, check_name"""
        ),
        hide_index=True,
        width="stretch",
    )


def main() -> None:
    st.set_page_config(page_title="CorpTech Lakehouse Analytics", page_icon=":bar_chart:",
                       layout="wide")  # fmt: skip
    st.title("CorpTech Consulting — Enterprise Lakehouse")
    st.caption("Streamlit + DuckDB `delta_scan` over Gold marts and `dq_audit_results`.")

    with st.sidebar:
        st.header("Lakehouse Status")
        st.code(str(get_lakehouse_root()), language="text")
        if st.button("Refresh"):
            st.cache_data.clear()
            st.rerun()
        st.divider()
        for _, rel_path, _ in EXPECTED_TABLES:
            st.text(f"[{'Ready' if table_exists(rel_path) else 'Missing'}] {rel_path}")

    tabs = st.tabs(
        [
            "Home / Overview",
            "1. Finance & Profitability",
            "2. HR, Attrition & eNPS",
            "3. CRM Engagement",
            "4. Pipeline & DQ Health",
        ]
    )
    renderers = (render_overview_tab, render_finance_tab, render_hr_tab, render_crm_tab,
                 render_dq_tab)  # fmt: skip
    for tab, render in zip(tabs, renderers):
        with tab:
            render()


if __name__ == "__main__":
    main()
