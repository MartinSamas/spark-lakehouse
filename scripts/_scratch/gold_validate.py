"""Cross-check Gold KPIs against independent Spark SQL over Silver (temporary)."""

from spark_jobs.common.spark_session import get_spark_session

s = get_spark_session("gold-validate", master="local[4]")
s.sparkContext.setLogLevel("ERROR")
R = "/opt/workspace/lakehouse"
for zone, tables in {
    "silver": ["silver_invoices", "silver_timesheets", "silver_employees_scd2", "silver_expenses",
               "silver_crm_events", "silver_survey_responses"],
    "gold": ["gold_project_profitability", "gold_project_summary", "gold_department_finance",
             "gold_client_engagement", "gold_hr_enps_analytics", "gold_hr_enps_drivers",
             "gold_employee_churn_features"],
}.items():
    for t in tables:
        s.read.format("delta").load(f"{R}/{zone}/{t}").createOrReplaceTempView(t)


def q(label, sql):
    print(f"RESULT {label}: {[tuple(r) for r in s.sql(sql).collect()]}", flush=True)


q("rows per gold table", " UNION ALL ".join(
    f"SELECT '{t}', count(*) FROM {t}" for t in [
        "gold_project_profitability", "gold_project_summary", "gold_department_finance",
        "gold_client_engagement", "gold_hr_enps_analytics", "gold_hr_enps_drivers",
        "gold_employee_churn_features"]))
q("net revenue gold vs silver", """
  SELECT round((SELECT sum(net_revenue_eur) FROM gold_project_profitability), 0),
         round((SELECT sum(amount_eur) FROM silver_invoices), 0)""")
q("credit notes gold vs silver", """
  SELECT round((SELECT sum(credit_notes_eur) FROM gold_project_profitability), 0),
         round((SELECT sum(amount_eur) FROM silver_invoices WHERE is_credit_note), 0)""")
q("labor cost gold vs independent PIT SQL", """
  SELECT round((SELECT sum(labor_cost_eur) FROM gold_project_profitability), 0),
         round((SELECT sum(t.hours * e.hourly_rate_eur) FROM silver_timesheets t
                JOIN silver_employees_scd2 e ON t.emp_id = e.emp_id
                 AND t.work_date BETWEEN e.valid_from AND e.valid_to), 0),
         round((SELECT sum(t.hours * e.hourly_rate_eur) FROM silver_timesheets t
                JOIN silver_employees_scd2 e ON t.emp_id = e.emp_id AND e.is_current), 0)""")
q("company margin / top-bottom margin projects", """
  SELECT round(sum(gross_margin_eur)/sum(net_revenue_eur)*100, 1),
         min(gross_margin_pct), percentile(gross_margin_pct, 0.5), max(gross_margin_pct)
  FROM gold_project_summary WHERE net_revenue_eur > 0""")
q("budget utilization distribution (summary)", """
  SELECT percentile(budget_utilization_pct, array(0.1, 0.5, 0.9)), max(budget_utilization_pct),
         sum(int(budget_utilization_pct > 100)) FROM gold_project_summary""")
q("expenses gold vs silver", """
  SELECT round((SELECT sum(total_expense_eur) FROM gold_department_finance), 0),
         round((SELECT sum(amount_eur) FROM silver_expenses), 0)""")
q("dept utilization & headcount by month (Engineering)", """
  SELECT DISTINCT year_month, avg_headcount, billable_utilization_pct FROM gold_department_finance
  WHERE department = 'Engineering' ORDER BY year_month""")
q("headcount sum latest month", """
  SELECT year_month, sum(h) FROM (SELECT DISTINCT department, year_month, avg_headcount h
  FROM gold_department_finance) GROUP BY year_month ORDER BY year_month""")
q("crm events & VIP share", """
  SELECT sum(event_count), round(sum(CASE WHEN client_id='VIP_CORP_001' THEN event_count END)
         / sum(event_count) * 100, 2), round(sum(avg_api_latency_ms * event_count)
         / sum(CASE WHEN avg_api_latency_ms IS NOT NULL THEN event_count END), 1),
         sum(critical_ticket_count) FROM gold_client_engagement""")
q("eNPS company per wave: gold rollup vs direct silver", """
  SELECT g.survey_wave, g.enps, s.enps, g.n FROM
   (SELECT survey_wave, round((sum(promoter_count)-sum(detractor_count))/sum(respondent_count)*100,1) enps,
           sum(respondent_count) n FROM gold_hr_enps_analytics GROUP BY survey_wave) g
  JOIN (SELECT survey_wave, round((sum(int(enps_score>=9))-sum(int(enps_score<=6)))/count(*)*100,1) enps
        FROM silver_survey_responses GROUP BY survey_wave) s USING (survey_wave) ORDER BY 1""")
q("attrition per wave (company)", """
  SELECT survey_wave, sum(headcount_at_wave_start), sum(voluntary_leavers), sum(involuntary_leavers),
         min(wave_start), min(attrition_window_end)
  FROM gold_hr_enps_analytics GROUP BY survey_wave ORDER BY 1""")
q("total leavers in scd2 vs leavers counted", """
  SELECT (SELECT count(DISTINCT emp_id) FROM silver_employees_scd2 WHERE termination_date IS NOT NULL),
         (SELECT sum(voluntary_leavers + involuntary_leavers) FROM gold_hr_enps_analytics)""")
q("driver averages wave 1 (company)", """
  SELECT question_id, dimension, round(sum(score_sum)/sum(answer_count), 2) FROM gold_hr_enps_drivers
  WHERE survey_wave = 1 GROUP BY 1, 2 ORDER BY 1""")
q("churn snapshot", """
  SELECT snapshot_date, count(*), sum(churned_within_quarter), round(avg(churned_within_quarter)*100, 1),
         sum(int(churned_within_quarter IS NULL)), bool_and(label_complete),
         round(avg(int(responded_survey))*100, 1), round(avg(compa_ratio), 3), round(avg(avg_daily_hours), 2)
  FROM gold_employee_churn_features GROUP BY snapshot_date""")
q("churn by type & by wave-1 eNPS category", """
  SELECT churn_type_label, count(*) FROM gold_employee_churn_features
  WHERE churned_within_quarter = 1 GROUP BY 1""")
q("churn rate by eNPS bucket (signal sanity)", """
  SELECT CASE WHEN enps_score IS NULL THEN 'no response' WHEN enps_score >= 9 THEN 'promoter'
         WHEN enps_score >= 7 THEN 'passive' ELSE 'detractor' END b, count(*),
         round(avg(churned_within_quarter)*100, 1)
  FROM gold_employee_churn_features GROUP BY 1 ORDER BY 1""")
q("churn rate by compa_ratio bucket", """
  SELECT CASE WHEN compa_ratio < 0.9 THEN '<0.9' WHEN compa_ratio <= 1.1 THEN '0.9-1.1' ELSE '>1.1' END,
         count(*), round(avg(churned_within_quarter)*100, 1)
  FROM gold_employee_churn_features GROUP BY 1 ORDER BY 1""")
