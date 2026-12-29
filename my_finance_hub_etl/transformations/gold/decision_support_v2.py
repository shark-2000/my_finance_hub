"""Decision-support pilot. PhonePe-only observed transactions are not a complete bank ledger."""
from pyspark import pipelines as dp

@dp.materialized_view(name="myfinancehub.gold.monthly_cashflow_v2")
def monthly_cashflow_v2():
    return spark.sql("""
    SELECT date_trunc('MONTH',txn_date)::DATE AS month_start,
      sum(CASE WHEN included_in_metrics AND direction='credit' THEN amount ELSE 0 END) AS observed_credits,
      sum(CASE WHEN included_in_metrics AND direction='debit' THEN amount ELSE 0 END) AS observed_debits,
      cast(NULL AS DECIMAL(18,2)) AS identified_salary,
      sum(CASE WHEN included_in_metrics AND direction='credit'  THEN amount ELSE 0 END) AS other_credits,
      sum(CASE WHEN included_in_metrics AND direction='debit' AND category='Unclassified' THEN amount ELSE 0 END) AS unclassified_debits,
      sum(CASE WHEN included_in_metrics THEN CASE WHEN direction='credit' THEN amount ELSE -amount END ELSE 0 END) AS observed_net_flow,
      count_if(included_in_metrics) AS included_transactions,
      sum(CASE WHEN included_in_metrics THEN source_observation_count-1 ELSE 0 END) AS repeated_observations,
      count_if(NOT included_in_metrics) AS review_transactions,
      count(DISTINCT CASE WHEN included_in_metrics THEN txn_date END) AS days_with_observations,
      max(txn_date) AS latest_transaction_date,
      'PHONEPE_ONLY' AS coverage_status
    FROM myfinancehub.silver.transactions_v2
    GROUP BY date_trunc('MONTH',txn_date)::DATE
    """)

@dp.materialized_view(name="myfinancehub.gold.source_quality_v2")
def source_quality_v2():
    return spark.sql("""
    SELECT source, count(*) AS distinct_events,
      count_if(quality_status<>'VALID') AS invalid_events,
      count_if(quality_status='CONFLICT') AS conflicting_events,
      sum(source_observation_count-1) AS repeated_observations,
      count_if(upi_reference IS NULL) AS missing_valid_upi_reference,
      max(observed_at) AS latest_ingestion,
      max(txn_date) AS latest_transaction_date
    FROM myfinancehub.silver.source_transactions_v2 GROUP BY source
    """)

@dp.materialized_view(name="myfinancehub.gold.category_spend_baseline_v2")
def category_spend_baseline_v2():
    return spark.sql("""
    WITH monthly AS (
      SELECT trunc(txn_date,'MM') AS month_start, category, sum(amount) AS spent
      FROM myfinancehub.silver.transactions_v2
      WHERE included_in_metrics AND direction='debit'
        AND category NOT IN ('Unclassified','Refund candidate')
      GROUP BY trunc(txn_date,'MM'), category
    )
    SELECT c.month_start, c.category, c.spent AS observed_spend,
      avg(b.spent) AS baseline_spend,
      count(b.month_start) AS baseline_months,
      c.spent-avg(b.spent) AS variance_amount,
      CASE WHEN avg(b.spent)>0 THEN round(100*(c.spent-avg(b.spent))/avg(b.spent),2) END AS variance_pct,
      'Prior three calendar months with activity in category; coverage unverified' AS baseline_method
    FROM monthly c LEFT JOIN monthly b ON b.category=c.category
      AND b.month_start>=add_months(c.month_start,-3) AND b.month_start<c.month_start
    WHERE c.month_start<trunc(current_date(),'MM')
    GROUP BY c.month_start,c.category,c.spent
    """)

@dp.materialized_view(name="myfinancehub.gold.recurring_payment_candidates_v2")
def recurring_payment_candidates_v2():
    return spark.sql("""
    WITH payments AS (
      SELECT upper(trim(merchant)) AS merchant_key, amount, txn_date,
        trunc(txn_date,'MM') AS month_start
      FROM myfinancehub.silver.transactions_v2
      WHERE included_in_metrics AND direction='debit' AND merchant<>''
        AND category<>'Refund candidate'
        AND txn_date>=add_months(trunc(current_date(),'MM'),-4)
        AND txn_date<trunc(current_date(),'MM')
    ), per_month AS (
      SELECT merchant_key,month_start,count(*) AS n,sum(amount) AS amount,max(txn_date) AS last_payment
      FROM payments GROUP BY merchant_key,month_start
    )
    SELECT merchant_key, count(*) AS observed_months, avg(amount) AS typical_monthly_amount,
      min(amount) AS minimum_amount,max(amount) AS maximum_amount,max(last_payment) AS last_payment,
      'POSSIBLE_RECURRING_PAYMENT' AS status
    FROM per_month
    GROUP BY merchant_key
    HAVING count(*)>=3 AND max(n)=1 AND min(amount)>0 AND max(amount)<=min(amount)*1.10
    """)

@dp.materialized_view(name="myfinancehub.gold.actionable_insights")
def actionable_insights():
    return spark.sql("""
    WITH insights AS (
      SELECT 'DATA_QUALITY' AS insight_type, 'HIGH' AS priority, source AS subject,
        current_date() AS as_of_date, cast(invalid_events AS DOUBLE) AS metric_value,
        cast(0 AS DOUBLE) AS comparison_value, 'events' AS unit,
        'Review invalid transactions before relying on totals' AS suggested_action,
        'Invalid amounts, dates, directions or rescued CSV fields' AS evidence
      FROM myfinancehub.gold.source_quality_v2 WHERE invalid_events>0
      UNION ALL
      SELECT 'REVIEW_EVENTS', 'HIGH', 'Statement record conflicts or invalid rows', month_start,
        cast(review_transactions AS DOUBLE), cast(0 AS DOUBLE), 'events',
        'Review conflicting or invalid statement records before including them in totals',
        'Invalid or conflicting source events excluded from observed cashflow'
      FROM myfinancehub.gold.monthly_cashflow_v2 WHERE review_transactions>0
      UNION ALL
      SELECT 'UNCATEGORIZED_OUTFLOW', 'MEDIUM', 'Unclassified debits', month_start,
        cast(unclassified_debits AS DOUBLE), cast(NULL AS DOUBLE), 'INR',
        'Review merchants and distinguish expenses, transfers and investments',
        'Unclassified outflows are not assumed to be consumption'
      FROM myfinancehub.gold.monthly_cashflow_v2 WHERE unclassified_debits>0
      UNION ALL
      SELECT 'SPEND_INCREASE', 'MEDIUM', category, month_start,
        cast(observed_spend AS DOUBLE), cast(baseline_spend AS DOUBLE), 'INR',
        'Check transactions responsible for the category increase',
        concat('Observed spend is ',cast(variance_pct AS STRING),'% above prior three active months')
      FROM myfinancehub.gold.category_spend_baseline_v2
      WHERE baseline_months=3 AND variance_pct>=25 AND variance_amount>=500
      UNION ALL
      SELECT 'RECURRING_CANDIDATE', 'LOW', merchant_key,last_payment,
        cast(typical_monthly_amount AS DOUBLE), cast(NULL AS DOUBLE), 'INR/month',
        'Confirm whether the recurring payment is still needed',
        'One similar debit per observed month for at least three months'
      FROM myfinancehub.gold.recurring_payment_candidates_v2
    )
    SELECT sha2(concat_ws('|',insight_type,subject,cast(as_of_date AS STRING)),256) AS insight_id,
      *, 'PHONEPE_ONLY' AS confidence_status
    FROM insights
    """)
