# MyFinanceHub — PhonePe-only data platform

This branch supersedes the previous dual-source pilot. Gmail is transport for the PhonePe statement CSV only; bank alert parsing and Gmail/PhonePe cross-source reconciliation are retired. The existing RAW bank files and deployed tables are not deleted by these source changes.

## Architecture

PhonePe statement email → original and normalized volume → bronze.phonepe_transactions → silver.source_transactions_v2 → silver.transactions_v2 → silver.transactions (compatibility view) → existing Gold views and Gold actionable_insights.

PhonePe transaction IDs identify source events across overlapping statement exports. Original snapshots remain available, conflicting economic fields for the same ID are held out of financial metrics, and missing or malformed records are flagged. UPI references remain strings. Category labels are heuristic suggestions; unknown debits remain unclassified rather than assumed to be consumption.

## Cutover (not yet executed)

1. Review the draft pull request. Confirm the PhonePe-only source limitation is acceptable: salary, SIP deductions, card/NEFT payments and balances are not necessarily represented.
2. Save/clone current production tables or record their versions and pipeline settings before altering active datasets. Preserve historical bank data for rollback; do not delete the legacy RAW volume.
3. Repoint the scheduled RAW job to raw_layer_gmail_phonepe.ipynb only. The old raw_layer_gmail_ext.ipynb source is retired in this branch. Run the RAW notebook, verify the normalized volume, and stop the old bank alert job.
4. Validate the pipeline on a separate test target or staging environment first. The definitions contain fully qualified target names; for isolated testing change the catalog/schema names consistently (or use an isolated workspace). Configure Spark session timezone Asia/Kolkata.
5. Confirm the existing pipeline includes the new Silver and Gold definitions, not solely a fixed list of old files. The existing bronze/ingestion.py path now defines the PhonePe stream. Refresh/rebuild the Silver and Gold datasets after validation, ensuring the compatibility Silver view has no retained bank rows. Lakeflow may mark removed datasets inactive; confirm retention before committing the production cutover.
6. Verify compatibility with the existing FastAPI/Flutter UI. Legacy income, savings, ratio and health-score fields are NULL where unknown. The UI must show unavailable, not zero, and should use observed_credits and observed_debits for cash-flow metrics.

## Gold tables

- monthly_cashflow_v2: observed inflows, outflows, net flow, unclassified debits and repeat/review counts. Not salary, savings or net worth.
- source_quality_v2: invalid/conflicting event counts and ingestion freshness.
- category_spend_baseline_v2: compare completed months with prior observed active category months.
- recurring_payment_candidates_v2: evidence of potentially recurring payments, not verified subscriptions.
- actionable_insights: priority, evidence, suggested action, metric, coverage status.
- Existing Gold table names are retained; recognized merchant category expense totals are partial and unknown credits are not recognized as income.

## Acceptance queries

```sql
-- Must be empty
SELECT source, count(*) FROM myfinancehub.silver.transactions
WHERE source <> 'PHONEPE' GROUP BY source;

-- Must be empty
SELECT source_event_id, count(*) FROM myfinancehub.silver.source_transactions_v2
GROUP BY source_event_id HAVING count(*)>1;

-- Verify data quality before interpreting metrics
SELECT * FROM myfinancehub.gold.source_quality_v2;
SELECT * FROM myfinancehub.gold.monthly_cashflow_v2 ORDER BY month_start DESC;
SELECT * FROM myfinancehub.gold.actionable_insights ORDER BY as_of_date DESC;
```

The 25% / INR 500 spending deviation and 10% recurrence tolerance are design defaults, not personal financial recommendations. For budget targets, actual salary, SIP, complete savings, net worth and cash runway, independent verified inputs are required.

## Validation

Python syntax checks are possible outside Databricks; live Spark SQL analysis, data quality, actual statement format, pipeline migration, and frontend compatibility must be verified in the workspace before merge/cutover.
