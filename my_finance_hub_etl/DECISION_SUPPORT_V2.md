# MyFinanceHub decision support pilot (v2)

## Why this is parallel

The existing Gold reports and private application consume `myfinancehub.silver.transactions` and the established Gold contracts. This feature adds 1 Bronze stream, 2 Silver materialized views, and 5 Gold views without changing those contracts or deploying anything. The old Gold financial-health score is not evidence of complete financial health: missing credits can alter ratios, transfers may be misclassified, and general credits can be refunds or transfers.

## Execution

1. Verify that the combined Gmail + PhonePe RAW notebook succeeded and normalized files are in `/Volumes/myfinancehub/raw/phonepe_normalized`.
2. In a test pipeline (or a controlled update of the existing pipeline), add the three new files under transformations. If using a separate pipeline, read the existing Bronze Gmail table as an external dataset; do NOT include its existing definition.
3. Configure Spark session time zone `Asia/Kolkata`. Confirm permission to read the volumes and create tables in Bronze, Silver and Gold.
4. Run a pipeline validation / dry run, then refresh the pilot datasets. Do not change production consumers until reconciliation checks pass.
5. Run the queries below and compare a sample against bank and PhonePe statements. The baseline is provisional until bank statement coverage is established.

## Contracts

| Dataset | Purpose |
|---|---|
| bronze.phonepe_transactions | All normalized statement snapshots; preserves IDs and amounts as text, source-file metadata |
| silver.source_transactions_v2 | One latest observation per source event, quality and repeat counts |
| silver.transactions_v2 | Exact one-to-one UPI reconciliation; retain unmatched events, hold ambiguous matches out of pilot metrics |
| gold.monthly_cashflow_v2 | Observed credits/debits, identified salary, unclassified debits, observed net flow, review and coverage indicators |
| gold.source_quality_v2 | Ingestion freshness, invalid events, repeated observations, missing references |
| gold.category_spend_baseline_v2 | Completed-month comparison with prior three active category months |
| gold.recurring_payment_candidates_v2 | Candidate recurring merchants, not verified subscriptions |
| gold.actionable_insights | Reason, evidence, metric, comparison, priority, next action and confidence |

## Acceptance queries (run in Databricks)
```sql
-- Must be empty: canonical source event duplicates.
SELECT source, source_event_id, count(*) AS n
FROM myfinancehub.silver.source_transactions_v2 GROUP BY ALL HAVING n>1;

-- Must be empty: ambiguous rows included in metrics.
SELECT count(*) AS violations
FROM myfinancehub.silver.transactions_v2
WHERE reconciliation_status='AMBIGUOUS' AND included_in_metrics HAVING count(*)>0;

-- Inspect quality and unmatched coverage.
SELECT * FROM myfinancehub.gold.source_quality_v2;
SELECT reconciliation_status, source, count(*) AS n, sum(amount) AS amount
FROM myfinancehub.silver.transactions_v2 GROUP BY ALL;
SELECT * FROM myfinancehub.gold.actionable_insights ORDER BY
  CASE priority WHEN 'HIGH' THEN 1 WHEN 'MEDIUM' THEN 2 ELSE 3 END, as_of_date DESC;
```

Use synthetic data for development; never commit statements or credentials. A 12-digit UPI reference plus date, direction and amount is a conservative candidate key, not proof of account-level identity. Distinct valid references, transactions without references, missing records, app-specific transfers and unmatched duplicates still need reconciliation to bank statements. Observed net flow is not savings or net worth. Missing income does not mean zero income. The pilot does not infer investment balances, emergency-fund runway, loan obligations, or affordability.

## Next iteration before cutover

- Fix legacy Gmail same-day overwrites by publishing immutable per-run files, use a stable glob, then validate historical backfill and checkpoint behavior. This branch deliberately leaves that live ingestion unchanged.
- Add account registry, verified bank statement coverage, explicit transfer pairing, refund matching, merchant aliases and human-reviewed transaction overrides. Do not equate third-party transfers with own-account transfers.
- Add user-maintained monthly budget targets and recurring bill confirmations; calculate variance against those targets, not just historic spend. Add balances and liabilities only from verified records for runway and net worth.
- After reconciliation, migrate existing Gold reports to the canonical ledger and expose actionable_insights in FastAPI / Flutter; retain existing column contracts.
- The initial category increase threshold (25% and INR 500) and recurrence tolerance (10%) are configurable design defaults, not personal financial recommendations.

## Validation status

Python syntax checks and static source inspection only. Spark/Databricks integration, pipeline dependencies, timestamp parsing, source schema and real reconciliation must be tested in the workspace before merge or cutover.
