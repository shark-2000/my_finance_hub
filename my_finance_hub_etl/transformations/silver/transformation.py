"""Compatibility view for existing Gold contracts; PhonePe is the sole source."""
from pyspark import pipelines as dp

@dp.materialized_view(name="myfinancehub.silver.transactions")
def transactions():
    return spark.sql("""
    SELECT CASE WHEN direction='credit' THEN 'credited' ELSE 'debited' END AS action,
      amount, description AS transaction_info, txn_date,
      date_format(txn_timestamp,'HH:mm:ss') AS txn_time,
      source_event_id AS txn_id, merchant AS txn_svc,
      CASE category WHEN 'Food delivery' THEN 'Food'
        WHEN 'Groceries' THEN 'Grocery' WHEN 'Transport' THEN 'Travel'
        ELSE category END AS svc_ctgr,
      source, upi_reference, instrument, 'PHONEPE_ONLY' AS coverage_status,
      current_timestamp() AS processedDate
    FROM myfinancehub.silver.transactions_v2 WHERE included_in_metrics
    """)
