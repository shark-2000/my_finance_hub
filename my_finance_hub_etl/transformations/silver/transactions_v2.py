"""PhonePe-only canonical source events and ledger. No bank-alert dependency."""
from pyspark import pipelines as dp

@dp.materialized_view(name="myfinancehub.silver.source_transactions_v2")
def source_transactions_v2():
    return spark.sql(r"""
    WITH normalized AS (
      SELECT *,
        trim(regexp_replace(concat(transaction_date, ' ', transaction_time),
          r'[\s\p{Z}\uFEFF]+', ' ')) AS timestamp_text
      FROM myfinancehub.bronze.phonepe_transactions
    ), parsed AS (
      SELECT 'PHONEPE' AS source,
        coalesce(nullif(trim(transaction_id),''),
          sha2(to_json(named_struct('date',transaction_date,'time',transaction_time,
            'detail',transaction_details,'ref',upi_reference,'amount',amount)),256)) AS source_event_id,
        nullif(trim(transaction_id),'') AS phonepe_id,
        coalesce(try_to_timestamp(timestamp_text, 'yyyy-MM-dd HH:mm'),
          try_to_timestamp(timestamp_text, 'yyyy-MM-dd HH:mm:ss'),
          try_cast(timestamp_text AS TIMESTAMP),
          try_to_timestamp(timestamp_text, 'dd-MM-yyyy HH:mm'),
          try_to_timestamp(timestamp_text, 'dd MMM yyyy HH:mm'),
          try_to_timestamp(timestamp_text, 'dd/MM/yyyy HH:mm')) AS txn_timestamp,
        trim(transaction_details) AS description,
        trim(upi_reference) AS raw_upi_reference,
        trim(regexp_replace(transaction_details, '(?i)^(paid to|received from|payment to) +', '')) AS merchant,
        trim(payment_instrument) AS instrument,
        CASE WHEN lower(transaction_type) LIKE '%credit%' THEN 'credit'
             WHEN lower(transaction_type) LIKE '%debit%' THEN 'debit' ELSE 'unknown' END AS direction,
        try_cast(replace(cast(amount AS STRING),',','') AS DECIMAL(18,2)) AS amount,
        source_file, source_modified_at AS observed_at, _rescued_data AS rescued_data
      FROM normalized
    ), counted AS (
      SELECT source_event_id, count(*) AS source_observation_count,
        count(DISTINCT sha2(to_json(named_struct('ts',txn_timestamp,'direction',direction,
          'amount',amount,'instrument',instrument,'reference',raw_upi_reference)),256)) AS variants
      FROM parsed GROUP BY source_event_id
    ), ranked AS (
      SELECT p.*, c.source_observation_count,c.variants,
        row_number() OVER (PARTITION BY p.source_event_id
          ORDER BY p.observed_at DESC NULLS LAST, p.source_file DESC NULLS LAST, 
          p.txn_timestamp DESC NULLS LAST, p.amount DESC NULLS LAST, p.description DESC NULLS LAST) AS rn
      FROM parsed p JOIN counted c ON p.source_event_id=c.source_event_id
    )
    SELECT source, source_event_id, txn_timestamp, to_date(txn_timestamp) AS txn_date,
      description, raw_upi_reference,
      CASE WHEN raw_upi_reference RLIKE '^[0-9]{12}$' THEN raw_upi_reference END AS upi_reference,
      coalesce(nullif(merchant,''), '') AS merchant, instrument, direction, amount,
      source_file, observed_at, source_observation_count,
      CASE WHEN phonepe_id IS NULL OR txn_timestamp IS NULL OR amount IS NULL OR amount <= 0
        OR direction='unknown' OR rescued_data IS NOT NULL THEN 'INVALID'
        WHEN variants>1 THEN 'CONFLICT' ELSE 'VALID' END AS quality_status
    FROM ranked WHERE rn=1
    """)

@dp.materialized_view(name="myfinancehub.silver.transactions_v2")
def transactions_v2():
    return spark.sql("""
    WITH categorized AS (
      SELECT *,
        CASE WHEN lower(description) RLIKE 'refund|reversal' THEN 'Refund candidate'
         WHEN direction='debit' AND upper(description) RLIKE 'ZOMATO|SWIGGY|DOMINOS' THEN 'Food delivery'
         WHEN direction='debit' AND upper(description) RLIKE 'BLINKIT|ZEPTO|GROCERY' THEN 'Groceries'
         WHEN direction='debit' AND upper(description) RLIKE 'AIRTEL|JIO' THEN 'Telecom'
         WHEN direction='debit' AND upper(description) RLIKE 'AMAZON|FLIPKART' THEN 'Shopping'
         WHEN direction='debit' AND upper(description) RLIKE 'UBER|INDIGO|RAILWAY' THEN 'Transport'
         ELSE 'Unclassified' END AS category
      FROM myfinancehub.silver.source_transactions_v2
    )
    SELECT sha2(concat_ws('|',source,source_event_id),256) AS ledger_id,
      source, source_event_id, txn_date, txn_timestamp, direction, amount,
      description, merchant, instrument, upi_reference, raw_upi_reference, category,
      quality_status AS reconciliation_status, source_observation_count, source_file, observed_at,
      quality_status='VALID' AS included_in_metrics
    FROM categorized
    """)
