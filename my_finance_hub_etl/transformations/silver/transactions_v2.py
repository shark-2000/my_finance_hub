"""Parallel, audit-friendly canonical ledger. Does not replace production Silver."""
from pyspark import pipelines as dp

@dp.materialized_view(name="myfinancehub.silver.source_transactions_v2")
def source_transactions_v2():
    return spark.sql("""
    WITH bank AS (
      SELECT 'GMAIL' AS source,
        sha2(to_json(named_struct('action', action, 'ts', trans_timestamp,
          'amount', amount, 'detail', transaction_info)), 256) AS source_event_id,
        coalesce(try_to_timestamp(replace(trans_timestamp,' IST',''),'dd-MM-yyyy, HH:mm:ss'),
                 try_to_timestamp(replace(trans_timestamp,' IST',''),'dd-MM-yy, HH:mm:ss'),
                 try_cast(trans_timestamp AS TIMESTAMP)) AS txn_timestamp,
        trim(transaction_info) AS description,
        trim(get(split(transaction_info,'/'),2)) AS raw_upi_reference,
        trim(get(split(transaction_info,'/'),3)) AS merchant,
        cast(NULL AS STRING) AS instrument,
        CASE WHEN lower(action) LIKE '%credit%' THEN 'credit'
             WHEN lower(action) LIKE '%debit%' THEN 'debit' ELSE 'unknown' END AS direction,
        try_cast(replace(cast(amount AS STRING),',','') AS DECIMAL(18,2)) AS amount,
        cast(NULL AS STRING) AS source_file,
        cast(processedDate AS TIMESTAMP) AS observed_at,
        cast(NULL AS STRING) AS rescued_data
      FROM myfinancehub.bronze.transactions
    ), phonepe AS (
      SELECT 'PHONEPE' AS source,
        coalesce(nullif(trim(transaction_id),''),
          sha2(to_json(named_struct('date', transaction_date, 'time',transaction_time,
            'detail',transaction_details,'ref',upi_reference,'amount',amount)),256)) AS source_event_id,
        coalesce(try_cast(concat(trim(transaction_date),' ',trim(transaction_time)) AS TIMESTAMP),
          try_to_timestamp(concat(trim(transaction_date),' ',trim(transaction_time)), 'dd-MM-yyyy HH:mm'),
          try_to_timestamp(concat(trim(transaction_date),' ',trim(transaction_time)), 'dd MMM yyyy HH:mm'),
          try_to_timestamp(concat(trim(transaction_date),' ',trim(transaction_time)), 'dd/MM/yyyy HH:mm')) AS txn_timestamp,
        trim(transaction_details) AS description,
        trim(upi_reference) AS raw_upi_reference,
        trim(regexp_replace(transaction_details, '(?i)^(paid to|received from|payment to) +', '')) AS merchant,
        trim(payment_instrument) AS instrument,
        CASE WHEN lower(transaction_type) LIKE '%credit%' THEN 'credit'
             WHEN lower(transaction_type) LIKE '%debit%' THEN 'debit' ELSE 'unknown' END AS direction,
        try_cast(replace(cast(amount AS STRING),',','') AS DECIMAL(18,2)) AS amount,
        source_file, source_modified_at AS observed_at, _rescued_data AS rescued_data
      FROM myfinancehub.bronze.phonepe_transactions
    ), combined AS (
      SELECT * FROM bank UNION ALL SELECT * FROM phonepe
    ), ranked AS (
      SELECT *,
        count(*) OVER (PARTITION BY source, source_event_id) AS source_observation_count,
        row_number() OVER (PARTITION BY source, source_event_id
          ORDER BY observed_at DESC NULLS LAST, source_file DESC NULLS LAST,
          txn_timestamp DESC NULLS LAST, amount DESC NULLS LAST, description DESC NULLS LAST) AS rn
      FROM combined
    )
    SELECT source, source_event_id, txn_timestamp, to_date(txn_timestamp) AS txn_date,
      description, raw_upi_reference,
      CASE WHEN raw_upi_reference RLIKE '^[0-9]{12}$' THEN raw_upi_reference END AS upi_reference,
      coalesce(nullif(merchant,''), '') AS merchant,
      instrument, direction, amount, source_file, observed_at, source_observation_count,
      CASE WHEN txn_timestamp IS NULL OR amount IS NULL OR amount <= 0
        OR direction = 'unknown' OR rescued_data IS NOT NULL THEN 'INVALID' ELSE 'VALID' END AS quality_status
    FROM ranked WHERE rn=1
    """)

@dp.materialized_view(name="myfinancehub.silver.transactions_v2")
def transactions_v2():
    return spark.sql("""
    WITH keyed AS (
      SELECT *,
        CASE WHEN upi_reference IS NOT NULL THEN
          concat_ws('|',upi_reference,cast(txn_date AS STRING),direction,cast(amount AS STRING))
          ELSE concat_ws('|',source,source_event_id) END AS match_key,
        coalesce(upi_reference,concat_ws('|',source,source_event_id)) AS reference_key
      FROM myfinancehub.silver.source_transactions_v2 WHERE quality_status='VALID'
    ), counted AS (
      SELECT *,
        sum(CASE WHEN source='GMAIL' THEN 1 ELSE 0 END) OVER (PARTITION BY match_key) AS gmail_count,
        sum(CASE WHEN source='PHONEPE' THEN 1 ELSE 0 END) OVER (PARTITION BY match_key) AS phonepe_count,
        sum(CASE WHEN source='GMAIL' THEN 1 ELSE 0 END) OVER (PARTITION BY reference_key) AS ref_gmail_count,
        sum(CASE WHEN source='PHONEPE' THEN 1 ELSE 0 END) OVER (PARTITION BY reference_key) AS ref_phonepe_count
      FROM keyed
    ), reconciled AS (
      SELECT *,
        CASE WHEN gmail_count=1 AND phonepe_count=1 AND ref_gmail_count=1 AND ref_phonepe_count=1 THEN 'EXACT_UPI_MATCH'
          WHEN ref_gmail_count>0 AND ref_phonepe_count>0 THEN 'AMBIGUOUS'
          ELSE 'SINGLE_SOURCE' END AS reconciliation_status
      FROM counted
      WHERE NOT (gmail_count=1 AND phonepe_count=1 AND ref_gmail_count=1 AND ref_phonepe_count=1 AND source='GMAIL')
    ), categorized AS (
      SELECT *,
       CASE WHEN lower(description)='salary' AND direction='credit' THEN 'Salary'
         WHEN lower(description) RLIKE 'refund|reversal' THEN 'Refund candidate'
         WHEN direction='debit' AND upper(description) RLIKE 'ZOMATO|SWIGGY|DOMINOS' THEN 'Food delivery'
         WHEN direction='debit' AND upper(description) RLIKE 'BLINKIT|ZEPTO|GROCERY' THEN 'Groceries'
         WHEN direction='debit' AND upper(description) RLIKE 'AIRTEL|JIO' THEN 'Telecom'
         WHEN direction='debit' AND upper(description) RLIKE 'AMAZON|FLIPKART' THEN 'Shopping'
         WHEN direction='debit' AND upper(description) RLIKE 'UBER|INDIGO|RAILWAY' THEN 'Transport'
         ELSE 'Unclassified' END AS category
      FROM reconciled
    )
    SELECT sha2(concat_ws('|',source,source_event_id),256) AS ledger_id,
      source, source_event_id, txn_date, txn_timestamp, direction, amount,
      description, merchant, instrument, upi_reference, raw_upi_reference,
      category, reconciliation_status, source_observation_count, source_file, observed_at,
      CASE WHEN reconciliation_status='AMBIGUOUS' THEN false ELSE true END AS included_in_metrics
    FROM categorized
    """)
