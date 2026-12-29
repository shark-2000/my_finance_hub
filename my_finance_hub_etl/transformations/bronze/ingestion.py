"""PhonePe normalized CSV stream; independent of the legacy Gmail table."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

PHONEPE_SCHEMA = """
transaction_date STRING, transaction_time STRING,
transaction_details STRING, transaction_id STRING,
upi_reference STRING, transaction_type STRING,
payment_instrument STRING, amount STRING
"""

@dp.table(
    name="myfinancehub.bronze.phonepe_transactions",
    comment="Immutable normalized PhonePe statement snapshots; all source fields remain strings.",
)
def phonepe_transactions():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("pathGlobFilter", "*.csv")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(PHONEPE_SCHEMA)
        .load("/Volumes/myfinancehub/raw/phonepe_normalized")
        .select("*", F.col("_metadata.file_path").alias("source_file"),
                F.col("_metadata.file_modification_time").alias("source_modified_at"))
        .withColumn("processedDate", F.current_timestamp())
    )
