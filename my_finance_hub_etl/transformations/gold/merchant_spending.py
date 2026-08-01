from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from gold_helper import *


@dp.materialized_view(
    name = "myfinancehub.new_gold.merchant_spending",
    comment = "Expense breakdown by merchant/service, per month. Transfers excluded.",
    cluster_by = ["year", "month", "txn_svc"],
)
def merchant_spending():
    df = spark.table("myfinancehub.new_silver.transactions")
    df = create_merchant_spending(df)
    df = df.withColumn("processedDate", current_timestamp())

    return df