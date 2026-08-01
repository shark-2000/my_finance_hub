from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from gold_helper import *


@dp.materialized_view(
    name = "myfinancehub.new_gold.spending_trends",
    comment = "Daily income/expense time series by category. Roll up client-side.",
    cluster_by = ["txn_date"],
)
def spending_trends():
    df = spark.table("myfinancehub.new_silver.transactions")
    df = create_spending_trends(df)
    df = df.withColumn("processedDate", current_timestamp())

    return df