from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from gold_helper import *


@dp.materialized_view(
    name = "myfinancehub.new_gold.category_spending",
    comment = "Expense breakdown by category, per month. Transfers excluded.",
    cluster_by = ["year", "month", "svc_ctgr"],
)
def category_spending():
    df = spark.table("myfinancehub.new_silver.transactions")
    df = create_category_spending(df)
    df = df.withColumn("processedDate", current_timestamp())

    return df