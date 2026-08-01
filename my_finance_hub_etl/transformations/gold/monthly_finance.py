from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from gold_helper import *


@dp.materialized_view(
    name = "myfinancehub.gold.monthly_finance",
    comment = "Income, expense, savings and ratios per month.",
    cluster_by = ["year", "month"],
)
def monthly_finance():
    df = spark.table("myfinancehub.silver.transactions")
    df = create_monthly_finance(df)
    df = df.withColumn("processedDate", current_timestamp())

    return df