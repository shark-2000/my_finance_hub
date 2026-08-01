from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from gold_helper import *


@dp.materialized_view(
    name = "myfinancehub.new_gold.quarterly_finance",
    comment = "Income, expense and savings per quarter.",
    cluster_by = ["year", "quarter"],
)
def quarterly_finance():
    df = spark.table("myfinancehub.new_silver.transactions")
    df = create_quarterly_finance(df)
    df = df.withColumn("processedDate", current_timestamp())

    return df