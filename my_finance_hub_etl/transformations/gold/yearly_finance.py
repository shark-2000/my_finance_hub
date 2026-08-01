from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from gold_helper import *


@dp.materialized_view(
    name = "myfinancehub.new_gold.yearly_finance",
    comment = "Income, expense and savings per year.",
    cluster_by = ["year"],
)
def yearly_finance():
    df = spark.table("myfinancehub.new_silver.transactions")
    df = create_yearly_finance(df)
    df = df.withColumn("processedDate", current_timestamp())

    return df