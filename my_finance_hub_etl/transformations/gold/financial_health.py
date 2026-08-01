from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from gold_helper import *


@dp.materialized_view(
    name = "myfinancehub.new_gold.financial_health",
    comment = "Monthly financial health score, 0-100, with status band.",
    cluster_by = ["year", "month"],
)
def financial_health():
    df = spark.table("myfinancehub.new_gold.monthly_finance")
    df = create_financial_health(df)
    df = df.withColumn("processedDate", current_timestamp())

    return df