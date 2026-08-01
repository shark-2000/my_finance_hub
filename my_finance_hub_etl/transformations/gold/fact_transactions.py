from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from gold_helper import *

@dp.table(name="myfinancehub.gold.fact_transactions")

def fact_transactions():
    df = spark.table("myfinancehub.silver.transactions")
    df = df.withColumn("processedDate", current_timestamp())
    df = df.withColumn("amount",col("amount").cast("double"))
    return df
