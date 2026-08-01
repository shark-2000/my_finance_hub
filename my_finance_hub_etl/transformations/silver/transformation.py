from pyspark import pipelines as dp
from pyspark.sql.functions import *

import sys

sys.path.append("/Workspace/Users/kebabhubdev@gmail.com/my_finance_hub_etl")

from silver_helper import *

@dp.table(name="myfinancehub.new_silver.transactions")

def transactions():
    df = spark.table("myfinancehub.new_bronze.transactions")
    df = df.select("action", "trans_timestamp", "amount", "transaction_info")
    df = df.withColumn("amount",col("amount").cast("double"))
    df = split_ts(df)
    df = update_salary_details(df)
    df = add_service_category(df)
    df = df.withColumn("processedDate", current_timestamp())
 
    return df
