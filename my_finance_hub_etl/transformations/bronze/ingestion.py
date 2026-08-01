from pyspark import pipelines as dp
from pyspark.sql.functions import *
from datetime import datetime

@dp.table(name = "myfinancehub.new_bronze.transactions")
def bronze_transactions():
  now = datetime.now()
  date = now.strftime("%Y%m%d")
  df = spark.readStream.format("cloudFiles")\
                        .option("cloudFiles.format","csv")\
                        .option("pathGlobFilter", f"{date}_trans.csv")\
                        .load(f"/Volumes/myfinancehub/raw/src/")
  df = df.withColumn("processedDate", current_timestamp())
  return df

