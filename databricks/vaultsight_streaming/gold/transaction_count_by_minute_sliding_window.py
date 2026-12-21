from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F
#Sliding window
@dp.table(
name="vaultsight.gold.transaction_count_by_minute_sliding_window"
,comment="Number of transactions in a 5-minute sliding window, updated every 1 minute"
)
def transaction_count_by_minute() -> DataFrame:

    transactions=spark.readStream.table("vaultsight.silver.transactions")
    transactions_with_watermark=transactions.withWatermark("transaction_timestamp","5 minutes")

    transaction_count_df=transactions_with_watermark.groupBy(
        F.window("transaction_timestamp", "5 minutes", "1 minute")
    ).agg(
        F.count("*").alias("transaction_count")
    ).select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("transaction_count")
    )
    return transaction_count_df