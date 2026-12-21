from pyspark.sql import DataFrame
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

def deduplicate_and_compute_net(raw_orders: DataFrame) -> DataFrame:
    window_spec = Window.partitionBy("order_id").orderBy(col("event_sequence").desc())
    deduplicated = raw_orders.withColumn("row_num", row_number().over(window_spec))\
        .filter(col("row_num") == 1)\
        .drop("row_num")
    
    return deduplicated.withColumn(
        "net_amount", 
        (col("order_amount") - col("discount_amount")).cast("decimal(12,2)")
    )