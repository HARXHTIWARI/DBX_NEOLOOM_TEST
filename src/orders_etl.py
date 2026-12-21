from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from typing import Any

class DeltaTableSink:
    def __init__(self, spark: SparkSession, table: str):
        self.spark = spark
        self.table = table

    def merge(self, rows, keys):
        delta_table = DeltaTable.forName(self.spark, self.table)
        merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in keys])
        delta_table.alias("target").merge(
            rows.alias("source"),
            merge_condition
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

def filter_latest_per_order(raw_orders):
    window_spec = Window.partitionBy("order_id").orderBy(col("event_sequence").desc())
    
    # Add row number and compute net_amount as decimal(12,2)
    df_with_row_num = raw_orders.withColumn("row_num", row_number().over(window_spec)) \
        .withColumn("net_amount", (col("order_amount") - col("discount_amount")).cast("decimal(12,2)"))
    
    # Keep only the latest row per order_id
    return df_with_row_num.filter(col("row_num") == 1).drop("row_num")

def merge_orders(clean_orders, sink):
    keys = ["order_id"]
    sink.merge(clean_orders, keys)

def main(spark):
    # Read from source
    raw_orders = spark.table("dev_bronze_lakehouse.sdlc_poc.orders_raw")
    
    # Transform
    clean_orders = filter_latest_per_order(raw_orders)
    
    # Initialize sink
    sink = DeltaTableSink(spark, "dev_silver_lakehouse.sdlc_poc.orders_curated")
    
    # Merge into target
    merge_orders(clean_orders, sink)
    
    return 0

if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    main(spark)