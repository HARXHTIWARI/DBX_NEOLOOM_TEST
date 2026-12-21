import os
import sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')))

from pyspark.sql import SparkSession
from src.orders_etl.transform import deduplicate_and_compute_net
from src.orders_etl.write import DeltaTableSink, merge_orders

def main(spark: SparkSession) -> int:
    # Read source data
    raw_orders = spark.table("dev_bronze_lakehouse.sdlc_poc.orders_raw")
    
    # Transform
    curated_orders = deduplicate_and_compute_net(raw_orders)
    
    # Initialize sink with target table name
    sink = DeltaTableSink(spark, "dev_silver_lakehouse.sdlc_poc.orders_curated_neoloom")
    
    # Write using Delta MERGE
    merge_orders([r.asDict() for r in curated_orders.collect()], sink)
    
    return 0

if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    exit(main(spark))