from pyspark.sql import SparkSession
from src.payments_etl.transform import filter_and_deduplicate
from src.payments_etl.merge import merge_payments

def main(spark: SparkSession) -> int:
    # Read source CDC data
    source_table = "dev_bronze_lakehouse.claims_denial_schema.lb_payments_history"
    raw_df = spark.table(source_table)
    
    # Transform: filter and deduplicate
    clean_df = filter_and_deduplicate(raw_df)
    
    # Merge into curated table
    target_table = "dev_silver_lakehouse.sdlc_poc.payments_curated"
    merge_payments(clean_df, target_table)
    
    return 0

if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    exit(main(spark))