from pyspark.sql import DataFrame
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

def filter_and_deduplicate(raw_df: DataFrame) -> DataFrame:
    # Step 1: Filter out update_preimage rows
    filtered_df = raw_df.filter(col("_pg_change_type") != "update_preimage")
    
    # Step 2: Deduplicate to latest row per payment_id by _pg_lsn (desc) then _sort_by (desc)
    window_spec = Window.partitionBy("payment_id").orderBy(col("_pg_lsn").desc(), col("_sort_by").desc())
    ranked_df = filtered_df.withColumn("row_num", row_number().over(window_spec))
    latest_df = ranked_df.filter(col("row_num") == 1).drop("row_num")
    
    # Step 3: Exclude any payment_id whose latest row is a delete
    # First, identify payment_ids whose latest row is delete
    delete_payment_ids = latest_df.filter(col("_pg_change_type") == "delete").select("payment_id").distinct()
    
    # Then exclude those payment_ids from latest_df
    result_df = latest_df.join(delete_payment_ids, on="payment_id", how="left_anti")
    
    # Select only the curated columns for downstream use
    return result_df.select(
        "payment_id",
        "claim_id",
        "posted_amount",
        "posted_date",
        "reconciled"
    )