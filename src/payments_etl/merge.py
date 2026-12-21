from delta.tables import DeltaTable

def merge_payments(clean_df, target):
    # If target is a string, assume it's a table name
    if isinstance(target, str):
        # Create the target table if it does not exist with the exact schema
        spark = clean_df.sparkSession
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {target} (
                payment_id STRING NOT NULL,
                claim_id STRING,
                posted_amount DECIMAL(10,2),
                posted_date DATE,
                reconciled BOOLEAN
            ) USING DELTA
        """)
        
        # Perform Delta MERGE
        delta_table = DeltaTable.forName(spark, target)
        delta_table.alias("t").merge(
            clean_df.alias("s"),
            "t.payment_id = s.payment_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    else:
        # Assume target is a writer client with a merge method (as per test)
        rows = [row.asDict() for row in clean_df.collect()]
        target.merge(rows, ["payment_id"])