from typing import List, Dict, Any
from pyspark.sql import Row

class DeltaTableSink:
    def __init__(self, spark, table: str):
        self.spark = spark
        self.table = table
        self._ensure_table_exists()

    def _ensure_table_exists(self):
        if not self.spark.catalog.tableExists(self.table):
            schema = """
                order_id STRING,
                event_sequence BIGINT,
                order_amount DECIMAL(12,2),
                discount_amount DECIMAL(12,2),
                net_amount DECIMAL(12,2)
            """
            self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.table} ({schema}) USING DELTA")

    def merge(self, rows: List[Row], keys: List[str]):
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        if not spark:
            raise RuntimeError("No active Spark session")
        
        # Convert list of Row to DataFrame
        df = spark.createDataFrame(rows)
        
        # Perform Delta MERGE
        df.createOrReplaceTempView("temp_merge")
        merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in keys])
        
        spark.sql(f"""
            MERGE INTO {self.table} AS target
            USING temp_merge AS source
            ON {merge_condition}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

def merge_orders(curated_orders: List[Dict[str, Any]], sink: DeltaTableSink):
    # Convert dict rows to Spark Row objects
    from pyspark.sql import Row
    rows = [Row(**row) for row in curated_orders]
    sink.merge(rows, ["order_id"])