import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, TimestampType, DateType, BooleanType, DecimalType
from src.payments_etl.transform import filter_and_deduplicate
from decimal import Decimal


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    return SparkSession.builder.getOrCreate()


@pytest.fixture(scope="module")
def schema():
    return StructType([
        StructField("_pg_change_type", StringType(), False),
        StructField("_pg_lsn", LongType(), False),
        StructField("_pg_xid", IntegerType(), False),
        StructField("_timestamp", TimestampType(), False),
        StructField("_sort_by", LongType(), False),
        StructField("payment_id", StringType(), False),
        StructField("claim_id", StringType(), True),
        StructField("posted_amount", DecimalType(10, 2), True),
        StructField("posted_date", DateType(), True),
        StructField("reconciled", BooleanType(), True)
    ])


# AC1
def test_filter_and_deduplicate_removes_update_preimage(spark, schema):
    rows = [
        {"_pg_change_type": "update_preimage", "_pg_lsn": 100, "_pg_xid": 1, "_timestamp": "2023-01-01T00:00:00Z", "_sort_by": 1, "payment_id": "P1", "claim_id": None, "posted_amount": None, "posted_date": None, "reconciled": None},
        {"_pg_change_type": "update_postimage", "_pg_lsn": 100, "_pg_xid": 2, "_timestamp": "2023-01-01T00:00:01Z", "_sort_by": 2, "payment_id": "P1", "claim_id": None, "posted_amount": None, "posted_date": None, "reconciled": None}
    ]
    df = spark.createDataFrame(rows, schema)
    result = filter_and_deduplicate(df)
    result_rows = result.collect()
    assert len(result_rows) == 1
    assert result_rows[0]["_pg_change_type"] == "update_postimage"


# AC2
def test_filter_and_deduplicate_keeps_highest_lsn_then_sort_by(spark, schema):
    rows = [
        {"_pg_change_type": "update_postimage", "_pg_lsn": 100, "_pg_xid": 1, "_timestamp": "2023-01-01T00:00:00Z", "_sort_by": 1, "payment_id": "P1", "claim_id": None, "posted_amount": None, "posted_date": None, "reconciled": None},
        {"_pg_change_type": "update_postimage", "_pg_lsn": 100, "_pg_xid": 2, "_timestamp": "2023-01-01T00:00:01Z", "_sort_by": 5, "payment_id": "P1", "claim_id": None, "posted_amount": None, "posted_date": None, "reconciled": None},
        {"_pg_change_type": "insert", "_pg_lsn": 90, "_pg_xid": 3, "_timestamp": "2023-01-01T00:00:02Z", "_sort_by": 10, "payment_id": "P1", "claim_id": None, "posted_amount": None, "posted_date": None, "reconciled": None}
    ]
    df = spark.createDataFrame(rows, schema)
    result = filter_and_deduplicate(df)
    result_rows = result.collect()
    assert len(result_rows) == 1
    assert result_rows[0]["_pg_lsn"] == 100
    assert result_rows[0]["_sort_by"] == 5


# AC3
def test_filter_and_deduplicate_excludes_payment_id_with_latest_delete(spark, schema):
    rows = [
        {"_pg_change_type": "insert", "_pg_lsn": 50, "_pg_xid": 1, "_timestamp": "2023-01-01T00:00:00Z", "_sort_by": 1, "payment_id": "P1", "claim_id": None, "posted_amount": None, "posted_date": None, "reconciled": None},
        {"_pg_change_type": "delete", "_pg_lsn": 60, "_pg_xid": 2, "_timestamp": "2023-01-01T00:00:01Z", "_sort_by": 2, "payment_id": "P1", "claim_id": None, "posted_amount": None, "posted_date": None, "reconciled": None},
        {"_pg_change_type": "update_postimage", "_pg_lsn": 70, "_pg_xid": 3, "_timestamp": "2023-01-01T00:00:02Z", "_sort_by": 1, "payment_id": "P2", "claim_id": None, "posted_amount": None, "posted_date": None, "reconciled": None}
    ]
    df = spark.createDataFrame(rows, schema)
    result = filter_and_deduplicate(df)
    result_rows = result.collect()
    assert len(result_rows) == 1
    assert result_rows[0]["payment_id"] == "P2"
    assert all(row["payment_id"] != "P1" for row in result_rows)