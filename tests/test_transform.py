from decimal import Decimal
from pyspark.sql import SparkSession
import pytest
from src.orders_etl.transform import deduplicate_and_compute_net


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.getOrCreate()


def make_row(order_id, event_sequence, order_amount, discount_amount):
    return {
        "order_id": order_id,
        "customer_id": "C1",
        "order_amount": order_amount,
        "discount_amount": discount_amount,
        "order_status": "completed",
        "event_sequence": event_sequence
    }


# AC1
def test_deduplicate_and_compute_net_keeps_latest_per_order_id(spark):
    rows = [
        make_row("O1", 1, Decimal("100.00"), Decimal("10.00")),
        make_row("O1", 3, Decimal("150.00"), Decimal("20.00")),
        make_row("O2", 2, Decimal("200.00"), Decimal("25.00"))
    ]
    df = spark.createDataFrame(rows)
    result = deduplicate_and_compute_net(df)
    result_rows = result.collect()
    assert len(result_rows) == 2
    result_dict = {row.order_id: row for row in result_rows}
    assert result_dict["O1"].event_sequence == 3
    assert result_dict["O2"].event_sequence == 2


# AC2
def test_deduplicate_and_compute_net_computes_net_amount_as_decimal(spark):
    rows = [make_row("O1", 1, Decimal("100.00"), Decimal("10.00"))]
    df = spark.createDataFrame(rows)
    result = deduplicate_and_compute_net(df)
    result_rows = result.collect()
    assert len(result_rows) == 1
    assert result_rows[0].net_amount == Decimal("90.00")


# AC1 and AC2 combined
def test_deduplicate_and_compute_net_combined(spark):
    rows = [
        make_row("O1", 1, Decimal("100.00"), Decimal("10.00")),
        make_row("O1", 3, Decimal("150.00"), Decimal("20.00")),
        make_row("O2", 2, Decimal("200.00"), Decimal("25.00"))
    ]
    df = spark.createDataFrame(rows)
    result = deduplicate_and_compute_net(df)
    result_rows = result.collect()
    result_dict = {row.order_id: row for row in result_rows}
    assert result_dict["O1"].event_sequence == 3
    assert result_dict["O1"].net_amount == Decimal("130.00")
    assert result_dict["O2"].event_sequence == 2
    assert result_dict["O2"].net_amount == Decimal("175.00")