from decimal import Decimal
from unittest.mock import MagicMock, patch
import pytest
from src.orders_etl import filter_latest_per_order, merge_orders, main

class RecordingSink:
    def __init__(self, existing=None):
        self.calls, self.rows = [], dict(existing or {})
    def merge(self, rows, keys):
        self.calls.append(([dict(r) for r in rows], list(keys)))
        for r in rows:
            self.rows[tuple(r[k] for k in keys)] = dict(r)

@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    return SparkSession.builder.getOrCreate()

# AC1, AC2
def test_filter_latest_per_order_keeps_latest_and_computes_net_amount(spark):
    from pyspark.sql import Row
    input_data = [
        Row(order_id="O1", customer_id="C1", order_amount=Decimal("100.00"), discount_amount=Decimal("10.00"), order_status="completed", event_sequence=1),
        Row(order_id="O1", customer_id="C1", order_amount=Decimal("100.00"), discount_amount=Decimal("10.00"), order_status="completed", event_sequence=3),
        Row(order_id="O2", customer_id="C2", order_amount=Decimal("200.00"), discount_amount=Decimal("20.00"), order_status="pending", event_sequence=2)
    ]
    input_df = spark.createDataFrame(input_data)
    result_df = filter_latest_per_order(input_df)
    result_rows = result_df.collect()
    assert len(result_rows) == 2
    row_o1 = next(r for r in result_rows if r.order_id == "O1")
    row_o2 = next(r for r in result_rows if r.order_id == "O2")
    assert row_o1.event_sequence == 3
    assert row_o2.event_sequence == 2
    assert row_o1.net_amount == Decimal("90.00")
    assert row_o2.net_amount == Decimal("180.00")

# AC3, AC4
def test_merge_orders_merges_idempotently():
    sink = RecordingSink(existing={("O1",): {"order_id": "O1", "customer_id": "C1", "order_amount": Decimal("100.00"), "discount_amount": Decimal("10.00"), "net_amount": Decimal("90.00"), "order_status": "completed", "event_sequence": 1}})
    rows = [
        {"order_id": "O1", "customer_id": "C1", "order_amount": Decimal("100.00"), "discount_amount": Decimal("10.00"), "net_amount": Decimal("90.00"), "order_status": "completed", "event_sequence": 3},
        {"order_id": "O2", "customer_id": "C2", "order_amount": Decimal("200.00"), "discount_amount": Decimal("20.00"), "net_amount": Decimal("180.00"), "order_status": "pending", "event_sequence": 2}
    ]
    merge_orders(rows, sink)
    assert sink.rows[("O1",)]["event_sequence"] == 3
    snapshot = {k: v.copy() for k, v in sink.rows.items()}
    merge_orders(rows, sink)
    assert sink.rows == snapshot
    submitted, keys = sink.calls[0]
    assert keys == ["order_id"]
    assert submitted == rows
    assert sink.rows[("O1",)]["net_amount"] == Decimal("90.00")
    assert sink.rows[("O2",)]["net_amount"] == Decimal("180.00")

# AC5
def test_main_calls_transform_and_merge():
    mock_spark = MagicMock()
    mock_sink = MagicMock()
    with patch("src.orders_etl.DeltaTableSink", return_value=mock_sink) as mock_delta_class, \
         patch("src.orders_etl.merge_orders") as mock_merge, \
         patch("src.orders_etl.filter_latest_per_order") as mock_filter:
        mock_filter.return_value = MagicMock()
        main(mock_spark)
        mock_delta_class.assert_called_once_with(mock_spark, "dev_silver_lakehouse.sdlc_poc.orders_curated")
        mock_filter.assert_called_once()
        mock_merge.assert_called_once_with(mock_filter.return_value, mock_sink)

# AC5
def test_main_returns_0():
    mock_spark = MagicMock()
    with patch("src.orders_etl.DeltaTableSink"), \
         patch("src.orders_etl.merge_orders"), \
         patch("src.orders_etl.filter_latest_per_order"):
        result = main(mock_spark)
        assert result == 0