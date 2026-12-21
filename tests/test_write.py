import copy
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from src.orders_etl.write import merge_orders


class RecordingSink:
    def __init__(self, existing=None):
        self.calls, self.rows = [], dict(existing or {})

    def merge(self, rows, keys):
        self.calls.append(([dict(r) for r in rows], list(keys)))
        for r in rows:
            self.rows[tuple(r[k] for k in keys)] = dict(r)


# AC3, AC4
def test_merge_orders_merges_idempotently():
    sink = RecordingSink(existing={("O1",): {"order_id": "O1", "event_sequence": 1, "order_amount": Decimal("100.00"), "discount_amount": Decimal("10.00"), "net_amount": Decimal("90.00")}})
    rows = [{"order_id": "O1", "event_sequence": 1, "order_amount": Decimal("100.00"), "discount_amount": Decimal("10.00"), "net_amount": Decimal("90.00")}]
    merge_orders(rows, sink)
    snapshot = copy.deepcopy(sink.rows)
    merge_orders(rows, sink)
    assert sink.rows == snapshot
    submitted, keys = sink.calls[0]
    assert keys == ["order_id"]
    assert submitted == rows
    assert sink.rows[("O1",)]["order_amount"] == Decimal("100.00")
    assert sink.rows[("O1",)]["net_amount"] == Decimal("90.00")


# AC3, AC5
def test_merge_orders_creates_table_if_missing():
    sink = RecordingSink()
    rows = [{"order_id": "O1", "event_sequence": 1, "order_amount": Decimal("100.00"), "discount_amount": Decimal("10.00"), "net_amount": Decimal("90.00")}]
    merge_orders(rows, sink)
    submitted, keys = sink.calls[0]
    assert keys == ["order_id"]
    assert submitted == rows
    assert len(sink.rows) == 1
    assert "order_id" in sink.rows[("O1",)]
    assert "event_sequence" in sink.rows[("O1",)]
    assert "order_amount" in sink.rows[("O1",)]
    assert "discount_amount" in sink.rows[("O1",)]
    assert "net_amount" in sink.rows[("O1",)]