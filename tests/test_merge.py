import copy
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from src.payments_etl.merge import merge_payments


class RecordingSink:
    def __init__(self, existing=None):
        self.calls, self.rows = [], dict(existing or {})

    def merge(self, rows, keys):
        self.calls.append(([dict(r) for r in rows], list(keys)))
        for r in rows:
            self.rows[tuple(r[k] for k in keys)] = dict(r)


# AC4, AC7
def test_merge_payments_creates_and_updates_target():
    sink = RecordingSink()
    rows = [
        {
            "payment_id": "P1",
            "claim_id": "C1",
            "posted_amount": Decimal("100.00"),
            "posted_date": "2023-01-01",
            "reconciled": True,
        }
    ]
    merge_payments(rows, sink)
    assert len(sink.calls) == 1
    submitted, keys = sink.calls[0]
    assert keys == ["payment_id"]
    assert submitted == rows
    row = sink.rows[("P1",)]
    assert row["payment_id"] == "P1"
    assert row["claim_id"] == "C1"
    assert row["posted_amount"] == Decimal("100.00")
    assert row["posted_date"] == "2023-01-01"
    assert row["reconciled"] is True


# AC5
def test_merge_payments_is_idempotent():
    initial_row = {
        "payment_id": "P1",
        "claim_id": "C1",
        "posted_amount": Decimal("100.00"),
        "posted_date": "2023-01-01",
        "reconciled": True,
    }
    sink = RecordingSink(existing={("P1",): initial_row})
    rows = [initial_row]
    merge_payments(rows, sink)
    snapshot = copy.deepcopy(sink.rows)
    merge_payments(rows, sink)
    assert sink.rows == snapshot


# AC7
def test_merge_payments_creates_target_with_correct_schema():
    sink = RecordingSink()
    rows = [
        {
            "payment_id": "P1",
            "claim_id": "C1",
            "posted_amount": Decimal("100.00"),
            "posted_date": "2023-01-01",
            "reconciled": True,
        }
    ]
    merge_payments(rows, sink)
    row = sink.rows[("P1",)]
    assert "payment_id" in row
    assert "claim_id" in row
    assert "posted_amount" in row
    assert "posted_date" in row
    assert "reconciled" in row
    assert row["payment_id"] is not None
    assert isinstance(row["posted_amount"], Decimal)
    assert isinstance(row["posted_date"], str)
    assert isinstance(row["reconciled"], bool)