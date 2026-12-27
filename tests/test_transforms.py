import pytest

from app.transforms import (
    clean_string,
    coerce_amount,
    coerce_quantity,
    dedupe_records,
    normalize_category,
    parse_event_date,
    partition_for,
    transform_record,
)
from tests.conftest import make_record


def test_clean_string_trims_and_collapses():
    assert clean_string("  a   b\tc ") == "a b c"
    assert clean_string(None) == ""


def test_coerce_amount_from_string_with_commas_and_currency():
    assert coerce_amount("$1,234.50") == 1234.50
    assert coerce_amount("9.999") == 10.0
    assert coerce_amount(5) == 5.0


def test_coerce_amount_rejects_garbage():
    with pytest.raises(ValueError):
        coerce_amount("free!")
    with pytest.raises(ValueError):
        coerce_amount(True)


def test_coerce_quantity_defaults_to_one():
    assert coerce_quantity(None) == 1
    assert coerce_quantity("") == 1
    assert coerce_quantity("3") == 3


def test_parse_event_date_formats():
    assert parse_event_date("2026-12-20").isoformat() == "2026-12-20"
    assert parse_event_date("21/12/2026").isoformat() == "2026-12-21"
    assert parse_event_date("2026-12-20T10:30:00Z").isoformat() == "2026-12-20"


def test_parse_event_date_rejects_garbage():
    with pytest.raises(ValueError):
        parse_event_date("next tuesday")


def test_partition_for_is_hive_style():
    assert partition_for(parse_event_date("2026-12-20")) == "dt=2026-12-20"


def test_normalize_category_defaults():
    assert normalize_category("  Books ") == "books"
    assert normalize_category("") == "uncategorized"


def test_transform_record_normalizes_everything():
    out = transform_record(make_record())
    assert out == {
        "order_id": "ORD-1",
        "customer_email": "alice@example.com",
        "amount": 10.50,
        "currency": "CAD",
        "category": "books",
        "status": "paid",
        "quantity": 1,
        "event_date": "2026-12-20",
        "partition": "dt=2026-12-20",
    }


def test_dedupe_keeps_first_and_counts():
    records = [{"order_id": "A", "v": 1}, {"order_id": "B", "v": 2}, {"order_id": "A", "v": 3}]
    unique, duplicates = dedupe_records(records)
    assert [r["v"] for r in unique] == [1, 2]
    assert duplicates == 1
