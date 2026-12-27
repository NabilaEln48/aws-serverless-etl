import pytest

from app.errors import ExtractError
from app.extract import (
    canonical_records_hash,
    content_hash,
    infer_format,
    parse_csv,
    parse_json,
    parse_payload,
)


def test_parse_json_list():
    assert parse_json('[{"a": 1}]') == [{"a": 1}]


def test_parse_json_envelope_and_bare_object():
    assert parse_json('{"records": [{"a": 1}]}') == [{"a": 1}]
    assert parse_json('{"a": 1}') == [{"a": 1}]


def test_parse_json_invalid():
    with pytest.raises(ExtractError):
        parse_json("{not json")
    with pytest.raises(ExtractError):
        parse_json("42")


def test_parse_csv_rows_and_blank_lines():
    rows = parse_csv("order_id,amount\nORD-1,10\n\nORD-2,20\n")
    assert rows == [
        {"order_id": "ORD-1", "amount": "10"},
        {"order_id": "ORD-2", "amount": "20"},
    ]


def test_parse_csv_without_header():
    with pytest.raises(ExtractError):
        parse_csv("")


def test_parse_payload_dispatch_and_unknown_format():
    assert parse_payload("a\n1\n", "csv") == [{"a": "1"}]
    with pytest.raises(ExtractError):
        parse_payload("...", "parquet")


def test_infer_format_from_s3_key():
    assert infer_format("incoming/2026/orders.CSV") == "csv"
    assert infer_format("incoming/orders.json") == "json"
    with pytest.raises(ExtractError):
        infer_format("incoming/orders.parquet")


def test_content_hash_is_stable_and_sensitive():
    assert content_hash("abc") == content_hash(b"abc")
    assert content_hash("abc") != content_hash("abd")


def test_canonical_hash_ignores_key_order():
    assert canonical_records_hash([{"a": 1, "b": 2}]) == canonical_records_hash(
        [{"b": 2, "a": 1}]
    )
