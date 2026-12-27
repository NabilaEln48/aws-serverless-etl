from app.validation import partition_valid, validate_record
from tests.conftest import make_record


def test_valid_record_has_no_errors():
    assert validate_record(make_record()) == []


def test_missing_order_id():
    assert "order_id is required" in validate_record(make_record(order_id=" "))


def test_bad_email():
    errors = validate_record(make_record(customer_email="nope"))
    assert any("customer_email" in e for e in errors)


def test_negative_amount():
    errors = validate_record(make_record(amount=-1))
    assert any("negative" in e for e in errors)


def test_non_numeric_amount():
    errors = validate_record(make_record(amount="lots"))
    assert any("amount must be a number" in e for e in errors)


def test_bad_currency():
    errors = validate_record(make_record(currency="DOLLARS"))
    assert any("currency" in e for e in errors)


def test_unknown_status():
    errors = validate_record(make_record(status="teleported"))
    assert any("status must be one of" in e for e in errors)


def test_zero_quantity():
    errors = validate_record(make_record(quantity=0))
    assert any("quantity" in e for e in errors)


def test_bad_date():
    errors = validate_record(make_record(event_date="2026-13-40"))
    assert any("event_date" in e for e in errors)


def test_non_object_record():
    assert validate_record("just a string") == ["record must be an object"]


def test_multiple_errors_reported_together():
    errors = validate_record(make_record(order_id="", customer_email="x", amount=-2))
    assert len(errors) >= 3


def test_partition_valid_splits():
    valid, invalid = partition_valid([make_record(), make_record(order_id="")])
    assert len(valid) == 1
    assert len(invalid) == 1
    assert invalid[0][1]
