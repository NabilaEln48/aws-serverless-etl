import json

import pytest

from app import lambdas
from app.errors import ExtractError
from tests.conftest import make_record


def test_extract_handler_inline_content():
    result = lambdas.extract_handler(
        {"content": json.dumps([make_record()]), "format": "json"}
    )
    assert result["count"] == 1


def test_extract_handler_rejects_empty_event():
    with pytest.raises(ExtractError):
        lambdas.extract_handler({})


def test_transform_handler_splits_valid_and_rejected():
    result = lambdas.transform_handler(
        {"records": [make_record(), make_record(order_id="")]}
    )
    assert result["counts"] == {"input": 2, "valid": 1, "rejected": 1}
    assert result["transformed"][0]["customer_email"] == "alice@example.com"
    assert result["rejected"][0]["errors"]


def test_etl_handler_records_event(pipeline):
    result = lambdas.etl_handler({"records": [make_record()], "source": "test"})
    assert result["statusCode"] == 200
    assert result["runs"][0]["loaded_records"] == 1
    assert json.loads(result["body"])["runs"][0]["status"] == "completed"


def test_etl_handler_csv_content_event(pipeline):
    csv_text = (
        "order_id,customer_email,amount,event_date\n"
        "ORD-7,fred@example.com,3.25,2026-12-23\n"
    )
    result = lambdas.etl_handler({"content": csv_text, "format": "csv"})
    assert result["runs"][0]["loaded_records"] == 1


def test_etl_handler_s3_event_uses_fetcher(pipeline, monkeypatch):
    payload = json.dumps([make_record(order_id="ORD-S3")]).encode()
    seen = {}

    def fake_fetch(bucket, key):
        seen["bucket"], seen["key"] = bucket, key
        return payload

    monkeypatch.setattr(lambdas, "_fetch_s3_object", fake_fetch)
    event = {
        "Records": [
            {
                "s3": {
                    "bucket": {"name": "input-bucket"},
                    "object": {"key": "incoming/orders+2026.json"},
                }
            }
        ]
    }
    result = lambdas.etl_handler(event)
    assert seen == {"bucket": "input-bucket", "key": "incoming/orders 2026.json"}
    assert result["runs"][0]["source"] == "s3://input-bucket/incoming/orders 2026.json"
    assert result["runs"][0]["loaded_records"] == 1


def test_load_handler_loads_transformed(pipeline):
    transformed = lambdas.transform_handler({"records": [make_record()]})["transformed"]
    result = lambdas.load_handler({"transformed": transformed})
    assert result["loaded"] == 1
    again = lambdas.load_handler({"transformed": transformed})
    assert again["duplicates"] == 1


def test_scheduled_handler_reports_stats(pipeline):
    lambdas.etl_handler({"records": [make_record()]})
    result = lambdas.scheduled_handler({"detail-type": "Scheduled Event"})
    assert result["statusCode"] == 200
    assert result["stats"]["output_records"] == 1


def test_lambda_handler_alias_is_etl_handler():
    assert lambdas.lambda_handler is lambdas.etl_handler
