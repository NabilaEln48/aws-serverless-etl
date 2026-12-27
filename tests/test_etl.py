import json

from app.seed import SEED_RECORDS, SEED_SOURCE
from tests.conftest import make_record


def test_happy_path_run_counts(pipeline):
    run = pipeline.run_records(
        [make_record(), make_record(order_id="ORD-2")], source="test"
    )
    assert run["status"] == "completed"
    assert run["total_records"] == 2
    assert run["loaded_records"] == 2
    assert run["dead_letter_records"] == 0
    records, total = pipeline.store.list_output()
    assert total == 2
    assert records[0]["partition"] == "dt=2026-12-20"


def test_seed_batch_dedupes_and_dead_letters(pipeline):
    run = pipeline.run_records(SEED_RECORDS, source=SEED_SOURCE)
    assert run["status"] == "completed_with_errors"
    assert run["total_records"] == 6
    assert run["loaded_records"] == 3
    assert run["duplicate_records"] == 1
    assert run["dead_letter_records"] == 2
    pending = pipeline.store.list_dead_letter(status="pending")
    assert len(pending) == 2
    assert all(entry["errors"] for entry in pending)


def test_csv_payload_end_to_end(pipeline):
    csv_text = (
        "order_id,customer_email,amount,currency,category,status,quantity,event_date\n"
        "ORD-9,erin@example.com,15.00,CAD,books,paid,1,2026-12-22\n"
    )
    run = pipeline.run_payload(csv_text, "csv", source="s3://input/orders.csv")
    assert run["loaded_records"] == 1
    records, _ = pipeline.store.list_output(partition="dt=2026-12-22")
    assert records[0]["order_id"] == "ORD-9"


def test_json_payload_end_to_end(pipeline):
    payload = json.dumps([make_record(order_id="ORD-10")])
    run = pipeline.run_payload(payload, "json", source="s3://input/orders.json")
    assert run["status"] == "completed"
    assert run["loaded_records"] == 1


def test_existing_order_id_from_earlier_file_counts_as_duplicate(pipeline):
    pipeline.run_records([make_record()], source="first")
    run = pipeline.run_records([make_record(amount=99)], source="second")
    assert run["loaded_records"] == 0
    assert run["duplicate_records"] == 1
    records, total = pipeline.store.list_output()
    assert total == 1
    assert records[0]["amount"] == 10.50  # first write wins


def test_empty_batch_completes(pipeline):
    run = pipeline.run_records([], source="empty")
    assert run["status"] == "completed"
    assert run["total_records"] == 0


def test_run_tracking_fields(pipeline):
    run = pipeline.run_records([make_record()], source="tracked")
    assert run["source"] == "tracked"
    assert run["content_hash"]
    assert run["created_at"] and run["finished_at"]
    assert pipeline.store.get_run(run["id"])["id"] == run["id"]
    assert pipeline.store.get_run(9999) is None
