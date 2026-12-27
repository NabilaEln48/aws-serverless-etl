import pytest

from app.errors import TransientLoadError
from app.etl import Pipeline
from tests.conftest import make_record


def test_reprocessing_same_records_is_noop(pipeline):
    records = [make_record(), make_record(order_id="ORD-2")]
    first = pipeline.run_records(records, source="file-a")
    second = pipeline.run_records(records, source="file-a-redelivered")
    assert second["status"] == "skipped_duplicate"
    assert second["duplicate_of_run_id"] == first["id"]
    _, total = pipeline.store.list_output()
    assert total == 2
    assert pipeline.store.stats()["runs"] == 1


def test_reprocessing_same_payload_bytes_is_noop(pipeline):
    payload = '[{"order_id": "ORD-1", "customer_email": "a@example.com",' \
              ' "amount": 1, "event_date": "2026-12-20"}]'
    pipeline.run_payload(payload, "json", source="s3://b/k.json")
    again = pipeline.run_payload(payload, "json", source="s3://b/k.json")
    assert again["status"] == "skipped_duplicate"


def test_poison_record_goes_to_dlq_batch_still_loads(pipeline):
    run = pipeline.run_records(
        [make_record(), make_record(order_id="ORD-BAD", customer_email="nope")],
        source="mixed",
    )
    assert run["loaded_records"] == 1
    assert run["dead_letter_records"] == 1
    entry = pipeline.store.list_dead_letter()[0]
    assert entry["record"]["order_id"] == "ORD-BAD"
    assert any("customer_email" in e for e in entry["errors"])


def test_replay_with_corrected_record(pipeline):
    pipeline.run_records([make_record(customer_email="nope")], source="bad")
    entry = pipeline.store.list_dead_letter()[0]
    result = pipeline.replay_dead_letter(
        entry["id"], corrected_record=make_record()
    )
    assert result["replayed"] is True
    assert result["inserted"] is True
    assert pipeline.store.get_dead_letter(entry["id"])["status"] == "replayed"
    _, total = pipeline.store.list_output()
    assert total == 1


def test_replay_still_invalid_stays_pending_and_counts_attempt(pipeline):
    pipeline.run_records([make_record(customer_email="nope")], source="bad")
    entry = pipeline.store.list_dead_letter()[0]
    result = pipeline.replay_dead_letter(entry["id"])
    assert result["replayed"] is False
    after = pipeline.store.get_dead_letter(entry["id"])
    assert after["status"] == "pending"
    assert after["attempts"] == 1


def test_replay_twice_second_is_noop(pipeline):
    pipeline.run_records([make_record(customer_email="nope")], source="bad")
    entry = pipeline.store.list_dead_letter()[0]
    pipeline.replay_dead_letter(entry["id"], corrected_record=make_record())
    again = pipeline.replay_dead_letter(entry["id"], corrected_record=make_record())
    assert again["replayed"] is False
    assert again["reason"] == "already replayed"


def test_replay_unknown_id_raises(pipeline):
    with pytest.raises(KeyError):
        pipeline.replay_dead_letter(4242)


def test_transient_load_failure_retries_then_succeeds(store):
    calls = {"n": 0}
    delays = []

    def flaky_loader(run_id, record):
        calls["n"] += 1
        if calls["n"] < 3:
            raise TransientLoadError("throttled")
        return store.insert_output(run_id, record)

    pipe = Pipeline(store, loader=flaky_loader, sleeper=delays.append)
    run = pipe.run_records([make_record()], source="flaky")
    assert run["loaded_records"] == 1
    assert delays == [0.1, 0.2]


def test_load_failure_exhausting_retries_dead_letters(store):
    delays = []

    def dead_loader(run_id, record):
        raise TransientLoadError("sink down")

    pipe = Pipeline(store, max_retries=2, loader=dead_loader, sleeper=delays.append)
    run = pipe.run_records([make_record()], source="down")
    assert run["loaded_records"] == 0
    assert run["dead_letter_records"] == 1
    entry = store.list_dead_letter()[0]
    assert "load failed after retries" in entry["errors"][0]
    assert delays == [0.1, 0.2]
