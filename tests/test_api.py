from tests.conftest import make_record


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_ingest_records_then_query_output(client):
    response = client.post(
        "/api/ingest",
        json={"source": "api-test", "records": [make_record(), make_record(order_id="ORD-2", status="shipped", category="games")]},
    )
    assert response.status_code == 201
    assert response.json()["loaded_records"] == 2

    output = client.get("/api/output").json()
    assert output["total"] == 2
    shipped = client.get("/api/output", params={"status": "shipped"}).json()
    assert shipped["total"] == 1
    assert shipped["records"][0]["order_id"] == "ORD-2"
    books = client.get("/api/output", params={"category": "books"}).json()
    assert books["total"] == 1
    partition = client.get(
        "/api/output", params={"partition": "dt=2026-12-20"}
    ).json()
    assert partition["total"] == 2


def test_output_pagination(client):
    records = [make_record(order_id=f"ORD-{i}") for i in range(5)]
    client.post("/api/ingest", json={"records": records})
    page = client.get("/api/output", params={"limit": 2, "offset": 2}).json()
    assert page["total"] == 5
    assert len(page["records"]) == 2


def test_ingest_csv_content(client):
    csv_text = (
        "order_id,customer_email,amount,event_date\n"
        "ORD-CSV,gina@example.com,8.00,2026-12-24\n"
    )
    response = client.post(
        "/api/ingest", json={"format": "csv", "content": csv_text}
    )
    assert response.status_code == 201
    assert response.json()["loaded_records"] == 1


def test_ingest_requires_payload(client):
    assert client.post("/api/ingest", json={}).status_code == 422


def test_ingest_malformed_json_content_is_422(client):
    response = client.post(
        "/api/ingest", json={"format": "json", "content": "{broken"}
    )
    assert response.status_code == 422


def test_ingest_same_batch_twice_skips_duplicate(client):
    body = {"records": [make_record()]}
    first = client.post("/api/ingest", json=body).json()
    second = client.post("/api/ingest", json=body).json()
    assert first["status"] == "completed"
    assert second["status"] == "skipped_duplicate"


def test_runs_list_and_get(client):
    run = client.post("/api/ingest", json={"records": [make_record()]}).json()
    runs = client.get("/api/runs").json()
    assert runs["count"] == 1
    fetched = client.get(f"/api/runs/{run['id']}").json()
    assert fetched["id"] == run["id"]
    assert client.get("/api/runs/9999").status_code == 404


def test_seed_dead_letter_and_replay_flow(client):
    run = client.post("/api/seed").json()
    assert run["loaded_records"] == 3
    assert run["dead_letter_records"] == 2

    entries = client.get("/api/dead-letter", params={"status": "pending"}).json()
    assert entries["count"] == 2
    bad_email = next(
        e for e in entries["entries"] if e["record"]["order_id"] == "ORD-1004"
    )
    # Replaying without a fix is a 422 and keeps it pending.
    assert client.post(f"/api/dead-letter/{bad_email['id']}/replay", json={}).status_code == 422
    fixed = dict(bad_email["record"], customer_email="fixed@example.com", amount=5)
    replayed = client.post(
        f"/api/dead-letter/{bad_email['id']}/replay", json={"record": fixed}
    )
    assert replayed.status_code == 200
    assert replayed.json()["replayed"] is True
    assert client.get("/api/stats").json()["dead_letter_pending"] == 1


def test_replay_unknown_dead_letter_is_404(client):
    assert client.post("/api/dead-letter/9999/replay", json={}).status_code == 404


def test_stats_shape(client):
    client.post("/api/seed")
    stats = client.get("/api/stats").json()
    assert stats["runs"] == 1
    assert stats["output_records"] == 3
    assert stats["dead_letter_pending"] == 2
    assert stats["output_by_partition"]["dt=2026-12-20"] == 2
    assert stats["total_amount"] > 0
