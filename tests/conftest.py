import pytest
from fastapi.testclient import TestClient

from app import lambdas
from app.etl import Pipeline
from app.main import create_app
from app.store import Store


def make_record(**overrides):
    record = {
        "order_id": "ORD-1",
        "customer_email": "Alice@Example.com",
        "amount": "10.50",
        "currency": "cad",
        "category": "Books",
        "status": "PAID",
        "quantity": 1,
        "event_date": "2026-12-20",
    }
    record.update(overrides)
    return record


@pytest.fixture()
def store():
    return Store(":memory:")


@pytest.fixture()
def pipeline(store):
    # No real sleeping in tests; record delays instead.
    delays = []
    pipe = Pipeline(store, max_retries=3, retry_base_delay=0.1, sleeper=delays.append)
    pipe.delays = delays
    return pipe


@pytest.fixture()
def client(pipeline):
    return TestClient(create_app(pipeline))


@pytest.fixture(autouse=True)
def lambda_pipeline(pipeline):
    lambdas.set_pipeline(pipeline)
    yield pipeline
    lambdas.set_pipeline(None)
