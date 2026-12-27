"""Labelled seed/sample data for local runs and demos.

Deliberately includes one duplicate and two invalid records so a seeded
run demonstrates dedupe and dead-letter routing, not just the happy path.
"""

from __future__ import annotations

from typing import Any

SEED_SOURCE = "seed:sample-orders"

SEED_RECORDS: list[dict[str, Any]] = [
    {
        "order_id": "ORD-1001",
        "customer_email": "  Alice@Example.com ",
        "amount": "129.99",
        "currency": "cad",
        "category": "Books",
        "status": "PAID",
        "quantity": 2,
        "event_date": "2026-12-20",
    },
    {
        "order_id": "ORD-1002",
        "customer_email": "bob@example.com",
        "amount": 49.5,
        "currency": "CAD",
        "category": "games",
        "status": "shipped",
        "quantity": 1,
        "event_date": "2026-12-20",
    },
    {
        "order_id": "ORD-1003",
        "customer_email": "carol@example.com",
        "amount": "$1,020.00",
        "currency": "USD",
        "category": "Electronics",
        "status": "paid",
        "quantity": 1,
        "event_date": "21/12/2026",
    },
    # Duplicate of ORD-1001 inside the same batch: counted, not reloaded.
    {
        "order_id": "ORD-1001",
        "customer_email": "alice@example.com",
        "amount": 129.99,
        "currency": "CAD",
        "category": "books",
        "status": "paid",
        "quantity": 2,
        "event_date": "2026-12-20",
    },
    # Invalid: bad email and negative amount -> dead-letter queue.
    {
        "order_id": "ORD-1004",
        "customer_email": "not-an-email",
        "amount": -5,
        "currency": "CAD",
        "category": "books",
        "status": "paid",
        "quantity": 1,
        "event_date": "2026-12-21",
    },
    # Invalid: unknown status -> dead-letter queue.
    {
        "order_id": "ORD-1005",
        "customer_email": "dave@example.com",
        "amount": 10,
        "currency": "CAD",
        "category": "books",
        "status": "teleported",
        "quantity": 1,
        "event_date": "2026-12-21",
    },
]
