"""Schema validation with per-record, per-field error messages.

Invalid records are not dropped silently and do not fail the whole batch:
the pipeline routes them to the dead-letter store with these errors attached.
"""

from __future__ import annotations

import re
from typing import Any

from .transforms import (
    ALLOWED_STATUSES,
    clean_string,
    coerce_amount,
    coerce_quantity,
    parse_event_date,
)

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
CURRENCY_RE = re.compile(r"^[A-Za-z]{3}$")


def validate_record(raw: Any) -> list[str]:
    """Return a list of validation errors; empty means the record is valid."""
    if not isinstance(raw, dict):
        return ["record must be an object"]
    errors: list[str] = []

    if not clean_string(raw.get("order_id")):
        errors.append("order_id is required")

    email = clean_string(raw.get("customer_email"))
    if not email:
        errors.append("customer_email is required")
    elif not EMAIL_RE.match(email):
        errors.append("customer_email is not a valid email address")

    try:
        amount = coerce_amount(raw.get("amount"))
        if amount < 0:
            errors.append("amount must not be negative")
    except (TypeError, ValueError):
        errors.append("amount must be a number")

    currency = clean_string(raw.get("currency") or "USD")
    if not CURRENCY_RE.match(currency):
        errors.append("currency must be a 3-letter code")

    status = clean_string(raw.get("status") or "pending").lower()
    if status not in ALLOWED_STATUSES:
        errors.append(
            "status must be one of " + ", ".join(sorted(ALLOWED_STATUSES))
        )

    try:
        quantity = coerce_quantity(raw.get("quantity"))
        if quantity < 1:
            errors.append("quantity must be at least 1")
    except (TypeError, ValueError):
        errors.append("quantity must be an integer")

    try:
        parse_event_date(raw.get("event_date"))
    except (TypeError, ValueError):
        errors.append("event_date must be a valid date")

    return errors


def partition_valid(
    records: list[Any],
) -> tuple[list[dict[str, Any]], list[tuple[Any, list[str]]]]:
    """Split records into (valid, [(record, errors), ...])."""
    valid: list[dict[str, Any]] = []
    invalid: list[tuple[Any, list[str]]] = []
    for record in records:
        errors = validate_record(record)
        if errors:
            invalid.append((record, errors))
        else:
            valid.append(record)
    return valid, invalid
