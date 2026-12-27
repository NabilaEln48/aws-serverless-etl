"""Pure record transforms: coercion, normalization, dedupe, partitioning.

Every function here is side-effect free so the transform Lambda can be unit
tested without AWS, a database, or the network.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Iterable

ALLOWED_STATUSES = {"pending", "paid", "shipped", "cancelled", "refunded"}


def clean_string(value: Any) -> str:
    """Trim surrounding whitespace and collapse internal runs of it."""
    if value is None:
        return ""
    return " ".join(str(value).split())


def normalize_email(value: Any) -> str:
    return clean_string(value).lower()


def normalize_currency(value: Any) -> str:
    return clean_string(value).upper()


def normalize_category(value: Any) -> str:
    return clean_string(value).lower() or "uncategorized"


def normalize_status(value: Any) -> str:
    return clean_string(value).lower()


def coerce_amount(value: Any) -> float:
    """Coerce an amount that may arrive as a string like '1,234.50' or '$9.99'."""
    if isinstance(value, bool):
        raise ValueError("amount must be a number")
    if isinstance(value, (int, float)):
        return round(float(value), 2)
    text = clean_string(value).replace(",", "").lstrip("$€£")
    if not text:
        raise ValueError("amount is required")
    return round(float(text), 2)


def coerce_quantity(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("quantity must be an integer")
    if value is None or (isinstance(value, str) and not value.strip()):
        return 1
    return int(float(str(value).strip()))


def parse_event_date(value: Any) -> date:
    """Accept YYYY-MM-DD, ISO datetimes, and DD/MM/YYYY."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = clean_string(value)
    if not text:
        raise ValueError("event_date is required")
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    # ISO strings with timezone / fractional seconds.
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except ValueError as exc:
        raise ValueError(f"unparseable event_date: {value!r}") from exc


def partition_for(event_day: date) -> str:
    """Hive-style date partition, as used for the S3 output layout."""
    return f"dt={event_day.isoformat()}"


def transform_record(raw: dict[str, Any]) -> dict[str, Any]:
    """Normalize one raw order record into the canonical output shape.

    Assumes the record already passed validation; coercion errors still
    raise ValueError so callers can route the record to the dead-letter queue.
    """
    event_day = parse_event_date(raw.get("event_date"))
    return {
        "order_id": clean_string(raw.get("order_id")),
        "customer_email": normalize_email(raw.get("customer_email")),
        "amount": coerce_amount(raw.get("amount")),
        "currency": normalize_currency(raw.get("currency") or "USD"),
        "category": normalize_category(raw.get("category")),
        "status": normalize_status(raw.get("status") or "pending"),
        "quantity": coerce_quantity(raw.get("quantity")),
        "event_date": event_day.isoformat(),
        "partition": partition_for(event_day),
    }


def dedupe_records(
    records: Iterable[dict[str, Any]], key: str = "order_id"
) -> tuple[list[dict[str, Any]], int]:
    """Keep the first occurrence of each key; return (unique, duplicate_count)."""
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    duplicates = 0
    for record in records:
        marker = clean_string(record.get(key))
        if marker in seen:
            duplicates += 1
            continue
        seen.add(marker)
        unique.append(record)
    return unique, duplicates
