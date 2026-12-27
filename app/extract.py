"""Extraction: parse CSV / JSON payloads and fingerprint them.

The content hash is the idempotency key: S3 notifications are at-least-once,
so the same file can trigger the pipeline twice and the second run must be
a no-op.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
from typing import Any

from .errors import ExtractError


def content_hash(payload: bytes | str) -> str:
    data = payload.encode("utf-8") if isinstance(payload, str) else payload
    return hashlib.sha256(data).hexdigest()


def canonical_records_hash(records: list[Any]) -> str:
    """Hash records independent of key order / whitespace."""
    canonical = json.dumps(records, sort_keys=True, separators=(",", ":"), default=str)
    return content_hash(canonical)


def parse_json(content: str | bytes) -> list[Any]:
    text = content.decode("utf-8") if isinstance(content, bytes) else content
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ExtractError(f"invalid JSON payload: {exc}") from exc
    if isinstance(data, dict):
        # Accept {"records": [...]} envelopes as well as a bare object.
        if isinstance(data.get("records"), list):
            return data["records"]
        return [data]
    if isinstance(data, list):
        return data
    raise ExtractError("JSON payload must be an object or a list of objects")


def parse_csv(content: str | bytes) -> list[dict[str, Any]]:
    text = content.decode("utf-8") if isinstance(content, bytes) else content
    reader = csv.DictReader(io.StringIO(text))
    if reader.fieldnames is None:
        raise ExtractError("CSV payload has no header row")
    rows: list[dict[str, Any]] = []
    for row in reader:
        # Skip fully blank lines that DictReader surfaces as empty values.
        if all(value is None or str(value).strip() == "" for value in row.values()):
            continue
        rows.append({(k or "").strip(): v for k, v in row.items() if k})
    return rows


def parse_payload(content: str | bytes, fmt: str) -> list[Any]:
    fmt = fmt.strip().lower()
    if fmt == "json":
        return parse_json(content)
    if fmt == "csv":
        return parse_csv(content)
    raise ExtractError(f"unsupported format: {fmt!r} (expected 'csv' or 'json')")


def infer_format(key_or_name: str) -> str:
    lower = key_or_name.lower()
    if lower.endswith(".csv"):
        return "csv"
    if lower.endswith(".json") or lower.endswith(".ndjson"):
        return "json"
    raise ExtractError(f"cannot infer format from {key_or_name!r}")
