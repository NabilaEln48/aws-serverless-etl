"""API request/response schemas."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class IngestRequest(BaseModel):
    """Submit a batch inline: either parsed records or raw CSV/JSON content."""

    source: str = Field(default="api-ingest", examples=["s3://input-bucket/orders.csv"])
    format: Literal["json", "csv"] = "json"
    records: list[dict[str, Any]] | None = None
    content: str | None = None


class ReplayRequest(BaseModel):
    """Optionally supply a corrected record when replaying a DLQ entry."""

    record: dict[str, Any] | None = None
