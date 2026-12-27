"""Lambda handlers: pure, testable, runnable without AWS credentials.

Deployed shape (template.yaml):
  S3 input bucket --ObjectCreated--> extract/ETL Lambda
  EventBridge schedule ------------> scheduled Lambda (backfill / sweep)
  failures ------------------------> SQS dead-letter queue + CloudWatch alarm

Locally the same handlers accept inline payloads (`records` / `content`)
so tests and the FastAPI control plane exercise the exact code path.
boto3 is imported lazily and only when a real S3 object must be fetched.
"""

from __future__ import annotations

import json
import urllib.parse
from typing import Any

from .config import Settings
from .errors import ExtractError
from .etl import Pipeline
from .extract import infer_format, parse_payload
from .store import Store
from .transforms import transform_record
from .validation import partition_valid

_default_pipeline: Pipeline | None = None


def get_pipeline() -> Pipeline:
    """Module-level pipeline, reused across warm Lambda invocations."""
    global _default_pipeline
    if _default_pipeline is None:
        settings = Settings.from_env()
        _default_pipeline = Pipeline(
            Store(settings.database_path),
            max_retries=settings.max_retries,
            retry_base_delay=settings.retry_base_delay_seconds,
        )
    return _default_pipeline


def set_pipeline(pipeline: Pipeline | None) -> None:
    """Test hook: inject an in-memory pipeline."""
    global _default_pipeline
    _default_pipeline = pipeline


def _s3_records(event: dict[str, Any]) -> list[tuple[str, str]]:
    """Extract (bucket, key) pairs from an S3 notification event."""
    pairs = []
    for record in event.get("Records", []) or []:
        s3 = record.get("s3") or {}
        bucket = (s3.get("bucket") or {}).get("name", "")
        key = urllib.parse.unquote_plus((s3.get("object") or {}).get("key", ""))
        if bucket and key:
            pairs.append((bucket, key))
    return pairs


def _fetch_s3_object(bucket: str, key: str) -> bytes:
    # Lazy import: boto3 is provided by the Lambda runtime, optional locally.
    import boto3  # type: ignore[import-not-found]

    client = boto3.client("s3")
    return client.get_object(Bucket=bucket, Key=key)["Body"].read()


def extract_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Extract stage only: parse a payload / S3 event into raw records."""
    if "content" in event:
        records = parse_payload(event["content"], event.get("format", "json"))
        return {"records": records, "count": len(records)}
    if "records" in event:
        return {"records": event["records"], "count": len(event["records"])}
    pairs = _s3_records(event)
    if pairs:
        extracted = []
        for bucket, key in pairs:
            body = _fetch_s3_object(bucket, key)
            extracted.extend(parse_payload(body, infer_format(key)))
        return {"records": extracted, "count": len(extracted)}
    raise ExtractError("event has no content, records, or S3 object reference")


def transform_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Transform stage only: validate + normalize, report rejects."""
    records = event.get("records")
    if records is None:
        records = extract_handler(event, context)["records"]
    valid, invalid = partition_valid(records)
    return {
        "transformed": [transform_record(r) for r in valid],
        "rejected": [
            {"record": record, "errors": errors} for record, errors in invalid
        ],
        "counts": {"input": len(records), "valid": len(valid), "rejected": len(invalid)},
    }


def load_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Load stage only: persist already-transformed records."""
    pipeline = get_pipeline()
    records = event.get("transformed") or event.get("records") or []
    run_id = pipeline.store.create_run(
        event.get("source", "load-lambda"), "load-only", total=len(records)
    )
    loaded = duplicates = 0
    for record in records:
        if pipeline._load(run_id, record):
            loaded += 1
        else:
            duplicates += 1
    pipeline.store.finish_run(run_id, "completed", loaded=loaded, duplicates=duplicates)
    return {"run_id": run_id, "loaded": loaded, "duplicates": duplicates}


def etl_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Full pipeline. This is the S3-triggered entry point in template.yaml."""
    pipeline = get_pipeline()
    runs: list[dict[str, Any]] = []

    pairs = _s3_records(event)
    if pairs:
        for bucket, key in pairs:
            body = _fetch_s3_object(bucket, key)
            runs.append(
                pipeline.run_payload(body, infer_format(key), source=f"s3://{bucket}/{key}")
            )
    elif "content" in event:
        runs.append(
            pipeline.run_payload(
                event["content"],
                event.get("format", "json"),
                source=event.get("source", "inline-payload"),
            )
        )
    elif "records" in event:
        runs.append(
            pipeline.run_records(event["records"], source=event.get("source", "inline-records"))
        )
    else:
        raise ExtractError("event has no content, records, or S3 object reference")

    return {
        "statusCode": 200,
        "body": json.dumps({"runs": runs}, default=str),
        "runs": runs,
    }


def scheduled_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """EventBridge entry point: report pipeline health / pending DLQ depth.

    In deployment this is where a sweep of unprocessed prefixes or a DLQ
    depth check would run; locally it returns the same stats the API serves.
    """
    stats = get_pipeline().store.stats()
    return {
        "statusCode": 200,
        "trigger": event.get("detail-type", "Scheduled Event"),
        "stats": stats,
    }


# Conventional Lambda names.
lambda_handler = etl_handler
