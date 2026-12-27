"""Pipeline orchestration: extract -> validate -> transform -> load.

Guarantees:
- Idempotency: the same payload (by content hash) processed twice is a
  no-op the second time; the original run is returned with status
  'skipped_duplicate'.
- Poison records never fail the batch: validation failures and records
  that exhaust load retries land in the dead-letter store with errors.
- Transient load failures retry with exponential backoff.
- Every run is tracked with status and per-stage counts.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from .extract import canonical_records_hash, content_hash, parse_payload
from .retry import call_with_retry
from .store import Store
from .transforms import dedupe_records, transform_record
from .validation import partition_valid, validate_record


@dataclass
class Pipeline:
    store: Store
    max_retries: int = 3
    retry_base_delay: float = 0.1
    sleeper: Callable[[float], None] | None = None
    # Injectable loader for tests / alternate sinks. Default: SQLite store.
    loader: Callable[[int, dict[str, Any]], bool] | None = None

    def _load(self, run_id: int, record: dict[str, Any]) -> bool:
        loader = self.loader or self.store.insert_output
        kwargs: dict[str, Any] = {
            "max_retries": self.max_retries,
            "base_delay": self.retry_base_delay,
        }
        if self.sleeper is not None:
            kwargs["sleeper"] = self.sleeper
        return call_with_retry(lambda: loader(run_id, record), **kwargs)

    def run_records(
        self, records: list[Any], source: str, payload_hash: str | None = None
    ) -> dict[str, Any]:
        digest = payload_hash or canonical_records_hash(records)
        already = self.store.find_processed(digest)
        if already:
            original = self.store.get_run(already["run_id"]) or {}
            return {
                **original,
                "status": "skipped_duplicate",
                "duplicate_of_run_id": already["run_id"],
                "content_hash": digest,
            }

        run_id = self.store.create_run(source, digest, total=len(records))
        valid, invalid = partition_valid(records)
        for record, errors in invalid:
            self.store.add_dead_letter(run_id, record, errors)

        transformed = [transform_record(r) for r in valid]
        unique, duplicates = dedupe_records(transformed)

        loaded = 0
        load_failures = 0
        for record in unique:
            try:
                if self._load(run_id, record):
                    loaded += 1
                else:
                    # order_id already loaded by an earlier file.
                    duplicates += 1
            except Exception as exc:  # retries exhausted -> dead-letter
                load_failures += 1
                self.store.add_dead_letter(
                    run_id, record, [f"load failed after retries: {exc}"]
                )

        dead_letter = len(invalid) + load_failures
        status = "completed" if dead_letter == 0 else "completed_with_errors"
        self.store.finish_run(
            run_id,
            status,
            loaded=loaded,
            duplicates=duplicates,
            dead_letter=dead_letter,
        )
        self.store.mark_processed(digest, run_id, source)
        return self.store.get_run(run_id) or {"id": run_id, "status": status}

    def run_payload(
        self, content: str | bytes, fmt: str, source: str
    ) -> dict[str, Any]:
        records = parse_payload(content, fmt)
        return self.run_records(records, source, payload_hash=content_hash(content))

    def replay_dead_letter(
        self, dlq_id: int, corrected_record: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Retry one dead-letter record, optionally with a corrected payload."""
        entry = self.store.get_dead_letter(dlq_id)
        if entry is None:
            raise KeyError(f"dead-letter record {dlq_id} not found")
        if entry["status"] == "replayed":
            return {**entry, "replayed": False, "reason": "already replayed"}

        candidate = corrected_record if corrected_record is not None else entry["record"]
        errors = validate_record(candidate)
        if errors:
            self.store.record_dead_letter_attempt(dlq_id, errors)
            return {
                **self.store.get_dead_letter(dlq_id),
                "replayed": False,
                "errors": errors,
            }

        record = transform_record(candidate)
        run_id = entry["run_id"] or self.store.create_run(
            "dead-letter-replay", canonical_records_hash([candidate]), total=1
        )
        inserted = self._load(run_id, record)
        self.store.mark_dead_letter_replayed(dlq_id)
        return {
            **self.store.get_dead_letter(dlq_id),
            "replayed": True,
            "inserted": inserted,
            "output": record,
        }
