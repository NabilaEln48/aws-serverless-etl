"""Retry with exponential backoff for transient load failures.

The sleeper is injectable so tests verify the backoff schedule without
actually sleeping. In Lambda this complements (not replaces) the SQS
redrive / dead-letter configuration in template.yaml.
"""

from __future__ import annotations

import time
from typing import Callable, TypeVar

from .errors import TransientLoadError

T = TypeVar("T")


def backoff_delays(max_retries: int, base_delay: float) -> list[float]:
    """Delay before retry 1, 2, ... : base, 2*base, 4*base, ..."""
    return [base_delay * (2**attempt) for attempt in range(max_retries)]


def call_with_retry(
    func: Callable[[], T],
    *,
    max_retries: int = 3,
    base_delay: float = 0.1,
    sleeper: Callable[[float], None] = time.sleep,
    retryable: tuple[type[BaseException], ...] = (TransientLoadError,),
) -> T:
    """Call func, retrying retryable failures with exponential backoff.

    Total attempts = 1 + max_retries. Non-retryable errors propagate at once.
    """
    delays = backoff_delays(max_retries, base_delay)
    last_error: BaseException | None = None
    for attempt in range(max_retries + 1):
        try:
            return func()
        except retryable as exc:  # type: ignore[misc]
            last_error = exc
            if attempt < max_retries:
                sleeper(delays[attempt])
    assert last_error is not None
    raise last_error
