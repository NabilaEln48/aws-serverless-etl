import pytest

from app.errors import TransientLoadError
from app.retry import backoff_delays, call_with_retry


def test_backoff_delays_double_each_time():
    assert backoff_delays(3, 0.1) == [0.1, 0.2, 0.4]
    assert backoff_delays(0, 0.1) == []


def test_retry_succeeds_after_transient_failures():
    attempts = {"n": 0}
    delays = []

    def flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise TransientLoadError("throttled")
        return "ok"

    assert call_with_retry(flaky, max_retries=3, base_delay=0.1, sleeper=delays.append) == "ok"
    assert attempts["n"] == 3
    assert delays == [0.1, 0.2]


def test_retry_exhaustion_raises():
    delays = []

    def always_fails():
        raise TransientLoadError("down")

    with pytest.raises(TransientLoadError):
        call_with_retry(always_fails, max_retries=2, base_delay=0.5, sleeper=delays.append)
    assert delays == [0.5, 1.0]


def test_non_retryable_error_propagates_immediately():
    attempts = {"n": 0}

    def bad():
        attempts["n"] += 1
        raise ValueError("permanent")

    with pytest.raises(ValueError):
        call_with_retry(bad, max_retries=3, sleeper=lambda _: None)
    assert attempts["n"] == 1
