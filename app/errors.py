"""Pipeline error types."""


class ExtractError(ValueError):
    """Raised when a payload cannot be parsed into records at all."""


class TransientLoadError(RuntimeError):
    """A retryable load failure (throttling, a dropped connection, ...)."""


class RecordValidationError(ValueError):
    """One record failed schema validation; carries per-field messages."""

    def __init__(self, errors: list[str]):
        self.errors = errors
        super().__init__("; ".join(errors))
