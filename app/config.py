"""Runtime configuration, read from the environment with local defaults.

The same settings map onto Lambda environment variables in template.yaml
(OUTPUT_BUCKET, DLQ_URL, TABLE_NAME, ...). Locally everything falls back to
a SQLite file so the pipeline runs with no AWS account and no credentials.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_path: str = "etl.db"
    max_retries: int = 3
    retry_base_delay_seconds: float = 0.1
    # AWS names, only used when actually deployed (see template.yaml).
    input_bucket: str = ""
    output_bucket: str = ""
    dlq_url: str = ""
    table_name: str = ""

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_path=os.environ.get("ETL_DATABASE_PATH", "etl.db"),
            max_retries=int(os.environ.get("ETL_MAX_RETRIES", "3")),
            retry_base_delay_seconds=float(
                os.environ.get("ETL_RETRY_BASE_DELAY", "0.1")
            ),
            input_bucket=os.environ.get("INPUT_BUCKET", ""),
            output_bucket=os.environ.get("OUTPUT_BUCKET", ""),
            dlq_url=os.environ.get("DLQ_URL", ""),
            table_name=os.environ.get("TABLE_NAME", ""),
        )
