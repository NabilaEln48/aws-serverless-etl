"""Run the pipeline locally against the seed batch + sample files.

Usage: python scripts/run_local.py [db-path]
Prints each run summary and final stats. No AWS account needed.
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.etl import Pipeline  # noqa: E402
from app.seed import SEED_RECORDS, SEED_SOURCE  # noqa: E402
from app.store import Store  # noqa: E402


def main() -> None:
    db_path = sys.argv[1] if len(sys.argv) > 1 else ":memory:"
    pipeline = Pipeline(Store(db_path), sleeper=lambda _: None)
    root = Path(__file__).resolve().parent.parent

    runs = [pipeline.run_records(SEED_RECORDS, source=SEED_SOURCE)]
    for name, fmt in (("orders.csv", "csv"), ("orders.json", "json")):
        content = (root / "sample_data" / name).read_text()
        runs.append(pipeline.run_payload(content, fmt, source=f"sample_data/{name}"))
    # Re-delivering the seed batch demonstrates idempotency: skipped_duplicate.
    runs.append(pipeline.run_records(SEED_RECORDS, source=SEED_SOURCE))

    print(json.dumps({"runs": runs, "stats": pipeline.store.stats()}, indent=2))


if __name__ == "__main__":
    main()
