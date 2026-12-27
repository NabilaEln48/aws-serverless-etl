# AWS Serverless ETL

A serverless ETL pipeline for order records: files land in S3, a Lambda
extracts / validates / transforms / loads them into date-partitioned
output, poison records go to a dead-letter queue for inspection and
replay, and re-delivering the same file is a no-op.

The same code runs locally with no AWS account: Lambda handlers are pure
functions, the store is SQLite (stdlib), and a FastAPI control plane
exposes ingest, run tracking, output queries, and DLQ replay. boto3 is
imported lazily, only when a real S3 event must be fetched.

## Architecture

```mermaid
flowchart LR
    subgraph AWS
        S3I[(S3 input bucket<br/>incoming/*.csv|*.json)] -->|ObjectCreated| L[Lambda<br/>etl_handler]
        EB[EventBridge<br/>rate 1 hour] --> LS[Lambda<br/>scheduled_handler]
        L -->|curated/dt=YYYY-MM-DD/| S3O[(S3 output bucket)]
        L -->|run + idempotency ledger| DDB[(DynamoDB<br/>etl-runs)]
        L -->|poison records| DLQ[[SQS dead-letter queue]]
        DLQ --> AL[CloudWatch alarms<br/>DLQ depth / errors / p95] --> SNS[SNS topic]
    end
    subgraph Local
        API[FastAPI control plane] --> P[Pipeline<br/>extract → validate → transform → load]
        P --> SQ[(SQLite store)]
    end
    L -.same pipeline code.-> P
```

Pipeline stages (`app/`):

| Stage | Module | What it does |
| --- | --- | --- |
| Extract | `extract.py` | Parse CSV/JSON (list, bare object, or `{"records": [...]}` envelope); SHA-256 content hash |
| Validate | `validation.py` | Schema checks with per-record, per-field errors |
| Transform | `transforms.py` | Type coercion (`"$1,234.50"` → `1234.5`), trim/case normalization, date parsing, `dt=` partitioning, dedupe by `order_id` |
| Load | `etl.py`, `store.py` | Retry with exponential backoff (`retry.py`); failures and poison records → dead-letter store |
| Handlers | `lambdas.py` | `etl_handler` (S3-triggered), `extract_handler`, `transform_handler`, `load_handler`, `scheduled_handler` |

Key guarantees:

- **Idempotency** — the payload's content hash is the ledger key. S3
  notifications are at-least-once; processing the same file twice returns
  the original run with status `skipped_duplicate` and loads nothing.
- **Poison records never fail the batch** — invalid records and records
  that exhaust load retries land in the dead-letter store with their
  errors; the rest of the batch loads and the run is marked
  `completed_with_errors`.
- **First write wins per `order_id`** — a later file carrying an
  already-loaded `order_id` counts it as a duplicate.
- **Run tracking** — every run records source, content hash, status, and
  total / loaded / duplicate / dead-letter counts.

How each AWS resource maps to the local code: [docs/aws-mapping.md](docs/aws-mapping.md).

## Run locally

```bash
pip install -r requirements-dev.txt
uvicorn app.main:app --reload --port 8000
# or: make run
```

Seed the labelled sample batch (3 valid, 1 duplicate, 2 poison records —
on purpose, to show dedupe + DLQ):

```bash
curl -X POST localhost:8000/api/seed
curl localhost:8000/api/stats
curl "localhost:8000/api/output?partition=dt=2026-12-20"
curl "localhost:8000/api/dead-letter?status=pending"
```

Or run the whole pipeline from the CLI, including an idempotent re-delivery:

```bash
python scripts/run_local.py
```

### Docker

```bash
docker compose up --build
curl localhost:8000/health
```

### Deploy to AWS (SAM)

`template.yaml` defines the input/output S3 buckets (encrypted, public
access blocked), three Lambda functions with least-privilege IAM, the SQS
dead-letter queue (14-day retention), an EventBridge hourly schedule, the
DynamoDB run/idempotency table, and CloudWatch alarms (Lambda errors, DLQ
depth, p95 duration) → SNS.

```bash
sam validate --lint
sam build
sam deploy --guided   # pick a region + Stage; optionally an AlarmEmail
aws s3 cp sample_data/orders.csv s3://<InputBucketName>/incoming/orders.csv
```

## API reference

Base URL locally: `http://localhost:8000` · Interactive docs at `/docs`.

| Method | Path | Description |
| --- | --- | --- |
| GET | `/health` | Service health |
| POST | `/api/ingest` | Ingest a batch: `records` list or raw `content` + `format` (`json`/`csv`) |
| POST | `/api/seed` | Load the labelled sample batch |
| GET | `/api/runs` | List pipeline runs (`limit`, `offset`) |
| GET | `/api/runs/{id}` | One run with status + counts |
| GET | `/api/output` | Partitioned output; filter `status`, `category`, `partition`; paginate `limit`/`offset` |
| GET | `/api/dead-letter` | Dead-letter entries; filter `status=pending\|replayed` |
| POST | `/api/dead-letter/{id}/replay` | Replay an entry, optionally with a corrected `record` |
| GET | `/api/stats` | Run/output/DLQ counts, output by status and partition |

Example ingest:

```bash
curl -X POST localhost:8000/api/ingest -H 'content-type: application/json' -d '{
  "source": "s3://input-bucket/incoming/orders.json",
  "records": [
    {"order_id": "ORD-1", "customer_email": "Alice@Example.com",
     "amount": "$129.99", "currency": "cad", "category": "Books",
     "status": "PAID", "quantity": 2, "event_date": "2026-12-20"}
  ]
}'
```

```json
{
  "id": 1,
  "source": "s3://input-bucket/incoming/orders.json",
  "status": "completed",
  "total_records": 1,
  "loaded_records": 1,
  "duplicate_records": 0,
  "dead_letter_records": 0
}
```

Replaying a dead-letter record with a correction:

```bash
curl -X POST localhost:8000/api/dead-letter/1/replay \
  -H 'content-type: application/json' \
  -d '{"record": {"order_id": "ORD-1004", "customer_email": "fixed@example.com",
       "amount": 5, "currency": "CAD", "category": "books",
       "status": "paid", "quantity": 1, "event_date": "2026-12-21"}}'
```

## Configuration

| Env var | Default | Meaning |
| --- | --- | --- |
| `ETL_DATABASE_PATH` | `etl.db` | Local SQLite store path |
| `ETL_MAX_RETRIES` | `3` | Load retries before dead-lettering |
| `ETL_RETRY_BASE_DELAY` | `0.1` | First backoff delay (seconds), doubling each retry |
| `INPUT_BUCKET` / `OUTPUT_BUCKET` / `DLQ_URL` / `TABLE_NAME` | — | Set by SAM on Lambda |

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

The suite covers transforms, validation, CSV/JSON extraction, retry
backoff, pipeline counts, content-hash idempotency, DLQ replay, the Lambda
handlers (including a mocked S3 event), and every API endpoint. CI runs it
on Python 3.12 for every push and pull request.

## Project layout

```
app/            pipeline, Lambda handlers, FastAPI control plane, SQLite store
tests/          pytest suite
template.yaml   AWS SAM infrastructure
sample_data/    sample CSV/JSON order files
scripts/        local pipeline runner
docs/           AWS <-> local mapping notes
```

## License

MIT — see [LICENSE](LICENSE).

Made by ELN
