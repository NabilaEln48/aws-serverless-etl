# How the AWS pieces map to the local code

The pipeline logic is identical locally and on AWS; only the adapters change.

| Concern | On AWS (template.yaml) | Locally |
| --- | --- | --- |
| Trigger | S3 `ObjectCreated` under `incoming/` (`.csv` / `.json`) | `POST /api/ingest`, `scripts/run_local.py` |
| Compute | Lambda `app.lambdas.etl_handler` (python3.12) | Same handler functions, called directly |
| Scheduled sweep | EventBridge `rate(1 hour)` → `scheduled_handler` | `GET /api/stats` |
| Idempotency ledger | DynamoDB `etl-runs-<stage>`, `content_hash` partition key, conditional writes | SQLite `processed_files` table |
| Run tracking | DynamoDB run items | SQLite `pipeline_runs` table |
| Curated output | S3 `curated/dt=YYYY-MM-DD/...` partitions | SQLite `output_records` with `partition` column |
| Poison records | SQS dead-letter queue (14-day retention) | SQLite `dead_letter` table |
| Replay | Redrive / re-invoke with a corrected payload | `POST /api/dead-letter/{id}/replay` |
| Retries | Lambda async retries + in-code exponential backoff | `app/retry.py` with injectable sleeper |
| Alarms | CloudWatch: Lambda errors, DLQ depth, p95 duration → SNS | — (stats endpoint) |
| IAM | Per-function least-privilege policies in the template | — |

## Notes

- **boto3 is optional locally.** It is imported lazily inside
  `_fetch_s3_object` only when a real S3 event arrives; the Lambda runtime
  provides it, so it is not in `requirements.txt`.
- **At-least-once delivery is assumed.** S3 notifications can duplicate;
  the SHA-256 content hash makes reprocessing a no-op either way.
- **First write wins per `order_id`.** A later file carrying the same
  `order_id` counts as a duplicate instead of overwriting curated output.
- The FastAPI app is the operator/control plane; on AWS the same
  inspection and replay operations map to DynamoDB/SQS console or CLI calls,
  or the API can be deployed behind API Gateway unchanged.
