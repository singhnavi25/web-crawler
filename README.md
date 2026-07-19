# URL Metadata Extractor

Fetches any web page and returns structured metadata: title, description,
body text, and topic keywords. Runs standalone, as a Celery worker for
batch processing, or as an AWS Lambda behind API Gateway.

## What it extracts

- **title** -- from the `<title>` tag
- **meta_description** -- from `<meta name="description">`
- **body_text** -- visible text, scripts/styles stripped, capped at 5000 chars
- **topics** -- from `<meta name="keywords">` if present, otherwise top 5 words by frequency
- **status_code** / **error** -- clean error reporting, never crashes

## Project structure

```
web-crawler/
├── template.yaml               # SAM template (Lambda + API GW + SQS + DLQ + DynamoDB)
├── docker-compose.yml          # Redis + DynamoDB Local for local dev
├── urls.txt                    # test URLs
├── submit_urls.py              # submit URLs to Celery queue
├── worker_local.py             # local SQS+Lambda simulator
├── requirements.txt            # Python deps (full project)
├── loadtest_100k_steps.txt     # copy-paste runbook for the load test below
├── loadtest/
│   ├── mock_server.py          # deterministic local HTTP server (429/500/ok routes)
│   ├── submit_100k.py          # queues a 100k-URL mix
│   └── drain_100k.py           # drains it in batches of 5000, reports timing
├── metadata_extractor/
│   ├── extractor.py            # extraction logic (sync + async)
│   ├── lambda_handler.py       # Lambda entry point
│   ├── db.py                   # DynamoDB helpers
│   ├── sqs_local.py            # Redis-backed fake SQS
│   ├── tasks.py                # Celery tasks
│   └── requirements.txt        # Lambda-only deps
└── events/
    └── extract_event.json      # sample API Gateway event
```

## Prerequisites

- Python 3.12
- Docker
- AWS SAM CLI (for Lambda deploy)
- AWS CLI with configured credentials

```bash
pip install -r requirements.txt
```

## Standalone script

No queue, no database, just fetch and save:

```bash
python metadata_extractor/extractor.py https://example.com
python metadata_extractor/extractor.py --file urls.txt --output results.json
```

## Batch processing with Celery

Process many URLs in parallel with results stored in DynamoDB.

```bash
# 1. start Redis + DynamoDB Local
docker compose up -d

# 2. start a worker (adjust concurrency as needed)
celery -A metadata_extractor.tasks worker --loglevel=info --concurrency=3

# 3. submit URLs
python submit_urls.py --file urls.txt

# 4. check results
python submit_urls.py --results

# 5. stop
docker compose down
```

## SQS simulation (matches production architecture)

Same pattern as real AWS (queue -> Lambda -> DynamoDB) but running locally.
Redis stands in for SQS, the Lambda handler runs in-process or via SAM.

```bash
docker compose up -d

# submit
python worker_local.py --submit --file urls.txt

# drain queue (in-process, fast)
python worker_local.py --poll

# or through SAM's Lambda Docker runtime (slower, more faithful)
sam build
python worker_local.py --poll --use-sam

# check queue depths and dead-letter queue
python worker_local.py --stats
python worker_local.py --dlq

# check stored results
python submit_urls.py --results
```

On real AWS, SQS triggers Lambda automatically -- you just push URLs
into the queue and Lambda instances spin up to process them in parallel
(up to 1000 concurrent by default). Locally, `worker_local.py` simulates
that polling loop.

## Load test (100k URLs)

Exercises the same SQS-simulation pipeline above at real volume: 100,000
URLs (95,000 normal, 3,000 rate-limited, 1,500 transient failures, 500
built to always fail) queued and drained in batches of 5,000 through the
actual `lambda_handler.handler()` code. Confirms concurrency, retry/backoff,
and dead-lettering all hold up past a handful of test URLs.

Scripts live under `loadtest/`; full step-by-step commands (copy-paste,
run one at a time from the repo root) are in `loadtest_100k_steps.txt`.
Short version:

```bash
docker compose up -d
python3 -c "from metadata_extractor import db; db.create_table_if_not_exists()"
python3 loadtest/mock_server.py &
python3 loadtest/submit_100k.py
python3 loadtest/drain_100k.py
python3 worker_local.py --stats     # queue/DLQ depth
python3 worker_local.py --dlq       # what got dead-lettered
python3 worker_local.py --purge     # cleanup
kill %1
docker compose down
```

Last run: 99,500 succeeded, 500 dead-lettered (exactly the URLs built to
always fail -- nothing recoverable was lost), total time ~530s.

## Lambda deploy

```bash
# build
sam build

# test locally
sam local invoke MetadataExtractorFunction --event events/extract_event.json

# or start a local API
sam local start-api
curl "http://127.0.0.1:3000/extract?url=https://example.com"

# deploy (first time, interactive)
sam deploy --guided

# redeploy after changes (reads saved config)
sam build && sam deploy

# tear down
sam delete
```

## Local vs AWS

| Local | AWS |
|---|---|
| Redis | SQS + DLQ |
| `worker_local.py` polling | AWS event source mapping (automatic) |
| DynamoDB Local (Docker) | DynamoDB (managed) |
| Sequential batches | Parallel Lambda instances |

The extraction code is the same in both environments.

## Dependencies

- `requests` / `httpx` -- HTTP clients (sync and async)
- `beautifulsoup4` + `lxml` -- HTML parsing
- `celery[redis]` -- task queue
- `redis` -- also used by sqs_local.py
- `boto3` -- DynamoDB
