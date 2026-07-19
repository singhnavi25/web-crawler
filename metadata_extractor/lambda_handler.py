"""
lambda_handler.py

Lambda entry point. Handles two kinds of events:

1. API Gateway (HTTP API v2) -- single URL via query string
   GET /extract?url=https://example.com

2. SQS batch -- list of URLs in event["Records"], processed concurrently.
   Failed URLs are reported back as batch item failures so SQS only
   retries those, not the whole batch.
"""

import os
import json
import asyncio
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor

import httpx

import extractor
import db


# Max concurrent fetches per invocation. Don't want to open 5000
# sockets at once when processing a full SQS batch.
MAX_CONCURRENCY = int(os.environ.get("MAX_CONCURRENCY", "150"))

# How many times to retry 429/5xx within a single invocation
# before giving up and letting SQS redeliver the message
MAX_FETCH_RETRIES = int(os.environ.get("MAX_FETCH_RETRIES", "5"))

# Parsing (BeautifulSoup) is CPU-bound. Offload to an executor
# so it doesn't block the async event loop during fetches.
# "thread" = default, low overhead. "process" = real parallelism
# but pays a pickling cost per page.
PARSE_EXECUTOR_KIND = os.environ.get("PARSE_EXECUTOR", "thread")
PARSE_WORKERS = int(os.environ.get("PARSE_WORKERS", "8"))

# Reuse across warm invocations (ProcessPoolExecutor is expensive to spawn)
if PARSE_EXECUTOR_KIND == "process":
    _parse_executor = ProcessPoolExecutor(max_workers=PARSE_WORKERS)
else:
    _parse_executor = ThreadPoolExecutor(max_workers=PARSE_WORKERS)


def handler(event, context):
    if "Records" in event:
        return _handle_sqs_batch(event)
    return _handle_http(event)


def _handle_http(event):
    """Single-URL request from API Gateway."""
    params = event.get("queryStringParameters") or {}
    url = params.get("url")

    if not url:
        return {
            "statusCode": 400,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "error": "Missing required query parameter: url",
                "usage": "GET /extract?url=https://example.com",
            }),
        }

    result = extractor.extract(url)

    return {
        "statusCode": 200,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(result, ensure_ascii=False),
    }


def _handle_sqs_batch(event):
    """Process a batch of SQS messages (URLs) concurrently."""
    records = event["Records"]
    outcomes = asyncio.run(_process_batch(records))

    successes = [o["result"] for o in outcomes if not o["failed"]]
    if successes:
        db.save_results_batch(successes)

    # Only report failures -- SQS will redeliver just those messages.
    # Requires FunctionResponseTypes: ReportBatchItemFailures in template.yaml,
    # otherwise SQS retries the entire batch including successes.
    batch_item_failures = [
        {"itemIdentifier": o["messageId"]} for o in outcomes if o["failed"]
    ]

    print(
        f"batch={len(records)} ok={len(successes)} failed={len(batch_item_failures)}"
    )

    return {"batchItemFailures": batch_item_failures}


async def _process_batch(records):
    semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
    limits = httpx.Limits(
        max_connections=MAX_CONCURRENCY,
        max_keepalive_connections=MAX_CONCURRENCY,
    )
    async with httpx.AsyncClient(limits=limits) as client:
        tasks = [_process_one(client, semaphore, record) for record in records]
        return await asyncio.gather(*tasks)


async def _process_one(client, semaphore, record):
    message_id = record["messageId"]
    url = record["body"]

    try:
        async with semaphore:
            result = await extractor.extract_async(
                client, url, max_retries=MAX_FETCH_RETRIES, executor=_parse_executor
            )
        failed = result.get("error") is not None
        if failed:
            print(f"failed: {url} -- {result['error']}")
        return {"messageId": message_id, "result": result, "failed": failed}
    except Exception as e:
        # don't let one bad URL take down the whole batch
        print(f"unexpected error: {url} -- {e}")
        return {"messageId": message_id, "result": None, "failed": True}
