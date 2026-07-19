"""
db.py

Read/write extraction results to DynamoDB.

Locally: talks to DynamoDB Local via docker-compose (port 8000).
On AWS: remove the endpoint override and it hits real DynamoDB.

Table has one key: url (string). Everything else is attributes.
"""

import os
from datetime import datetime, timezone

import boto3


def _client_kwargs():
    """Build boto3 connection kwargs. Reads env vars on each call instead
    of caching at import time -- sam local invoke sets env vars after the
    module is already imported, so a cached value would be stale."""
    kwargs = {"region_name": os.environ.get("AWS_REGION", "us-east-1")}
    endpoint = os.environ.get("DYNAMODB_ENDPOINT", "http://localhost:8000")
    if endpoint:
        # DynamoDB Local doesn't check creds but boto3 requires them
        kwargs["endpoint_url"] = endpoint
        kwargs["aws_access_key_id"] = "local"
        kwargs["aws_secret_access_key"] = "local"
    return kwargs


def get_table():
    table_name = os.environ.get("DYNAMODB_TABLE", "extraction_results")
    dynamodb = boto3.resource("dynamodb", **_client_kwargs())
    return dynamodb.Table(table_name)


def create_table_if_not_exists():
    """Create the table if it doesn't exist. Safe to call repeatedly."""
    table_name = os.environ.get("DYNAMODB_TABLE", "extraction_results")
    dynamodb = boto3.resource("dynamodb", **_client_kwargs())
    existing = [t.name for t in dynamodb.tables.all()]

    if table_name in existing:
        return

    dynamodb.create_table(
        TableName=table_name,
        KeySchema=[
            {"AttributeName": "url", "KeyType": "HASH"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "url", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    print(f"Created table: {table_name}")


def save_result(result):
    """Write one extraction result to DynamoDB."""
    table = get_table()
    item = _to_item(result)
    table.put_item(Item=item)
    return item


def _to_item(result):
    """Convert an extraction result dict to a DynamoDB item.
    DynamoDB doesn't allow None values, so we use empty strings/0."""
    return {
        "url": result["url"],
        "extracted_at": datetime.now(timezone.utc).isoformat(),
        "title": result.get("title") or "",
        "meta_description": result.get("meta_description") or "",
        "topics": result.get("topics") or [],
        "body_text": result.get("body_text") or "",
        "status_code": result.get("status_code") or 0,
        "error": result.get("error") or "",
    }


def save_results_batch(results):
    """Batch write using DynamoDB's batch_writer (flushes in groups of 25)."""
    table = get_table()
    items = [_to_item(r) for r in results]
    with table.batch_writer(overwrite_by_pkeys=["url"]) as batch:
        for item in items:
            batch.put_item(Item=item)
    return items


def get_result(url):
    """Look up a single result by URL."""
    table = get_table()
    resp = table.get_item(Key={"url": url})
    return resp.get("Item")


def get_all_results():
    """Return all results. Follows pagination. Fine for local testing,
    don't do a full table scan at scale."""
    table = get_table()
    items = []
    resp = table.scan()
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp:
        resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
        items.extend(resp.get("Items", []))
    return items
