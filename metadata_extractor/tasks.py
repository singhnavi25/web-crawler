"""
tasks.py

Celery task definitions. URLs get queued in Redis, workers pick
them up and run the extractor, results go to DynamoDB.

Start a worker:
    celery -A metadata_extractor.tasks worker --loglevel=info
"""

import os
from celery import Celery

from metadata_extractor import extractor
from metadata_extractor import db


REDIS_URL = os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/0")

app = Celery("metadata_extractor", broker=REDIS_URL, backend=REDIS_URL)

app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    task_track_started=True,
)


@app.task(bind=True, name="extract_url")
def extract_url(self, url):
    """Fetch a URL, extract metadata, save to DynamoDB."""
    print(f"extracting: {url}")

    result = extractor.extract(url)
    db.save_result(result)

    print(f"done: {url} (status={result.get('status_code')})")
    return result
