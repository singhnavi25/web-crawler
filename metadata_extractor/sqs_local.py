"""
sqs_local.py

Redis-backed fake SQS for local development. Implements the parts
of SQS we actually use: send/receive messages, visibility timeout,
receive count tracking, and redrive to a dead-letter queue after
N failed receives.

Redis layout per queue name `q`:
  q:{q}          -- list of visible message ids
  q:{q}:msgs     -- hash: message_id -> json {body, receive_count}
  q:{q}:inflight -- sorted set: message_id -> visibility deadline (unix ts)
"""

import os
import json
import time
import uuid

import redis


REDIS_URL = os.environ.get("CELERY_BROKER_URL") or os.environ.get(
    "REDIS_URL", "redis://localhost:6379/0"
)

_redis_client = None


def _client():
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.from_url(REDIS_URL, decode_responses=True)
    return _redis_client


class LocalQueue:
    """Single queue backed by Redis, with optional DLQ redrive."""

    def __init__(self, name, max_receive_count=3, dlq=None, redis_client=None):
        self.name = name
        self.max_receive_count = max_receive_count
        self.dlq = dlq
        self.r = redis_client or _client()

    @property
    def _visible_key(self):
        return f"q:{self.name}"

    @property
    def _msgs_key(self):
        return f"q:{self.name}:msgs"

    @property
    def _inflight_key(self):
        return f"q:{self.name}:inflight"

    # -- send --

    def send_message(self, body):
        message_id = str(uuid.uuid4())
        payload = json.dumps({"body": body, "receive_count": 0})
        pipe = self.r.pipeline()
        pipe.hset(self._msgs_key, message_id, payload)
        pipe.lpush(self._visible_key, message_id)
        pipe.execute()
        return message_id

    def send_message_batch(self, bodies, chunk_size=2000):
        """Batch send. Chunked so we don't buffer too many commands
        in a single pipeline for very large submits."""
        message_ids = []
        bodies = list(bodies)
        for start in range(0, len(bodies), chunk_size):
            chunk = bodies[start:start + chunk_size]
            pipe = self.r.pipeline(transaction=False)
            chunk_ids = []
            for body in chunk:
                message_id = str(uuid.uuid4())
                payload = json.dumps({"body": body, "receive_count": 0})
                pipe.hset(self._msgs_key, message_id, payload)
                pipe.lpush(self._visible_key, message_id)
                chunk_ids.append(message_id)
            pipe.execute()
            message_ids.extend(chunk_ids)
        return message_ids

    # -- receive --

    def _reclaim_expired(self):
        """Move expired inflight messages back to visible, or to DLQ
        if they've hit max_receive_count."""
        now = time.time()
        expired = self.r.zrangebyscore(self._inflight_key, "-inf", now)
        for message_id in expired:
            raw = self.r.hget(self._msgs_key, message_id)
            self.r.zrem(self._inflight_key, message_id)
            if raw is None:
                continue

            record = json.loads(raw)
            if record["receive_count"] >= self.max_receive_count:
                self._dead_letter(message_id, record)
                continue

            self.r.hset(self._msgs_key, message_id, json.dumps(record))
            self.r.lpush(self._visible_key, message_id)

    def _dead_letter(self, message_id, record):
        self.r.hdel(self._msgs_key, message_id)
        if self.dlq is not None:
            self.dlq.send_message_with_context(
                record["body"],
                original_message_id=message_id,
                receive_count=record["receive_count"],
            )

    def send_message_with_context(self, body, original_message_id, receive_count):
        """Used by redrive path so DLQ retains failure context."""
        message_id = str(uuid.uuid4())
        payload = json.dumps({
            "body": body,
            "receive_count": 0,
            "dead_lettered_from": original_message_id,
            "failed_after_receives": receive_count,
        })
        pipe = self.r.pipeline()
        pipe.hset(self._msgs_key, message_id, payload)
        pipe.lpush(self._visible_key, message_id)
        pipe.execute()
        return message_id

    def receive_messages(self, max_messages=10, visibility_timeout=60):
        """Pop up to max_messages, mark them inflight. Returns records
        shaped like SQS event Records for compatibility with the Lambda handler."""
        self._reclaim_expired()

        popped = []
        for _ in range(max_messages):
            message_id = self.r.rpop(self._visible_key)
            if message_id is None:
                break
            popped.append(message_id)
        if not popped:
            return []

        deadline = time.time() + visibility_timeout
        records = []
        pipe = self.r.pipeline()
        for message_id in popped:
            raw = self.r.hget(self._msgs_key, message_id)
            if raw is None:
                continue
            record = json.loads(raw)
            record["receive_count"] += 1
            pipe.hset(self._msgs_key, message_id, json.dumps(record))
            pipe.zadd(self._inflight_key, {message_id: deadline})
            records.append({
                "messageId": message_id,
                "receiptHandle": message_id,
                "body": record["body"],
                "attributes": {
                    "ApproximateReceiveCount": str(record["receive_count"]),
                },
            })
        pipe.execute()
        return records

    def delete_message(self, receipt_handle):
        """Acknowledge processing -- removes the message permanently."""
        pipe = self.r.pipeline()
        pipe.zrem(self._inflight_key, receipt_handle)
        pipe.hdel(self._msgs_key, receipt_handle)
        pipe.execute()

    # -- stats --

    def visible_count(self):
        return self.r.llen(self._visible_key)

    def inflight_count(self):
        return self.r.zcard(self._inflight_key)

    def purge(self):
        self.r.delete(self._visible_key, self._msgs_key, self._inflight_key)


def get_main_queue():
    dlq = LocalQueue("url-extraction-dlq")
    return LocalQueue("url-extraction-queue", max_receive_count=3, dlq=dlq), dlq
