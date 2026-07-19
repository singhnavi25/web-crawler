"""
loadtest/drain_100k.py - drain the queue in batches of 5,000 until empty

Calls the real lambda_handler.handler() in-process, batch by batch,
exactly like an SQS-triggered Lambda invocation would. Prints one line
per batch: how many succeeded, how many failed, running totals, and
elapsed time.

Run it with:
    python3 loadtest/drain_100k.py
"""

import os
import sys
import time

os.environ.setdefault("MAX_CONCURRENCY", "300")
os.environ.setdefault("MAX_FETCH_RETRIES", "5")
os.environ.setdefault("PARSE_EXECUTOR", "thread")
os.environ.setdefault("PARSE_WORKERS", "8")

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)
sys.path.insert(0, os.path.join(REPO_ROOT, "metadata_extractor"))

from metadata_extractor.sqs_local import get_main_queue
import lambda_handler

BATCH_SIZE = 5000
VISIBILITY_TIMEOUT = 20


def main():
    queue, dlq = get_main_queue()

    start = time.time()
    total_ok = 0
    cycle = 0

    while True:
        cycle += 1
        records = queue.receive_messages(max_messages=BATCH_SIZE, visibility_timeout=VISIBILITY_TIMEOUT)
        visible = queue.visible_count()
        inflight = queue.inflight_count()
        dlq_count = dlq.visible_count() + dlq.inflight_count()

        if not records:
            if visible == 0 and inflight == 0:
                print(f"[cycle {cycle}] queue drained. elapsed={time.time() - start:.1f}s dlq={dlq_count}")
                break
            print(f"[cycle {cycle}] nothing visible, {inflight} in-flight, waiting...")
            time.sleep(VISIBILITY_TIMEOUT + 2)
            continue

        t0 = time.time()
        response = lambda_handler.handler({"Records": records}, None)
        elapsed = time.time() - t0

        failed_ids = {f["itemIdentifier"] for f in response.get("batchItemFailures", [])}
        succeeded = [r for r in records if r["messageId"] not in failed_ids]
        for r in succeeded:
            queue.delete_message(r["receiptHandle"])

        total_ok += len(succeeded)
        print(
            f"[cycle {cycle}] batch={len(records)} ok={len(succeeded)} "
            f"failed={len(failed_ids)} in {elapsed:.1f}s | "
            f"queue visible={queue.visible_count()} inflight={queue.inflight_count()} "
            f"dlq={dlq.visible_count()}  (total_ok so far={total_ok}, "
            f"running={time.time() - start:.1f}s)"
        )

    print(f"\nDONE in {time.time() - start:.1f}s -- total_ok={total_ok} dlq={dlq.visible_count()}")


if __name__ == "__main__":
    main()
