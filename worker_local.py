"""
worker_local.py

Simulates "SQS triggers Lambda" locally. Polls the Redis-backed
fake queue, builds SQS-shaped events, and invokes the Lambda handler
either in-process or via sam local invoke.

Usage:
    python worker_local.py --submit --file urls.txt
    python worker_local.py --poll
    python worker_local.py --poll --use-sam
    python worker_local.py --poll --once
    python worker_local.py --stats
    python worker_local.py --dlq
"""

import os
import sys
import json
import time
import argparse
import tempfile
import subprocess

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "metadata_extractor"))

from metadata_extractor.sqs_local import get_main_queue

REPO_ROOT = os.path.dirname(os.path.abspath(__file__))

DEFAULT_BATCH_SIZE = 5000
DEFAULT_VISIBILITY_TIMEOUT = 360  # needs to exceed Lambda timeout (300s)
DEFAULT_SLEEP_WHEN_EMPTY = 2

SAM_FUNCTION_NAME = "MetadataExtractorFunction"
SAM_CONTAINER_ENV = {
    "DYNAMODB_ENDPOINT": "http://dynamodb-local:8000",
    "DYNAMODB_TABLE": os.environ.get("DYNAMODB_TABLE", "extraction_results"),
    "AWS_REGION": "us-east-1",
    "MAX_CONCURRENCY": os.environ.get("MAX_CONCURRENCY", "150"),
    "MAX_FETCH_RETRIES": os.environ.get("MAX_FETCH_RETRIES", "5"),
    "PARSE_EXECUTOR": os.environ.get("PARSE_EXECUTOR", "thread"),
    "PARSE_WORKERS": os.environ.get("PARSE_WORKERS", "8"),
}
DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK", "web-crawler-net")


def _load_urls_from_file(filepath):
    urls = []
    with open(filepath, "r") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#"):
                urls.append(line)
    return urls


def cmd_submit(queue, args):
    urls = list(args.urls)
    if args.file:
        urls.extend(_load_urls_from_file(args.file))
    if not urls:
        print("No URLs provided.")
        sys.exit(1)

    ids = queue.send_message_batch(urls)
    print(f"Submitted {len(ids)} URLs to '{queue.name}'.")


def cmd_stats(queue, dlq):
    print(f"{queue.name}:  visible={queue.visible_count()}  inflight={queue.inflight_count()}")
    print(f"{dlq.name}:  visible={dlq.visible_count()}  inflight={dlq.inflight_count()}")


def cmd_dlq(dlq):
    # peek with a short visibility timeout so messages reappear quickly
    records = dlq.receive_messages(max_messages=1000, visibility_timeout=2)
    if not records:
        print("Dead-letter queue is empty.")
        return
    print(f"{len(records)} message(s) in the dead-letter queue:\n")
    for r in records:
        print(json.dumps(r, indent=2))


def _invoke_in_process(event):
    import lambda_handler
    return lambda_handler.handler(event, None)


def _invoke_via_sam(event, function_name=SAM_FUNCTION_NAME, docker_network=DOCKER_NETWORK):
    """Write event + env vars to temp files and call sam local invoke."""
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", delete=False
    ) as event_file, tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", delete=False
    ) as env_file:
        json.dump(event, event_file)
        event_file.flush()
        json.dump({function_name: SAM_CONTAINER_ENV}, env_file)
        env_file.flush()

    try:
        cmd = [
            "sam", "local", "invoke", function_name,
            "--event", event_file.name,
            "--env-vars", env_file.name,
            "--docker-network", docker_network,
        ]
        proc = subprocess.run(
            cmd, cwd=REPO_ROOT, capture_output=True, text=True, timeout=300
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"sam local invoke exited {proc.returncode}\n{proc.stderr}"
            )
        return _parse_sam_stdout(proc.stdout)
    finally:
        os.unlink(event_file.name)
        os.unlink(env_file.name)


def _parse_sam_stdout(stdout):
    """Extract the JSON response from sam local invoke stdout.
    SAM writes logs to stderr and the return value to stdout."""
    marker = stdout.rfind('{"batchItemFailures"')
    if marker == -1:
        marker = stdout.rfind("{")
    if marker == -1:
        raise ValueError(f"No JSON found in sam output:\n{stdout}")

    depth = 0
    for i in range(marker, len(stdout)):
        if stdout[i] == "{":
            depth += 1
        elif stdout[i] == "}":
            depth -= 1
            if depth == 0:
                return json.loads(stdout[marker:i + 1])
    raise ValueError(f"Unterminated JSON in sam output:\n{stdout}")


def cmd_poll(queue, args):
    invoke = _invoke_via_sam if args.use_sam else _invoke_in_process
    mode = "sam" if args.use_sam else "in-process"
    print(f"Polling '{queue.name}' (batch={args.batch_size}, mode={mode})...")

    while True:
        records = queue.receive_messages(
            max_messages=args.batch_size,
            visibility_timeout=args.visibility_timeout,
        )
        if not records:
            if args.once:
                print("Queue empty.")
                return
            time.sleep(DEFAULT_SLEEP_WHEN_EMPTY)
            continue

        started = time.time()
        response = invoke({"Records": records})
        elapsed = time.time() - started

        failed_ids = {f["itemIdentifier"] for f in response.get("batchItemFailures", [])}
        succeeded = [r for r in records if r["messageId"] not in failed_ids]
        for r in succeeded:
            queue.delete_message(r["receiptHandle"])

        print(
            f"batch={len(records)} time={elapsed:.1f}s "
            f"ok={len(succeeded)} failed={len(failed_ids)}"
        )

        if args.once:
            return


def main():
    parser = argparse.ArgumentParser(
        description="Local SQS+Lambda simulator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("urls", nargs="*", help="URLs to submit (with --submit)")
    parser.add_argument("--submit", action="store_true", help="Push URLs into the queue")
    parser.add_argument("--file", "-f", help="Text file with URLs (with --submit)")
    parser.add_argument("--poll", action="store_true", help="Drain the queue")
    parser.add_argument("--once", action="store_true", help="Process one batch and exit")
    parser.add_argument("--use-sam", action="store_true", help="Invoke via sam local invoke")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--visibility-timeout", type=int, default=DEFAULT_VISIBILITY_TIMEOUT)
    parser.add_argument("--dlq", action="store_true", help="Show dead-letter queue contents")
    parser.add_argument("--stats", action="store_true", help="Show queue depths")
    parser.add_argument("--purge", action="store_true", help="Empty both queues")
    args = parser.parse_args()

    queue, dlq = get_main_queue()

    if args.purge:
        queue.purge()
        dlq.purge()
        print("Purged both queues.")
        return
    if args.stats:
        cmd_stats(queue, dlq)
        return
    if args.dlq:
        cmd_dlq(dlq)
        return
    if args.submit:
        cmd_submit(queue, args)
        return
    if args.poll:
        cmd_poll(queue, args)
        return

    parser.print_help()


if __name__ == "__main__":
    main()
