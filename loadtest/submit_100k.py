"""
loadtest/submit_100k.py - push a 100,000-URL mix into the local queue

Mix: 95,000 normal pages, 3,000 rate-limited (429), 1,500 transient-500,
and 500 built to always fail. Points at mock_server.py on :8899, so
start that first.

Run it with:
    python3 loadtest/submit_100k.py
"""

import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

from metadata_extractor.sqs_local import get_main_queue

BASE = "http://localhost:8899"


def main():
    queue, dlq = get_main_queue()
    urls = []
    urls += [f"{BASE}/ok/{i}" for i in range(95000)]
    urls += [f"{BASE}/flaky/{i}" for i in range(3000)]
    urls += [f"{BASE}/transient500/{i}" for i in range(1500)]
    urls += [f"{BASE}/alwaysfail/{i}" for i in range(500)]

    ids = queue.send_message_batch(urls)
    print(f"submitted {len(ids)} urls "
          f"(95000 ok, 3000 rate-limited, 1500 transient-500, 500 always-fail)")


if __name__ == "__main__":
    main()
