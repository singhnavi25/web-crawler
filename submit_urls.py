"""
submit_urls.py

Push URLs into the Celery queue, or check what's in DynamoDB.

Usage:
    python submit_urls.py --file urls.txt
    python submit_urls.py https://example.com https://google.com
    python submit_urls.py --results
"""

import sys
import json
import argparse

from metadata_extractor import db
from metadata_extractor.tasks import extract_url


def load_urls_from_file(filepath):
    urls = []
    with open(filepath, "r") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#"):
                urls.append(line)
    return urls


def main():
    parser = argparse.ArgumentParser(description="Submit URLs or view results.")
    parser.add_argument("urls", nargs="*", help="URLs to submit")
    parser.add_argument("--file", "-f", help="Text file with one URL per line")
    parser.add_argument("--results", action="store_true",
                        help="Show stored results from DynamoDB")
    args = parser.parse_args()

    if args.results:
        results = db.get_all_results()
        if not results:
            print("No results in DynamoDB yet.")
        else:
            print(f"Found {len(results)} results:\n")
            for r in results:
                print(json.dumps(r, indent=2, default=str))
                print()
        return

    urls = list(args.urls)
    if args.file:
        urls.extend(load_urls_from_file(args.file))

    if not urls:
        print("No URLs provided. Use --file urls.txt or pass URLs as arguments.")
        print("Use --results to see stored results.")
        sys.exit(1)

    db.create_table_if_not_exists()

    print(f"Submitting {len(urls)} URLs to the queue...\n")
    for url in urls:
        extract_url.delay(url)
        print(f"  queued: {url}")

    print(f"\nDone. {len(urls)} tasks submitted.")
    print("Run 'python submit_urls.py --results' to check results.")


if __name__ == "__main__":
    main()
