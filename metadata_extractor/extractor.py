"""
extractor.py

Takes a URL, fetches the page, and pulls out metadata:
title, meta description, body text, topics/keywords.

Can be used as a module or run directly from the command line.
"""

import re
import sys
import json
import random
import asyncio
import argparse
from collections import Counter

import httpx
import requests
from bs4 import BeautifulSoup


# Basic stop words for topic extraction. Not exhaustive, but covers
# the most common English words well enough for keyword scoring.
STOP_WORDS = {
    "a", "an", "the", "and", "or", "but", "in", "on", "at", "to", "for",
    "of", "with", "by", "from", "is", "it", "as", "was", "are", "be",
    "has", "had", "have", "this", "that", "these", "those", "not", "no",
    "will", "can", "do", "if", "we", "you", "he", "she", "they", "its",
    "my", "your", "our", "his", "her", "their", "all", "any", "each",
    "how", "who", "what", "when", "where", "why", "which", "been", "being",
    "would", "could", "should", "about", "into", "more", "some", "than",
    "then", "also", "just", "so", "up", "out", "new", "one", "two",
    "get", "like", "make", "know", "see", "us", "may", "most", "other",
    "over", "such", "only", "very", "much", "own", "same", "after",
    "before", "between", "through", "because", "while", "here", "there",
}

# Fake a browser UA so Amazon/etc don't block us with captchas
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
}

# Cap body text so responses don't get huge
BODY_TEXT_LIMIT = 5000


def extract(url):
    """Fetch a URL and return a dict of its metadata. Never raises."""
    result = {
        "url": url,
        "title": None,
        "meta_description": None,
        "topics": [],
        "body_text": None,
        "status_code": None,
        "error": None,
    }

    try:
        resp = requests.get(url, headers=HEADERS, timeout=10, allow_redirects=True)
        result["status_code"] = resp.status_code
    except requests.RequestException as e:
        result["error"] = f"Request failed: {e}"
        return result

    if not _is_success(resp.status_code):
        result["error"] = f"HTTP {resp.status_code}"
        return result

    result.update(_parse_html(resp.text))
    return result


def _is_success(status_code):
    """2xx = success, not just 200."""
    return 200 <= status_code < 300


def _parse_html(html):
    """Parse HTML and return title/description/body/topics as a dict.
    Kept as a standalone function so it can be passed to an executor
    (ProcessPoolExecutor needs picklable functions)."""
    soup = BeautifulSoup(html, "html.parser")
    title = _get_title(soup)
    meta_description = _get_meta_description(soup)
    body_text = _get_body_text(soup)
    topics = _get_topics(soup, {
        "title": title,
        "meta_description": meta_description,
        "body_text": body_text,
    })
    return {
        "title": title,
        "meta_description": meta_description,
        "body_text": body_text,
        "topics": topics,
    }


async def extract_async(client, url, max_retries=5, base_backoff=1.0, executor=None):
    """Async version of extract() for batch processing.

    Uses a shared httpx.AsyncClient for connection pooling. Retries on
    429/5xx/connection errors with backoff. Honors Retry-After header
    when present. 4xx (other than 429) is not retried -- those won't
    fix themselves. Parsing is offloaded to `executor` so it doesn't
    block the event loop.
    """
    result = {
        "url": url,
        "title": None,
        "meta_description": None,
        "topics": [],
        "body_text": None,
        "status_code": None,
        "error": None,
    }

    attempt = 0
    while True:
        try:
            resp = await client.get(url, headers=HEADERS, timeout=10, follow_redirects=True)
        except httpx.RequestError as e:
            attempt += 1
            if attempt > max_retries:
                result["error"] = f"Request failed after {max_retries} retries: {e}"
                return result
            await asyncio.sleep(_retry_delay(None, attempt, base_backoff))
            continue

        if resp.status_code == 429 or resp.status_code >= 500:
            attempt += 1
            if attempt > max_retries:
                result["status_code"] = resp.status_code
                result["error"] = f"HTTP {resp.status_code}: gave up after {max_retries} retries"
                return result

            delay = _retry_delay(resp.headers.get("Retry-After"), attempt, base_backoff)
            await asyncio.sleep(delay)
            continue

        result["status_code"] = resp.status_code
        if not _is_success(resp.status_code):
            result["error"] = f"HTTP {resp.status_code}"
            return result

        loop = asyncio.get_running_loop()
        parsed = await loop.run_in_executor(executor, _parse_html, resp.text)
        result.update(parsed)
        return result


def _retry_delay(retry_after_header, attempt, base_backoff):
    """Calculate wait time before next retry. Uses server's Retry-After
    if available, otherwise exponential backoff with jitter."""
    if retry_after_header:
        try:
            return float(retry_after_header)
        except ValueError:
            pass  # could be an HTTP-date, ignoring for now
    delay = base_backoff * (2 ** (attempt - 1))
    return delay + random.uniform(0, delay * 0.25)


def _get_title(soup):
    if soup.title and soup.title.string:
        return soup.title.string.strip()
    return None


def _get_meta_description(soup):
    """Case-insensitive lookup for <meta name="description">."""
    tag = soup.find("meta", attrs={"name": re.compile(r"^description$", re.I)})
    if tag and tag.get("content"):
        return tag["content"].strip()
    return None


def _get_body_text(soup):
    """Get visible text from the page body, with scripts/styles removed."""
    body = soup.find("body")
    if not body:
        return ""

    for tag in body.find_all(["script", "style", "noscript", "iframe"]):
        tag.decompose()

    text = body.get_text(separator=" ")
    text = re.sub(r"\s+", " ", text).strip()

    if len(text) > BODY_TEXT_LIMIT:
        text = text[:BODY_TEXT_LIMIT] + "..."

    return text


def _get_topics(soup, result):
    """Extract topic keywords. Uses <meta name="keywords"> if the page has it,
    otherwise falls back to word frequency over title + description + body.
    Title and description are weighted more heavily. Simple but good enough."""

    # check for meta keywords first
    kw_tag = soup.find("meta", attrs={"name": re.compile(r"^keywords$", re.I)})
    if kw_tag and kw_tag.get("content"):
        keywords = [k.strip() for k in kw_tag["content"].split(",") if k.strip()]
        if keywords:
            return keywords[:10]

    # fall back to word frequency
    chunks = []
    if result.get("title"):
        chunks.append(result["title"] * 3)       # title words count 3x
    if result.get("meta_description"):
        chunks.append(result["meta_description"] * 2)  # description 2x
    if result.get("body_text"):
        chunks.append(result["body_text"])

    combined = " ".join(chunks).lower()
    words = re.findall(r"[a-z]{4,}", combined)
    words = [w for w in words if w not in STOP_WORDS]

    if not words:
        return []

    return [word for word, _ in Counter(words).most_common(5)]


# --- CLI ---

def _load_urls_from_file(filepath):
    """Read URLs from a text file. Skips blank lines and #comments."""
    urls = []
    with open(filepath, "r") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#"):
                urls.append(line)
    return urls


def main():
    parser = argparse.ArgumentParser(description="Extract metadata from URLs.")
    parser.add_argument("urls", nargs="*", help="URLs to extract")
    parser.add_argument("--file", "-f", help="Text file with one URL per line")
    parser.add_argument("--output", "-o", default="results.json",
                        help="Output JSON file (default: results.json)")
    args = parser.parse_args()

    urls = list(args.urls)
    if args.file:
        urls.extend(_load_urls_from_file(args.file))

    if not urls:
        print("No URLs provided. Pass them as arguments or use --file urls.txt")
        sys.exit(1)

    all_results = []
    for url in urls:
        print(f"\n{'=' * 70}")
        print(f"  {url}")
        print(f"{'=' * 70}")
        data = extract(url)
        all_results.append(data)
        print(json.dumps(data, indent=2, ensure_ascii=False))

    with open(args.output, "w") as f:
        json.dump(all_results, f, indent=2, ensure_ascii=False)
    print(f"\nResults saved to {args.output}")


if __name__ == "__main__":
    main()
