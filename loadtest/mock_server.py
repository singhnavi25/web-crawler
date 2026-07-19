"""
loadtest/mock_server.py - deterministic HTTP stand-in for load testing

A tiny local HTTP server whose behavior is fully controlled, so retry,
429, and dead-letter behavior can be exercised without depending on (or
hammering) any real website.

Routes:
    /ok/<n>             always 200, tiny page
    /flaky/<n>          429 (with Retry-After) twice, then 200
    /transient500/<n>   500 twice, then 200
    /alwaysfail/<n>     500 every time, forever -- never recovers

Run it with:
    python3 loadtest/mock_server.py
"""

import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

attempts = {}
lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        path = self.path

        if re.match(r"^/ok/\d+$", path):
            self._send(200, f"<html><head><title>Page {path}</title></head><body>hello</body></html>")
            return

        if re.match(r"^/flaky/\d+$", path):
            with lock:
                attempts[path] = attempts.get(path, 0) + 1
                n = attempts[path]
            if n <= 2:
                self.send_response(429)
                self.send_header("Retry-After", "1")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self._send(200, f"<html><head><title>Recovered {path}</title></head><body>ok after {n}</body></html>")
            return

        if re.match(r"^/transient500/\d+$", path):
            with lock:
                attempts[path] = attempts.get(path, 0) + 1
                n = attempts[path]
            if n <= 2:
                self._send(500, "temporarily unavailable", status_text=True)
                return
            self._send(200, f"<html><head><title>Recovered {path}</title></head><body>ok after {n}</body></html>")
            return

        if re.match(r"^/alwaysfail/\d+$", path):
            self._send(500, "server error", status_text=True)
            return

        self._send(404, "unknown route")

    def _send(self, code, body, status_text=False):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/html" if not status_text else "text/plain")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8899), Handler)
    print("mock server on :8899")
    server.serve_forever()
