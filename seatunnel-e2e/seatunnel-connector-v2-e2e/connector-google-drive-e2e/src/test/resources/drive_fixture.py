# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Offline OAuth + Drive v3 fixture for the Google Drive source E2E test."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

LOCK = threading.Lock()
STATS = {"token": 0, "metadata": 0, "list": 0, "content": 0, "download": 0, "export": 0}

ROOT_FOLDER = {
    "id": "root-folder",
    "name": "Root",
    "mimeType": "application/vnd.google-apps.folder",
    "trashed": False,
    "driveId": None,
}

# Exercise the configured byte limit through the engine and Assert sink.
PDF_BYTES = b"%PDF-1.4\n".ljust(1_000_000, b"x")
PDF = {
    "id": "file-pdf",
    "name": "Manual.pdf",
    "mimeType": "application/pdf",
    "modifiedTime": "2024-01-02T03:04:05.000Z",
    "size": str(len(PDF_BYTES)),
    "capabilities": {"canDownload": True},
}
SUBFOLDER = {
    "id": "sub-folder",
    "name": "Archive",
    "mimeType": "application/vnd.google-apps.folder",
    "modifiedTime": "2024-01-01T00:00:00.000Z",
    "capabilities": {"canDownload": False},
}
SHORTCUT = {
    "id": "shortcut-1",
    "name": "Outside link",
    "mimeType": "application/vnd.google-apps.shortcut",
    "modifiedTime": "2024-01-01T00:00:00.000Z",
    "capabilities": {"canDownload": False},
}
GOOGLE_DOC = {
    "id": "file-doc",
    "name": "Manual.pdf",
    "mimeType": "application/vnd.google-apps.document",
    "modifiedTime": "2024-01-03T03:04:05.000Z",
    "capabilities": {"canDownload": True},
}
EXPORTED_BYTES = b"%PDF-1.4\nfixture exported google doc\n"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, status, body, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _json(self, status, payload):
        self._send(status, json.dumps(payload).encode("utf-8"), "application/json")

    def do_POST(self):
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0"))
        if length:
            self.rfile.read(length)
        if parsed.path == "/token":
            with LOCK:
                STATS["token"] += 1
            self._json(
                200,
                {"access_token": "fixture-drive-token", "token_type": "Bearer", "expires_in": 3600},
            )
            return
        if parsed.path == "/_reset":
            with LOCK:
                for key in STATS:
                    STATS[key] = 0
            self._json(200, {"reset": True})
            return
        self._json(404, {"error": {"code": 404, "message": "not found"}})

    def do_GET(self):
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)
        if parsed.path == "/_health":
            self._send(200, b"ok", "text/plain")
            return
        if parsed.path == "/_stats":
            with LOCK:
                snapshot = dict(STATS)
            self._json(200, snapshot)
            return
        auth = self.headers.get("Authorization")
        if auth != "Bearer fixture-drive-token":
            self._json(401, {"error": {"code": 401, "message": "invalid credentials"}})
            return
        if parsed.path == "/drive/v3/files/root-folder":
            with LOCK:
                STATS["metadata"] += 1
            self._json(200, ROOT_FOLDER)
            return
        if parsed.path == "/drive/v3/files":
            with LOCK:
                STATS["list"] += 1
            q = query.get("q", [""])[0]
            page_token = query.get("pageToken", [None])[0]
            if q == "'root-folder' in parents and trashed = false":
                if page_token is None:
                    self._json(
                        200,
                        {"files": [PDF, SUBFOLDER], "nextPageToken": "root-p2"},
                    )
                elif page_token == "root-p2":
                    # Empty page that still carries a continuation token.
                    self._json(200, {"files": [], "nextPageToken": "root-p3"})
                elif page_token == "root-p3":
                    self._json(200, {"files": [SHORTCUT]})
                else:
                    self._json(400, {"error": {"code": 400, "message": "invalid page token"}})
                return
            if q == "'sub-folder' in parents and trashed = false":
                self._json(200, {"files": [GOOGLE_DOC]})
                return
            self._json(400, {"error": {"code": 400, "message": "invalid query"}})
            return
        if parsed.path == "/drive/v3/files/file-pdf" and query.get("alt") == ["media"]:
            with LOCK:
                STATS["content"] += 1
                STATS["download"] += 1
            self._send(200, PDF_BYTES, "application/pdf")
            return
        if parsed.path == "/drive/v3/files/file-doc/export":
            with LOCK:
                STATS["content"] += 1
                STATS["export"] += 1
            self._send(200, EXPORTED_BYTES, "application/pdf")
            return
        self._json(404, {"error": {"code": 404, "message": "not found"}})


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
