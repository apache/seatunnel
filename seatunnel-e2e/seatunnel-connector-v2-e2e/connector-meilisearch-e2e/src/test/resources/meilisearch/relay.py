#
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

"""Delay one response after the real Meilisearch server has accepted a document."""
import http.client
import json
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# One writer per index. Only the handler delaying a response overlaps with its retry.
indices = {}
tasks = {}
marker = "meili-response-only-marker"


def request(method, path, body=None, key=None):
    connection = http.client.HTTPConnection("meili", 7700, timeout=5)
    try:
        headers = {"Content-Type": "application/json"}
        if key:
            headers["Authorization"] = key
        connection.request(method, path, body, headers)
        response = connection.getresponse()
        return response.status, json.loads(response.read())
    finally:
        connection.close()


def revision(index, key):
    status, doc = request("GET", f"/indexes/{index}/documents/sku", key=key)
    assert status == 200
    return doc["rev"]


class Relay(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def reply(self, status, data):
        body = json.dumps(data).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass  # The writer timed out while the fixture held its response.

    def do_POST(self):
        match = re.fullmatch(r"/indexes/(\w+)/documents\?primaryKey=id", self.path)
        if not match:
            return self.send_error(404)
        index = match[1]
        state = indices.setdefault(index, {"posts": [], "seen": [], "marked": False})
        key = self.headers.get("Authorization")
        payload = self.rfile.read(int(self.headers["Content-Length"]))
        if index == "competing" and len(state["posts"]) == 4:
            status, task = request("POST", self.path, b'[{"id":"sku","rev":9}]', key)
            assert status == 202
            until = time.monotonic() + 5
            while time.monotonic() < until:
                if request("GET", "/tasks/" + str(task["taskUid"]), key=key)[1]["status"] == "succeeded":
                    break
                time.sleep(.025)
            state["independent"] = revision(index, key)
            assert state["independent"] == 9
        status, task = request("POST", self.path, payload, key)
        if status == 202:
            uid = task["taskUid"]
            tasks[uid] = index
            state["posts"].append([uid, json.loads(payload)[0]["rev"]])
            if len(state["posts"]) == 1 and index == "ordered":
                # Slow first submission must not move the failure into the first checkpoint.
                time.sleep(2)
            if len(state["posts"]) == 4 and index in ("ordered", "competing", "lost"):
                state["fault"] = uid
                if index == "lost":
                    time.sleep(15)
        self.reply(status, task)

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"ok": True})
        if self.path.startswith("/observations/"):
            return self.reply(200, indices.get(self.path.split("/")[-1], {}))
        match = re.fullmatch(r"/tasks/(\d+)", self.path)
        if not match:
            return self.send_error(404)
        uid = int(match[1])
        index = tasks[uid]
        state = indices[index]
        key = self.headers.get("Authorization")
        status, task = request("GET", self.path, key=key)
        if task.get("status") == "failed":
            task["error"]["message"] = marker
            state["marked"] = True
        if task.get("status") == "succeeded" and index in ("ordered", "competing", "lost"):
            state["seen"].append([uid, revision(index, key)])
        if index in ("ordered", "competing") and uid == state.get("fault"):
            time.sleep(15)
        self.reply(status, task)


ThreadingHTTPServer(("0.0.0.0", 7701), Relay).serve_forever()
