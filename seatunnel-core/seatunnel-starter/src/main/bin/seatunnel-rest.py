#!/usr/bin/env python3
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

"""Submit standalone HOCON jobs to a running Zeta cluster without a JVM."""

import argparse
from base64 import b64encode
import http.client
import json
import os
from pathlib import Path
import re
import signal
import sys
import time
from urllib.parse import urlencode, urlsplit


STATUS_UNAVAILABLE_TIMEOUT_SECONDS = 300
STATUS_ONLY_UNSUPPORTED = (400, 404, 405, 501)


class HttpError(Exception):
    def __init__(self, status):
        self.status = status
        super().__init__(f"HTTP {status}")


class SubmitArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        raise ValueError(message)


class Terminated(KeyboardInterrupt):
    pass


class RestClient:
    def __init__(self, endpoint):
        url = urlsplit(endpoint)
        if (
            url.scheme not in ("http", "https")
            or not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "SEATUNNEL_REST_URL must be an HTTP(S) URL without credentials, a query, or a fragment"
            )
        self.prefix = url.path.rstrip("/")
        self.headers = {"Accept": "application/json"}
        username = os.getenv("SEATUNNEL_REST_USERNAME")
        password = os.getenv("SEATUNNEL_REST_PASSWORD")
        if username is not None or password is not None:
            if not username or password is None or url.scheme != "https":
                raise ValueError("REST Basic authentication requires both credentials and an HTTPS endpoint")
            token = b64encode(f"{username}:{password}".encode()).decode("ascii")
            self.headers["Authorization"] = f"Basic {token}"
        connection = (
            http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
        )
        self.connection = connection(url.hostname, url.port, timeout=10)

    def close(self):
        self.connection.close()

    def request(self, method, path, body=None, content_type=None):
        headers = self.headers.copy()
        if content_type:
            headers["Content-Type"] = content_type
        try:
            self.connection.request(method, self.prefix + path, body=body, headers=headers)
            with self.connection.getresponse() as response:
                data = response.read()
                if not 200 <= response.status < 300:
                    raise HttpError(response.status)
        except (OSError, http.client.HTTPException):
            self.close()
            raise
        result = json.loads(data)
        if not isinstance(result, dict):
            raise ValueError("expected a JSON object from Zeta")
        return result


def job_id(value):
    value = str(value)
    if not re.fullmatch(r"[0-9]{1,19}", value) or not 0 < int(value) <= 2**63 - 1:
        raise ValueError("expected a positive 64-bit job ID")
    return value


def parse_submission(argv):
    # Refuse unknown flags before argparse can interpret e.g. -cj as -c with a value of j.
    supported_flags = {
        "-c", "--config", "-n", "--name", "-m", "--master",
        "-e", "--deploy-mode", "--async", "--set-job-id",
    }
    if any(arg.startswith("-") and arg not in supported_flags for arg in argv):
        return None
    parser = SubmitArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("-c", "--config", type=Path)
    parser.add_argument("-n", "--name")
    parser.add_argument("-m", "--master", "-e", "--deploy-mode", dest="master", default="cluster")
    parser.add_argument("--async", dest="run_async", action="store_true")
    parser.add_argument("--set-job-id")
    try:
        options, remaining = parser.parse_known_args(argv)
        if remaining or options.master != "cluster" or options.config is None:
            return None
        if options.set_job_id is not None:
            options.set_job_id = job_id(options.set_job_id)
    except (argparse.ArgumentError, ValueError):
        return None
    if options.config.suffix.lower() not in (".conf", ".hocon", ".template"):
        return None
    config = options.config.read_bytes()
    # The REST server cannot resolve client-side includes, environment, or overrides.
    if b"${" in config or re.search(rb"\binclude\b", config):
        return None
    return options, config


def supports_status_only(client):
    """Probe the status-only response using ID zero, outside the launcher's job ID range."""
    try:
        info = client.request("GET", "/job-info/0?statusOnly=true")
    except HttpError as exc:
        if exc.status in STATUS_ONLY_UNSUPPORTED:
            return False
        raise
    # Older Jetty servers can ignore the query and return only the ID and found flag.
    return (
        info.get("jobId") == "0"
        and info.get("found") is False
        and info.get("jobStatus") == "UNKNOWABLE"
    )


def wait_for_result(client, submitted_id):
    """Bound continuous loss of status without imposing a deadline on a running job."""
    delay = 0.25
    unavailable_since = None
    while True:
        try:
            info = client.request("GET", f"/job-info/{submitted_id}?statusOnly=true")
        except HttpError as exc:
            # A reconnect can reach an older member during a rolling upgrade.
            if exc.status not in STATUS_ONLY_UNSUPPORTED and exc.status not in (408, 429, 500, 502, 503, 504):
                raise
            info = None
        except (OSError, http.client.HTTPException):
            info = None
        status = None if info is None or info.get("found") is False else info.get("jobStatus")
        if status in (None, "", "UNKNOWABLE"):
            # The coordinator may be recovering or moving this job to history.
            now = time.monotonic()
            if unavailable_since is None:
                unavailable_since = now
                message = f"Waiting for status of job {submitted_id}."
                if info is None:
                    message = f"Cannot reach job {submitted_id}; reconnecting."
                print(message, file=sys.stderr, flush=True)
            remaining = STATUS_UNAVAILABLE_TIMEOUT_SECONDS - (now - unavailable_since)
            if remaining <= 0:
                raise ValueError(
                    f"status was unavailable for {STATUS_UNAVAILABLE_TIMEOUT_SECONDS} seconds; "
                    "check the cluster before retrying"
                )
            time.sleep(min(delay, remaining))
            delay = min(delay * 2, 5)
            continue

        if unavailable_since is not None:
            unavailable_since = None
            delay = 0.25
        if status in ("FINISHED", "FAILED", "CANCELED", "SAVEPOINT_DONE"):
            error = info.get("errorMsg")
            print(f"Job {submitted_id} ended with status {status}", file=sys.stderr, flush=True)
            if error:
                print(error, file=sys.stderr)
            return 1 if error or status == "FAILED" else 0
        time.sleep(delay)
        delay = min(delay * 2, 5)


def submit(endpoint, options, config):
    client = RestClient(endpoint)
    submitted_id = None
    submission_attempted = False
    params = {"format": "hocon"}
    if options.name and options.name != "SeaTunnel":
        params["jobName"] = options.name
    if options.set_job_id is not None:
        params["jobId"] = options.set_job_id
    try:
        if not options.run_async and not supports_status_only(client):
            print("Zeta status-only polling is unavailable; using the Java launcher.", file=sys.stderr)
            return None
        submission_attempted = True
        response = client.request(
            "POST", f"/submit-job?{urlencode(params)}", config, "text/plain; charset=utf-8"
        )
        submitted_id = job_id(response.get("jobId"))
        print(submitted_id, flush=True)
        if options.run_async:
            return 0
        return wait_for_result(client, submitted_id)
    except KeyboardInterrupt:
        if submitted_id is not None and not options.run_async:
            try:
                client.close()
                client.request(
                    "POST", "/stop-job", json.dumps({"jobId": int(submitted_id)}), "application/json"
                )
            except (HttpError, OSError, ValueError, http.client.HTTPException) as exc:
                print(f"Could not cancel job {submitted_id}: {exc}", file=sys.stderr)
        raise
    except (HttpError, OSError, ValueError, http.client.HTTPException) as exc:
        if not submission_attempted:
            raise ValueError(f"Could not verify Zeta job-status support: {exc}") from exc
        if submitted_id is None:
            submitted_id_hint = (
                f" Check job ID {options.set_job_id} before retrying." if options.set_job_id else ""
            )
            raise ValueError(f"Submission was not confirmed: {exc}.{submitted_id_hint}") from exc
        raise ValueError(f"Could not wait for job {submitted_id}: {exc}") from exc
    finally:
        client.close()


def interrupt(signum, frame):
    raise Terminated


def main(launcher, argv):
    try:
        submission = parse_submission(argv)
        if submission is not None:
            signal.signal(signal.SIGTERM, interrupt)
            result = submit(os.environ["SEATUNNEL_REST_URL"], *submission)
            if result is not None:
                return result
        env = dict(os.environ, _SEATUNNEL_FORCE_JAVA="1")
        os.execvpe("bash", ["bash", launcher, *argv], env)
    except Terminated:
        return 143
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError) as exc:
        print(f"SeaTunnel: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2:]))
