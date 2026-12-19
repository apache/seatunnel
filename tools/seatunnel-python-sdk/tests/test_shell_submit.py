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

import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn
from threading import Thread
from unittest.mock import Mock

import pytest


BIN = Path(__file__).resolve().parents[3] / "seatunnel-core/seatunnel-starter/src/main/bin"
SPEC = importlib.util.spec_from_file_location("seatunnel_rest", BIN / "seatunnel-rest.py")
rest = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(rest)


@pytest.fixture
def launch(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("seatunnel.sh", "seatunnel-rest.py"):
        shutil.copy(BIN / name, bin_dir / name)
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "jvm_client_options").touch()
    java = bin_dir / "java"
    java.write_text(
        '#!/usr/bin/env bash\n'
        'if [[ "$1" == "-version" ]]; then\n'
        '  echo \'openjdk version "17.0.1"\' >&2\n'
        'else\n'
        '  printf "JAVA %s\\n" "$@"\n'
        'fi\n'
    )
    java.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    monkeypatch.delenv("_SEATUNNEL_FORCE_JAVA", raising=False)
    monkeypatch.delenv("SEATUNNEL_REST_USERNAME", raising=False)
    monkeypatch.delenv("SEATUNNEL_REST_PASSWORD", raising=False)
    config = config_dir / "job.conf"
    config.write_text("env { job.mode = BATCH }")

    def run(endpoint, *args):
        monkeypatch.setenv("SEATUNNEL_REST_URL", endpoint)
        return subprocess.run(
            ["bash", str(bin_dir / "seatunnel.sh"), "-c", str(config), *args],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=15,
        )

    return run, config


@pytest.fixture
def endpoint(request):
    calls = []
    status = {"jobStatus": "FINISHED"}
    submit_status = [200]
    probe_code, probe_body = getattr(
        request, "param", (200, {"jobId": "0", "found": False, "jobStatus": "UNKNOWABLE"})
    )

    class Handler(BaseHTTPRequestHandler):
        def send_json(self, body, code=200):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            calls.append(("POST", self.path, data))
            self.send_json({"jobId": "123"}, submit_status[0])

        def do_GET(self):
            calls.append(("GET", self.path, b""))
            if self.path == "/zeta/job-info/0?statusOnly=true":
                self.send_json(probe_body, probe_code)
            else:
                self.send_json(status)

    class TestServer(ThreadingMixIn, HTTPServer):
        daemon_threads = True

    server = TestServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/zeta", calls, status, submit_status
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_async_returns_job_id_without_java_or_polling(launch, endpoint):
    run, config = launch
    url, calls, _, _ = endpoint
    result = run(url, "--async", "-n", "daily load", "--set-job-id", "123")
    assert result.returncode == 0
    assert result.stdout == "123\n"
    assert calls == [
        ("POST", "/zeta/submit-job?format=hocon&jobName=daily+load&jobId=123", config.read_bytes())
    ]


@pytest.mark.parametrize("status, error, code", [("FINISHED", "", 0), ("FAILED", "writer failed", 1)])
def test_sync_waits_for_terminal_status(launch, endpoint, status, error, code):
    run, _ = launch
    url, calls, job, _ = endpoint
    job.update(jobStatus=status, errorMsg=error)
    result = run(url)
    assert result.returncode == code
    assert result.stdout == "123\n"
    assert status in result.stderr
    if error:
        assert error in result.stderr
    assert [(method, path) for method, path, _ in calls] == [
        ("GET", "/zeta/job-info/0?statusOnly=true"),
        ("POST", "/zeta/submit-job?format=hocon"),
        ("GET", "/zeta/job-info/123?statusOnly=true"),
    ]


@pytest.mark.parametrize("endpoint", [
    (400, {}), (200, {"jobId": "0", "found": False}),
], indirect=True)
def test_sync_uses_java_before_submitting_to_older_server(launch, endpoint):
    run, _ = launch
    url, calls, _, _ = endpoint
    result = run(url)
    assert result.returncode == 0
    assert "JAVA org.apache.seatunnel.core.starter.seatunnel.SeaTunnelClient" in result.stdout
    assert calls == [("GET", "/zeta/job-info/0?statusOnly=true", b"")]


@pytest.mark.parametrize("endpoint", [(401, {})], indirect=True)
def test_failed_preflight_does_not_submit(launch, endpoint):
    run, _ = launch
    url, calls, _, _ = endpoint
    result = run(url)
    assert result.returncode == 1
    assert result.stdout == ""
    assert "Could not verify Zeta job-status support: HTTP 401" in result.stderr
    assert calls == [("GET", "/zeta/job-info/0?statusOnly=true", b"")]


@pytest.mark.parametrize("args", [
    ("-m", "local"), ("--master", "local"), ("-e", "local"), ("--deploy-mode", "local"),
    ("--check",), ("--dry-run", "static"), ("-i", "table=jobs"), ("-cj",),
    ("--restore", "555"), ("--list",),
])
def test_fallback_preserves_legacy_arguments(launch, endpoint, args):
    run, _ = launch
    url, calls, _, _ = endpoint
    result = run(url, *args)
    assert result.returncode == 0
    assert result.stdout.splitlines()[-len(args):] == [f"JAVA {arg}" for arg in args]
    assert calls == []


@pytest.mark.parametrize("text", ['include "defaults.conf"', 'env { job.name = ${JOB_NAME} }'])
def test_client_side_configuration_uses_java(launch, endpoint, text):
    run, config = launch
    url, calls, _, _ = endpoint
    config.write_text(text)
    result = run(url)
    assert result.returncode == 0
    assert "JAVA org.apache.seatunnel.core.starter.seatunnel.SeaTunnelClient" in result.stdout
    assert calls == []


def test_uncertain_submit_is_not_retried_through_java(launch, endpoint):
    run, _ = launch
    url, calls, _, submit_status = endpoint
    submit_status[0] = 503
    result = run(url, "--async")
    assert result.returncode == 1
    assert result.stdout == ""
    assert "Submission was not confirmed: HTTP 503" in result.stderr
    assert [method for method, _, _ in calls] == ["POST"]


def test_wait_continues_past_previous_cli_poll_limit(monkeypatch):
    client = Mock()
    client.request.side_effect = [
        {"jobStatus": "RUNNING"}
    ] * 310 + [rest.HttpError(503), {"jobStatus": "FINISHED"}]
    elapsed = [0]

    def advance(seconds):
        elapsed[0] += seconds

    sleep = Mock(side_effect=advance)
    monkeypatch.setattr(rest.time, "sleep", sleep)
    monkeypatch.setattr(rest.time, "monotonic", lambda: elapsed[0])
    assert rest.wait_for_result(client, "123") == 0
    assert sum(call[0][0] for call in sleep.call_args_list) > 300
    assert client.request.call_count == 312


@pytest.mark.parametrize("terminal, code", [("FINISHED", 0), ("FAILED", 1)])
def test_wait_survives_missing_status_after_confirmation(monkeypatch, capsys, terminal, code):
    client = Mock()
    client.request.side_effect = [
        {"found": False}, {"found": False}, {}, {"jobStatus": "UNKNOWABLE"},
        {"jobStatus": "RUNNING"}, rest.HttpError(400), {"jobStatus": terminal},
    ]
    sleep = Mock()
    monkeypatch.setattr(rest.time, "sleep", sleep)
    monkeypatch.setattr(rest.time, "monotonic", Mock(side_effect=[0, 1, 2, 3, 304]))
    assert rest.wait_for_result(client, "123") == code
    assert client.request.call_count == 7
    assert all(call[0] == ("GET", "/job-info/123?statusOnly=true")
               for call in client.request.call_args_list)
    assert [call[0][0] for call in sleep.call_args_list] == [0.25, 0.5, 1, 2, 0.25, 0.5]
    error = capsys.readouterr().err
    assert error.count("Waiting for status of job 123") == 1
    assert error.count("Cannot reach job 123; reconnecting.") == 1


def test_lost_status_reports_confirmed_id_without_submitting_again(monkeypatch, capsys):
    client = Mock()
    client.request.side_effect = [
        {"jobId": "0", "found": False, "jobStatus": "UNKNOWABLE"},
        {"jobId": "123"},
        {"found": False},
        rest.HttpError(503),
        {"jobStatus": "UNKNOWABLE"},
    ]
    monkeypatch.setattr(rest, "RestClient", lambda url: client)
    monkeypatch.setattr(rest.time, "sleep", Mock())
    monkeypatch.setattr(rest.time, "monotonic", Mock(side_effect=[10, 309, 310]))
    options = rest.argparse.Namespace(name=None, set_job_id=None, run_async=False)
    with pytest.raises(ValueError, match="Could not wait for job 123: status was unavailable"):
        rest.submit("http://test", options, b"config")
    assert capsys.readouterr().out == "123\n"
    assert [call[0][0] for call in client.request.call_args_list] == ["GET", "POST", "GET", "GET", "GET"]


def test_cancel_is_sent_once_for_interrupt(monkeypatch):
    client = Mock()
    client.request.side_effect = [
        {"jobId": "0", "found": False, "jobStatus": "UNKNOWABLE"},
        {"jobId": "123"},
        {},
    ]
    monkeypatch.setattr(rest, "RestClient", lambda url: client)
    monkeypatch.setattr(rest, "wait_for_result", Mock(side_effect=KeyboardInterrupt))
    options = rest.argparse.Namespace(name=None, set_job_id=None, run_async=False)
    with pytest.raises(KeyboardInterrupt):
        rest.submit("http://test", options, b"config")
    assert [call[0][0] for call in client.request.call_args_list] == ["GET", "POST", "POST"]
    assert client.request.call_args[0][1] == "/stop-job"
    assert json.loads(client.request.call_args[0][2]) == {"jobId": 123}
