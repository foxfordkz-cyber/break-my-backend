"""Run scripts/verify_deploy.py against a real uvicorn process and a local stub server.

Everything here talks to 127.0.0.1 only.
"""

import importlib.util
import json
import re
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from urllib.request import urlopen

import pytest

ROOT = Path(__file__).resolve().parent.parent


def load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "verify_deploy", ROOT / "scripts/verify_deploy.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    log = (tmp_path_factory.mktemp("uvicorn") / "log").open("w")
    cmd = [sys.executable, "-m", "uvicorn", "chaos_api.main:app", "--port", str(port)]
    proc = subprocess.Popen(cmd, stdout=log, stderr=log)
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(100):
            try:
                urlopen(url + "/health", timeout=1).close()
                break
            except OSError:
                time.sleep(0.1)
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=10)
        log.close()


def test_all_checks_pass_against_the_real_app(
    server: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert load_script().main([server, "--timeout", "10"]) == 0
    out = capsys.readouterr().out
    assert out.count("PASS") == 7
    assert "FAIL" not in out


def test_a_wrong_expectation_fails_the_run(server: str, capsys: pytest.CaptureFixture[str]) -> None:
    # The server allows 20 streams, so expecting a 503 after 5 must fail that row.
    assert load_script().main([server, "--timeout", "10", "--max-streams", "5"]) == 1
    row = next(line for line in capsys.readouterr().out.splitlines() if "SSE" in line)
    assert "FAIL" in row


def test_skip_sse_still_runs_every_other_check(
    server: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert load_script().main([server, "--timeout", "10", "--skip-sse"]) == 0
    out = capsys.readouterr().out
    assert out.count("PASS") == 6
    assert "SSE" not in out
    assert "FAIL" not in out


# --- --health-only -------------------------------------------------------------------------

SECRET = "sk_live_DO_NOT_PRINT_4242"


def request_counts(url: str) -> dict[tuple[str, str], float]:
    """http_request_duration_seconds_count per (route, status), read from /metrics."""
    with urlopen(url + "/metrics", timeout=5) as r:
        text = r.read().decode()
    pattern = r'^http_request_duration_seconds_count\{route="([^"]*)",status="([^"]*)"\} (\S+)$'
    return {(m[1], m[2]): float(m[3]) for m in re.finditer(pattern, text, re.MULTILINE)}


def test_health_only_against_the_real_app_sends_one_get_and_nothing_else(
    server: str, capsys: pytest.CaptureFixture[str]
) -> None:
    before = request_counts(server)
    assert load_script().main(["--health-only", server]) == 0
    after = request_counts(server)

    delta = {
        key: after[key] - before.get(key, 0)
        for key in after
        if key[0] != "/metrics" and after[key] != before.get(key, 0)
    }
    assert delta == {("/health", "200"): 1}
    out = capsys.readouterr().out
    assert out.count("PASS") == 1
    assert "GET /health" in out
    assert "FAIL" not in out


@dataclass
class Reply:
    status: int = 200
    headers: dict[str, str] = field(default_factory=lambda: {"Content-Type": "application/json"})
    body: bytes = b'{"status":"ok"}'
    delay_s: float = 0.0


@dataclass
class Stub:
    url: str
    reply: Reply
    seen: list[tuple[str, str]]  # (method, path) for every request that reached the server


@pytest.fixture
def no_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep urllib from routing loopback calls through a proxy set in the environment."""
    for name in ("http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)
    monkeypatch.setenv("no_proxy", "*")


def start_stub() -> tuple[Stub, ThreadingHTTPServer]:
    seen: list[tuple[str, str]] = []
    reply = Reply()

    class Handler(BaseHTTPRequestHandler):
        def handle_any(self) -> None:
            seen.append((self.command, self.path))
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            if reply.delay_s:
                time.sleep(reply.delay_s)
            try:
                self.send_response(reply.status)
                for name, value in reply.headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(reply.body)))
                self.end_headers()
                self.wfile.write(reply.body)
            except OSError:
                pass  # the client gave up (timeout test)

        do_GET = do_POST = do_HEAD = do_PUT = do_DELETE = do_PATCH = do_OPTIONS = handle_any

        def log_message(self, format: str, *args: object) -> None:
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    httpd.daemon_threads = True
    threading.Thread(target=httpd.serve_forever, args=(0.05,), daemon=True).start()
    port = httpd.server_address[1]
    return Stub(f"http://127.0.0.1:{port}", reply, seen), httpd


@pytest.fixture
def stub(no_proxy: None) -> Iterator[Stub]:
    s, httpd = start_stub()
    try:
        yield s
    finally:
        httpd.shutdown()
        httpd.server_close()


def run_health_only(stub_url: str, *extra: str) -> int:
    code: int = load_script().main(["--health-only", stub_url, "--timeout", "2", *extra])
    return code


def test_health_only_passes_with_exactly_one_get(
    stub: Stub, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run_health_only(stub.url) == 0
    assert stub.seen == [("GET", "/health")]
    assert "PASS" in capsys.readouterr().out


def test_health_only_keeps_a_path_prefix(stub: Stub) -> None:
    assert run_health_only(stub.url + "/api/") == 0
    assert stub.seen == [("GET", "/api/health")]


def test_health_only_accepts_a_charset_parameter(stub: Stub) -> None:
    stub.reply.headers = {"Content-Type": "application/json; charset=utf-8"}
    assert run_health_only(stub.url) == 0


@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        (Reply(status=503, body=f'{{"error":"{SECRET}"}}'.encode()), "HTTP 503"),
        (Reply(status=500, body=SECRET.encode()), "HTTP 500"),
        (Reply(status=404), "HTTP 404"),
        (Reply(status=204, body=b""), "HTTP 204"),
        (Reply(body=b'{"status": "ok", ' + SECRET.encode()), "not valid JSON"),
        (Reply(body=b""), "not valid JSON"),
        (
            Reply(body=json.dumps({"status": "degraded", "db_url": SECRET}).encode()),
            "JSON object with 2 key(s)",
        ),
        (Reply(body=json.dumps([SECRET]).encode()), "JSON array of 1 item(s)"),
        (Reply(body=json.dumps(SECRET).encode()), "JSON str"),
        (
            Reply(headers={"Content-Type": "text/html"}, body=b'{"status":"ok"}'),
            "not application/json",
        ),
        (Reply(headers={}, body=b'{"status":"ok"}'), "not application/json"),
        (Reply(body=b'{"status":"ok","pad":"' + b"x" * 5000 + b'"}'), "larger than 4096"),
    ],
)
def test_health_only_fails_without_printing_the_body(
    stub: Stub, reply: Reply, expected: str, capsys: pytest.CaptureFixture[str]
) -> None:
    stub.reply.__dict__.update(reply.__dict__)
    assert run_health_only(stub.url) == 1
    assert stub.seen == [("GET", "/health")]
    captured = capsys.readouterr()
    row = next(line for line in captured.out.splitlines() if "GET /health" in line)
    assert "FAIL" in row
    assert expected in row
    assert SECRET not in captured.out + captured.err
    assert "Traceback" not in captured.err


@pytest.mark.parametrize("code", [301, 302, 303, 307, 308])
def test_health_only_does_not_follow_redirects(
    stub: Stub, code: int, capsys: pytest.CaptureFixture[str]
) -> None:
    target, target_httpd = start_stub()
    try:
        stub.reply.status = code
        stub.reply.headers = {"Location": f"{target.url}/health?token={SECRET}"}
        assert run_health_only(stub.url) == 1
        assert stub.seen == [("GET", "/health")]
        assert target.seen == []
    finally:
        target_httpd.shutdown()
        target_httpd.server_close()
    captured = capsys.readouterr()
    assert f"HTTP {code} (redirects are not followed)" in captured.out
    assert SECRET not in captured.out + captured.err
    assert target.url not in captured.out


def test_health_only_times_out(stub: Stub, capsys: pytest.CaptureFixture[str]) -> None:
    stub.reply.delay_s = 3
    started = time.monotonic()
    assert load_script().main(["--health-only", stub.url, "--timeout", "0.5"]) == 1
    assert time.monotonic() - started < 2.5
    assert stub.seen == [("GET", "/health")]  # no retry after the timeout
    assert "no answer within 0.5s" in capsys.readouterr().out


def test_health_only_reports_an_unreachable_server(
    no_proxy: None, capsys: pytest.CaptureFixture[str]
) -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]  # closed again before the request: nothing listens here
    # Windows retries a refused loopback connect for about 2 s, so allow more than the usual 2.
    assert run_health_only(f"http://127.0.0.1:{port}", "--timeout", "10") == 1
    captured = capsys.readouterr()
    assert "cannot connect: ConnectionRefusedError" in captured.out
    assert "Traceback" not in captured.err


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--health-only", "--skip-sse", "http://127.0.0.1:1"], "not allowed with"),
        (["--health-only", "--timeout", "0", "http://127.0.0.1:1"], "positive"),
        (["--health-only", "--timeout", "-1", "http://127.0.0.1:1"], "positive"),
        (["--health-only", "--timeout", "nan", "http://127.0.0.1:1"], "positive"),
        (["--health-only", "--timeout", "soon", "http://127.0.0.1:1"], "number of seconds"),
        (["--health-only", "--timeout", "121", "http://127.0.0.1:1"], "at most 120"),
        (["--health-only", "file:///etc/passwd"], "http:// or https://"),
        (["--health-only", "127.0.0.1:8000"], "http:// or https://"),
        (["--health-only", "http://"], "no host"),
        (["--health-only", f"http://admin:{SECRET}@127.0.0.1:1"], "credentials"),
        (["--health-only", f"http://127.0.0.1:1/?token={SECRET}"], "query or fragment"),
        (["--health-only", "http://127.0.0.1:99999"], "invalid port"),
        # urlsplit's own message for this one quotes the host part, password included.
        (["--health-only", f"http://admin:{SECRET}@exa\u2100mple.com"], "not a valid URL"),
    ],
)
def test_health_only_rejects_bad_arguments_before_any_request(
    stub: Stub, argv: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        load_script().main(argv)
    assert exc.value.code == 2
    captured = capsys.readouterr()
    assert message in captured.err
    assert SECRET not in captured.out + captured.err
    assert stub.seen == []


def test_full_run_with_skip_sse_still_sends_the_same_requests(stub: Stub) -> None:
    # The stub answers 200 {} to everything, so most rows fail; this pins *what* is sent.
    assert load_script().main([stub.url, "--timeout", "2", "--skip-sse"]) == 1
    assert stub.seen == (
        [("GET", "/health")]
        + [("POST", "/chaos/rate-limit")] * 22  # address row, headers row, 20 tries for a 429
        + [("POST", "/chaos/pay")] * 3  # first, replay, other amount
    )


@pytest.mark.parametrize(
    ("base", "answers", "ok"),
    [
        ("https://api.example", ["203.0.114.7"] * 4, True),
        ("https://api.example", ["10.25.36.213", "10.29.87.5"] * 2, False),  # Render, 2026-12-23
        ("https://api.example", ["10.25.36.213"] * 4, False),  # steady, but shared by everyone
        ("https://api.example", ["203.0.114.7", "203.0.114.8"] * 2, False),
        ("http://127.0.0.1:8000", ["127.0.0.1"] * 4, True),
    ],
)
def test_client_ip_must_be_one_public_address(base: str, answers: list[str], ok: bool) -> None:
    script = load_script()
    api = script.Api(base, 1)
    replies = iter(answers)
    api.call = lambda *args, **kwargs: (200, {}, {"client_ip": next(replies)})
    passed, detail = script.check_client_ip(api)
    assert passed is ok
    assert not any(ip in detail for ip in answers)


def test_full_run_still_opens_streams(stub: Stub) -> None:
    assert load_script().main([stub.url, "--timeout", "2", "--max-streams", "2"]) == 1
    assert stub.seen[-3:] == [("GET", "/chaos/metrics/stream")] * 3
    assert len(stub.seen) == 26 + 3
