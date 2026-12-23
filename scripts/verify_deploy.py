"""Check a deployed instance from the outside and print a pass/fail table.

    python scripts/verify_deploy.py https://your-service.onrender.com
    python scripts/verify_deploy.py --health-only http://127.0.0.1:8000

Standard library only, so it runs anywhere Python 3.12 does. Exit code 0 means every
check passed. The full run sends a handful of requests: it drains your own rate-limit
bucket, stores one test payment under a random Idempotency-Key, and briefly opens up to
max-streams + 1 SSE streams (skip that with --skip-sse).

--health-only is a reachability check, not a logic check: exactly one GET to /health,
redirects are not followed, nothing under /chaos is touched and nothing is stored.
"""

import argparse
import ipaddress
import json
import math
import sys
import time
import uuid
from collections.abc import Callable
from http.client import HTTPResponse
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen

Result = tuple[bool, str]

FULL_TIMEOUT_S = 90.0  # covers a Render free-plan cold start
HEALTH_TIMEOUT_S = 15.0  # an on-call probe should answer fast; pass --timeout 90 for a cold start
MAX_HEALTH_TIMEOUT_S = 120.0  # longer than a cold start; beyond this the probe is not a probe
HEALTH_BODY_LIMIT = 4096  # {"status":"ok"} is 15 bytes; anything this big is not our endpoint


class Api:
    def __init__(self, base: str, timeout: float) -> None:
        self.base = base.rstrip("/")
        self.timeout = timeout

    def open(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> HTTPResponse:
        data = json.dumps(body).encode() if body is not None else None
        all_headers = {"Content-Type": "application/json"} if data else {}
        all_headers |= headers or {}
        req = Request(self.base + path, data=data, headers=all_headers, method=method)
        try:
            response: HTTPResponse = urlopen(req, timeout=self.timeout)
        except HTTPError as err:  # 4xx and 5xx still carry the status and headers we check
            response = err  # type: ignore[assignment]
        return response

    def call(self, method: str, path: str, **kwargs: Any) -> tuple[int, dict[str, str], Any]:
        with self.open(method, path, **kwargs) as r:
            raw = r.read()
            headers = {k.lower(): v for k, v in r.headers.items()}
            ctype = headers.get("content-type", "")
            body = json.loads(raw) if raw and ctype.startswith("application/json") else raw
            return r.status, headers, body


def check_health(api: Api) -> Result:
    status, _, body = api.call("GET", "/health")
    return status == 200 and body == {"status": "ok"}, f"{status} {body}"


def check_client_ip(api: Api, tries: int = 4) -> Result:
    """Limits and idempotency keys are kept per address, so it must be yours and stay the same.

    The addresses themselves are not printed: one of them may be your own.
    """
    seen = set()
    for _ in range(tries):
        status, headers, body = api.call("POST", "/chaos/rate-limit")
        if status == 429:  # an earlier run emptied the bucket
            time.sleep(int(headers["retry-after"]))
            _, _, body = api.call("POST", "/chaos/rate-limit")
        seen.add(body["client_ip"])
    local = urlsplit(api.base).hostname in {"127.0.0.1", "localhost", "::1"}
    internal = [ip for ip in seen if not ipaddress.ip_address(ip).is_global]
    ok = len(seen) == 1 and (local or not internal)
    kind = "internal" if internal else "public"
    return ok, f"{len(seen)} {kind} address(es) in {tries} requests"


def check_rate_limit_headers(api: Api) -> Result:
    status, headers, _ = api.call("POST", "/chaos/rate-limit")
    remaining = headers.get("x-ratelimit-remaining", "")
    return remaining.isdigit(), f"{status}, X-RateLimit-Remaining: {remaining or 'missing'}"


def check_rate_limit_429(api: Api, max_tries: int = 20) -> Result:
    for i in range(1, max_tries + 1):
        status, headers, _ = api.call("POST", "/chaos/rate-limit")
        if status == 429:
            retry = headers.get("retry-after", "")
            ok = retry.isdigit() and int(retry) > 0
            return ok, f"429 after {i} requests, Retry-After: {retry or 'missing'}"
    return False, f"no 429 in {max_tries} requests"


def check_idempotency(api: Api) -> tuple[Result, Result]:
    key = {"Idempotency-Key": f"verify-{uuid.uuid4().hex[:16]}"}
    payment = {"amount": 100, "currency": "KZT"}
    s1, h1, b1 = api.call("POST", "/chaos/pay", body=payment, headers=key)
    s2, h2, b2 = api.call("POST", "/chaos/pay", body=payment, headers=key)
    same_id = isinstance(b1, dict) and isinstance(b2, dict) and b1.get("payment_id")
    same_id = bool(same_id) and b1.get("payment_id") == b2.get("payment_id")
    replay_ok = (
        (s1, s2) == (201, 200)
        and h1.get("idempotent-replayed") == "false"
        and h2.get("idempotent-replayed") == "true"
        and same_id
    )
    replay = (
        replay_ok,
        f"{s1} then {s2}, Idempotent-Replayed: {h2.get('idempotent-replayed', 'missing')}, "
        f"same payment_id: {same_id}",
    )
    s3, _, _ = api.call("POST", "/chaos/pay", body={**payment, "amount": 101}, headers=key)
    return replay, (s3 == 409, f"same key, other amount: {s3}")


def check_sse_cap(api: Api, max_streams: int) -> Result:
    opened: list[HTTPResponse] = []
    try:
        for i in range(1, max_streams + 2):
            r = api.open("GET", "/chaos/metrics/stream")
            opened.append(r)
            if r.status == 503:
                retry = r.headers.get("Retry-After", "")
                first = opened[0]
                first_ok = i > 1 and first.headers.get("Content-Type", "").startswith(
                    "text/event-stream"
                )
                detail = f"503 on stream {i}, Retry-After: {retry or 'missing'}"
                return first_ok and retry.isdigit(), detail
            if r.status != 200:
                return False, f"stream {i}: {r.status}"
        return False, f"{max_streams + 1} streams open, no 503"
    finally:
        for r in opened:
            r.close()


class _NoRedirect(HTTPRedirectHandler):
    """Turn every 3xx into an HTTPError instead of a second request."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def health_url(base_url: str) -> str:
    """The /health URL for base_url, or ValueError with a message that is safe to print.

    The messages never echo the URL: it may carry credentials or a token.
    """
    try:
        parts = urlsplit(base_url)
    except ValueError:  # its message can quote the host part, credentials included
        raise ValueError("base_url is not a valid URL") from None
    if parts.scheme not in ("http", "https"):
        raise ValueError("base_url must start with http:// or https://")
    if not parts.hostname:
        raise ValueError("base_url has no host")
    if parts.username is not None or parts.password is not None:
        raise ValueError("base_url must not contain credentials")
    if parts.query or parts.fragment:
        raise ValueError("base_url must not contain a query or fragment")
    try:
        parts.port  # noqa: B018  (raises ValueError on a bad port)
    except ValueError:
        raise ValueError("base_url has an invalid port") from None
    return base_url.rstrip("/") + "/health"


def _describe_json(value: Any) -> str:
    """Name the shape of a JSON value without printing what is in it."""
    if isinstance(value, dict):
        return f"JSON object with {len(value)} key(s)"
    if isinstance(value, list):
        return f"JSON array of {len(value)} item(s)"
    return f"JSON {type(value).__name__}"


def check_health_only(url: str, timeout: float) -> Result:
    """One GET, no redirects, no retries. Details name the failure, never the body."""
    opener = build_opener(_NoRedirect)
    req = Request(url, method="GET", headers={"Accept": "application/json"})
    try:
        with opener.open(req, timeout=timeout) as r:
            status = r.status
            ctype = r.headers.get("Content-Type", "")
            raw = r.read(HEALTH_BODY_LIMIT + 1)
    except HTTPError as err:
        err.close()  # the error body is never read or printed
        if 300 <= err.code < 400:
            return False, f"HTTP {err.code} (redirects are not followed)"
        return False, f"HTTP {err.code}"
    except TimeoutError:
        return False, f"no answer within {timeout:g}s"
    except URLError as err:
        if isinstance(err.reason, TimeoutError):
            return False, f"no answer within {timeout:g}s"
        return False, f"cannot connect: {type(err.reason).__name__}"
    except Exception as exc:  # a dead deploy should print a row, not a traceback
        return False, f"request failed: {type(exc).__name__}"

    if status != 200:
        return False, f"HTTP {status}"
    if len(raw) > HEALTH_BODY_LIMIT:
        return False, f"200, body larger than {HEALTH_BODY_LIMIT} bytes"
    if ctype.split(";")[0].strip().lower() != "application/json":
        return False, "200, Content-Type is not application/json"
    try:
        body = json.loads(raw)
    except ValueError:
        return False, "200, body is not valid JSON"
    if body != {"status": "ok"}:
        return False, f"200, unexpected body: {_describe_json(body)}"
    return True, "200 {'status': 'ok'}"


def run(api: Api, max_streams: int, skip_sse: bool) -> list[tuple[str, Result]]:
    def safe(fn: Callable[[], Result]) -> Result:
        try:
            return fn()
        except Exception as exc:  # a dead deploy should print a table, not a traceback
            return False, f"{type(exc).__name__}: {exc}"

    rows = [
        ("GET /health", safe(lambda: check_health(api))),
        ("one address per visitor", safe(lambda: check_client_ip(api))),
        ("rate-limit headers", safe(lambda: check_rate_limit_headers(api))),
        ("rate-limit 429 + Retry-After", safe(lambda: check_rate_limit_429(api))),
    ]
    try:
        replay, mismatch = check_idempotency(api)
    except Exception as exc:
        replay = mismatch = (False, f"{type(exc).__name__}: {exc}")
    rows += [("idempotent replay", replay), ("409 on key reuse", mismatch)]
    if not skip_sse:
        rows.append(("SSE stream cap", safe(lambda: check_sse_cap(api, max_streams))))
    return rows


def _timeout(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("must be a number of seconds") from None
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("must be a positive number of seconds")
    return seconds


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("base_url")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--health-only",
        action="store_true",
        help="reachability only: one GET /health, no redirects, no writes, no /chaos calls",
    )
    mode.add_argument("--skip-sse", action="store_true", help="don't fill the stream slots")
    parser.add_argument("--max-streams", type=int, default=20, help="the server's stream cap")
    parser.add_argument(
        "--timeout",
        type=_timeout,
        default=None,
        help=f"seconds per request (default {FULL_TIMEOUT_S:g}, which covers a cold start; "
        f"{HEALTH_TIMEOUT_S:g} with --health-only)",
    )
    args = parser.parse_args(argv)
    if args.health_only:
        try:
            url = health_url(args.base_url)
        except ValueError as err:
            parser.error(str(err))
        timeout = args.timeout or HEALTH_TIMEOUT_S
        if timeout > MAX_HEALTH_TIMEOUT_S:
            parser.error(f"--timeout with --health-only is at most {MAX_HEALTH_TIMEOUT_S:g}")
        rows = [("GET /health", check_health_only(url, timeout))]
    else:
        api = Api(args.base_url, args.timeout or FULL_TIMEOUT_S)
        rows = run(api, args.max_streams, args.skip_sse)
    width = max(len(name) for name, _ in rows)
    print(f"{'check':<{width}}  result  detail")
    for name, (ok, detail) in rows:
        print(f"{name:<{width}}  {'PASS' if ok else 'FAIL':<6}  {detail}")
    return 0 if all(ok for _, (ok, _) in rows) else 1


if __name__ == "__main__":
    sys.exit(main())
