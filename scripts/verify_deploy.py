"""Check a deployed instance from the outside and print a pass/fail table.

    python scripts/verify_deploy.py https://your-service.onrender.com

Standard library only, so it runs anywhere Python 3.12 does. Exit code 0 means every
check passed. It sends a handful of requests: it drains your own rate-limit bucket,
stores one test payment under a random Idempotency-Key, and briefly opens up to
max-streams + 1 SSE streams (skip that with --skip-sse).
"""

import argparse
import json
import sys
import uuid
from collections.abc import Callable
from http.client import HTTPResponse
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

Result = tuple[bool, str]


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


def run(api: Api, max_streams: int, skip_sse: bool) -> list[tuple[str, Result]]:
    def safe(fn: Callable[[], Result]) -> Result:
        try:
            return fn()
        except Exception as exc:  # a dead deploy should print a table, not a traceback
            return False, f"{type(exc).__name__}: {exc}"

    rows = [
        ("GET /health", safe(lambda: check_health(api))),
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("base_url")
    parser.add_argument("--max-streams", type=int, default=20, help="the server's stream cap")
    parser.add_argument("--skip-sse", action="store_true", help="don't fill the stream slots")
    parser.add_argument(
        "--timeout", type=float, default=90, help="seconds per request (covers a cold start)"
    )
    args = parser.parse_args(argv)
    rows = run(Api(args.base_url, args.timeout), args.max_streams, args.skip_sse)
    width = max(len(name) for name, _ in rows)
    print(f"{'check':<{width}}  result  detail")
    for name, (ok, detail) in rows:
        print(f"{name:<{width}}  {'PASS' if ok else 'FAIL':<6}  {detail}")
    return 0 if all(ok for _, (ok, _) in rows) else 1


if __name__ == "__main__":
    sys.exit(main())
