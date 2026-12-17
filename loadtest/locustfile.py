"""Three attacks on one uvicorn worker. How to run them and the measured results: docs/LOADTEST.md.

The server must run with TRUST_PROXY=1: every simulated client sends its own address in
X-Forwarded-For, so it gets its own rate-limit bucket and its own idempotency scope.
Expected refusals (429, 502, 503, replays) count as successes in Locust's table; only an
unexpected status or a broken connection counts as a failure.
"""

import json
import logging
import random
import uuid
from collections import Counter
from typing import Any
from urllib.request import urlopen

import gevent
from locust import between, events, task
from locust.contrib.fasthttp import FastHttpUser
from locust.env import Environment

PAY = {"amount": 5000, "currency": "KZT"}
RETRIES = 10  # identical pay requests sent at the same moment for one key
BURST = 10  # rate-limit requests sent back to back; the bucket holds 5

stats: Counter[str] = Counter()
breaker_transitions: set[tuple[str, str, float]] = set()


def fake_ip() -> str:
    return f"10.{random.randrange(256)}.{random.randrange(256)}.{random.randrange(1, 255)}"


class PayRetries(FastHttpUser):
    """A client that times out and retries the same payment ten times at once."""

    wait_time = between(0.1, 0.3)

    @task
    def retry_storm(self) -> None:
        headers = {"Idempotency-Key": uuid.uuid4().hex, "X-Forwarded-For": fake_ip()}
        stats["pay_keys"] += 1  # counted first, so a burst cut off at shutdown still counts

        def attempt() -> tuple[int, str | None]:
            with self.client.post(
                "/chaos/pay",
                json=PAY,
                headers=headers,
                name="/chaos/pay x10 same key",
                catch_response=True,
            ) as r:
                if r.status_code not in (200, 201):
                    r.failure(f"unexpected {r.status_code}")
                    return r.status_code, None
                payment_id: str = json.loads(r.text)["payment_id"]
                return r.status_code, payment_id

        jobs = [gevent.spawn(attempt) for _ in range(RETRIES)]
        gevent.joinall(jobs)
        results = [job.value for job in jobs if job.value is not None]
        charged = sum(status == 201 for status, _ in results)
        stats["pay_201"] += charged
        stats["pay_200_replays"] += sum(status == 200 for status, _ in results)
        stats["pay_keys_charged_more_than_once"] += charged > 1
        stats["pay_keys_with_two_payment_ids"] += len({pid for _, pid in results if pid}) > 1


class RateLimitBurst(FastHttpUser):
    """One client firing ten requests back to back, again and again."""

    wait_time = between(1, 2)

    def on_start(self) -> None:
        self.ip = fake_ip()

    @task
    def burst(self) -> None:
        allowed = 0
        for _ in range(BURST):
            with self.client.post(
                "/chaos/rate-limit",
                headers={"X-Forwarded-For": self.ip},
                name="/chaos/rate-limit burst",
                catch_response=True,
            ) as r:
                if r.status_code == 200:
                    allowed += 1
                elif r.status_code == 429:
                    stats["rate_limit_429"] += 1
                    r.success()
                else:
                    r.failure(f"unexpected {r.status_code}")
        stats["rate_limit_200"] += allowed
        stats["rate_limit_max_allowed_in_one_burst"] = max(
            stats["rate_limit_max_allowed_in_one_burst"], allowed
        )


class BreakerFlap(FastHttpUser):
    """Callers whose upstream fails 30% of the time, so the breaker keeps opening and closing."""

    wait_time = between(0.05, 0.2)

    @task
    def call_upstream(self) -> None:
        with self.client.post(
            "/chaos/upstream",
            json={"fail": random.random() < 0.3},
            name="/chaos/upstream flapping",
            catch_response=True,
        ) as r:
            if r.status_code not in (200, 502, 503):
                r.failure(f"unexpected {r.status_code}")
                return
            r.success()
            stats[f"upstream_{r.status_code}"] += 1
            for t in json.loads(r.text)["breaker"]["transitions"]:
                breaker_transitions.add((t["from"], t["to"], t["at"]))


def server_state(host: str) -> dict[str, Any]:
    """First event of the SSE stream: the server's own counters, including real charges."""
    with urlopen(f"{host}/chaos/metrics/stream", timeout=10) as stream:
        for raw in stream:
            line = raw.decode()
            if line.startswith("data: "):
                state: dict[str, Any] = json.loads(line.removeprefix("data: "))
                return state
    raise RuntimeError("stream ended without an event")


def scraped_counters(host: str) -> dict[str, str]:
    with urlopen(f"{host}/metrics", timeout=10) as r:
        text = r.read().decode()
    return {
        name: value
        for name, _, value in (line.partition(" ") for line in text.splitlines())
        if name.startswith("chaos_") and not name.endswith("_created")
    }


@events.test_stop.add_listener
def report(environment: Environment, **_: Any) -> None:
    host = environment.host or "http://127.0.0.1:8000"
    transitions = Counter(f"{a}->{b}" for a, b, _ in breaker_transitions)
    summary = {
        "client": dict(stats),
        "breaker_transitions_seen": dict(transitions),
        "server": server_state(host),
        "metrics": scraped_counters(host),
    }
    logging.info("loadtest summary %s", json.dumps(summary, sort_keys=True))
