# Fault-injection matrix

Each row is a fault, what the service does about it, and the test that injects the fault
and checks that behaviour. `tests/test_faults_doc.py` fails if a row has no test link or
links to a test that doesn't exist.

Most faults are injected in-process: a fake clock (`tests/conftest.py`), a replaced
`simulated_upstream`, or concurrent requests through `httpx.ASGITransport`. The dropped SSE
connections and the two-worker rows use a real uvicorn on loopback. With `REDIS_URL` set,
the tests that touch state also run against that Redis.

| Fault | Injected by | Expected behaviour | Test |
| --- | --- | --- | --- |
| Upstream hangs (timeout) | upstream that sleeps 60 s, `upstream_timeout_s=0.01` | Call is cancelled, `504`. It counts as a breaker failure: after 3, the breaker opens and the next call gets `503` without reaching the upstream | [`test_upstream_timeout_is_504_and_opens_the_breaker`](../tests/test_faults.py) |
| SSE client never disconnects (timeout) | fake clock that moves 20 s per read | Stream sends `event: bye` at the 60 s TTL and frees its slot | [`test_stream_ends_at_ttl_and_frees_its_slot`](../tests/test_stream_and_http.py) |
| Stream slot leaked, cleanup never ran | 20 slots with a passed deadline | Expired slots are dropped on the next connect, so the new stream gets `200` | [`test_expired_slots_are_reclaimed`](../tests/test_stream_and_http.py) |
| Too many open streams | 20 live slots | `503` with `Retry-After` = seconds until the oldest slot expires | [`test_extra_stream_is_rejected_with_503`](../tests/test_stream_and_http.py) |
| SSE client drops the connection | real uvicorn on 127.0.0.1, one slot; TCP reset or FIN before reading and after the first event | Slot freed, `chaos_active_streams` back to `0`, no request task left, and a reconnect gets the slot | [`test_dropped_after_first_event_frees_the_slot_for_a_reconnect`](../tests/test_stream_lifecycle.py) |
| SSE client gone while a write is stuck | ASGI `send` that never completes, on the headers or on an event | Slot freed as soon as the disconnect arrives. Before the fix it stayed taken until the TTL (headers) or until garbage collection (event) | [`test_disconnect_during_a_stuck_write_frees_the_slot_at_once`](../tests/test_stream_lifecycle.py) |
| SSE client stays connected but never reads | ASGI `send` that never completes and no disconnect | The stream is cut off a few seconds after its TTL. Before the fix it ran on after its slot had been given away, so more than 20 could be open | [`test_a_client_that_never_reads_cannot_outlive_the_ttl`](../tests/test_stream_lifecycle.py) |
| SSE client gone while the state store stalls | state read that never answers, then a disconnect | Slot freed as soon as the disconnect arrives, without waiting for the store | [`test_disconnect_while_reading_state_frees_the_slot`](../tests/test_stream_lifecycle.py) |
| SSE disconnect races the TTL | deadline passes, a new client takes the reclaimed slot, then the old client leaves | The old stream frees only its own slot; the newcomer keeps its | [`test_disconnect_racing_the_ttl_frees_the_slot_once`](../tests/test_stream_lifecycle.py) |
| Upstream returns errors (500s) | `{"fail": true}` three times | `502` each; then the breaker opens: `503` with `Retry-After: 10`, upstream not called; after the cooldown one probe runs and a success closes the breaker | [`test_closed_open_half_open_closed`](../tests/test_breaker.py) |
| Upstream still failing after cooldown | failing probe | Breaker goes back to open | [`test_failed_probe_reopens`](../tests/test_breaker.py) |
| Occasional upstream error | fail, fail, success, fail | A success resets the failure count; the breaker stays closed | [`test_success_resets_failure_count`](../tests/test_breaker.py) |
| Payment charge raises | handler that raises | Nothing is stored and the key is free, so a retry charges normally | [`test_failed_handler_is_not_stored_and_frees_the_lock`](../tests/test_pay.py) |
| Slow upstream, inside the timeout | first upstream call blocks on an event | Other requests get `200` meanwhile (the breaker lock is not held during the call); the slow call returns `200` | [`test_slow_upstream_does_not_block_other_requests`](../tests/test_faults.py) |
| Slow upstream answers after timeout | upstream that catches cancellation and returns late, `upstream_timeout_s=0.01` | Still returns `504` and counts as a breaker failure; after 3, the breaker opens | [`test_slow_upstream_answering_after_timeout_is_504_and_opens_breaker`](../tests/test_faults.py) |
| Slow call from before an outage finishes after recovery | slow call started while `CLOSED` finishes after `OPEN -> HALF_OPEN -> CLOSED` | Ignored by the recovered breaker: failure count stays `0` | [`test_slow_call_from_before_outage_does_not_corrupt_recovered_breaker`](../tests/test_breaker.py) |
| Many requests while half-open | 20 concurrent calls into a half-open breaker | Exactly one probe reaches the upstream; the rest get `CircuitOpen` | [`test_many_concurrent_requests_in_half_open_admit_exactly_one_probe`](../tests/test_breaker.py) |
| Client cancelled while breaker is closed | 5 upstream calls cancelled mid-flight while `CLOSED` | Breaker stays `CLOSED` with `0` failures; cancelled clients do not trip the breaker | [`test_cancelled_client_in_closed_state_does_not_open_breaker`](../tests/test_breaker.py) |
| Probe cancelled mid-call | probe task cancelled | Half-open is not stuck: the breaker reopens and admits the next probe after one cooldown | [`test_cancelled_probe_does_not_wedge_half_open`](../tests/test_breaker.py) |
| Duplicate request (retry) | same `Idempotency-Key` and body, twice | `201`, then `200` with `Idempotent-Replayed: true` and the same `payment_id`; one charge | [`test_retry_replays_without_second_charge`](../tests/test_pay.py) |
| Duplicate requests in parallel | 20 identical requests at once | One `201`, nineteen `200`, one charge | [`test_concurrent_identical_requests_execute_once`](../tests/test_pay.py) |
| Forged `X-Forwarded-For` through a proxy on the same host | real uvicorn with the proxy flag of the Dockerfile, six addresses from 127.0.0.1, `TRUST_PROXY` off | One bucket: five `200`, then `429`. With uvicorn's default every address got a bucket of its own | [`test_a_forged_forwarded_for_does_not_get_a_new_bucket`](../tests/test_server_command.py) |
| Proxy stops sending the visitor's address | `CLIENT_IP_HEADER` set, header missing, two copies through two internal addresses | `500` for both and no charge, instead of guessing an address and charging twice | [`test_payment_is_refused_when_the_proxy_sends_no_visitor_address`](../tests/test_pay.py) |
| Request cancelled while the provider has the charge | request cancelled after the money moved, before the answer | The charge runs to its end and is stored; the retry is a replay | [`test_a_charge_goes_on_when_its_request_is_cancelled`](../tests/test_promises.py) |
| Shutdown while a charge without a request runs | request cancelled, then the app stops | Shutdown waits until the result is stored | [`test_shutdown_waits_for_a_charge_whose_request_is_gone`](../tests/test_promises.py) |
| Lease ends before the save | the claim disappears from Redis during the charge | The result is saved if nobody took the key meanwhile | [`test_a_charge_that_outlived_its_lease_is_still_saved`](../tests/test_promises.py) |
| Slow charge finds its key taken at the save | lease ends during the charge, another request charges | Both answers are `201`; the possible double charge is an error line in the log | [`test_a_charge_whose_key_was_taken_is_logged`](../tests/test_promises.py) |
| Worker stands still while it claims a key | the answer to the claim arrives after the lease | The worker does not charge; it asks again and gets a replay | [`test_a_claim_whose_answer_came_too_late_does_not_charge`](../tests/test_promises.py) |
| Clocks of two workers differ by seconds when a key expires | record gone in Redis, its index entry still there | A new claim removes the old entry, so the entry cannot delete the claim | [`test_an_old_index_entry_does_not_delete_a_new_claim`](../tests/test_promises.py) |
| Any mix of duplicates, cancels, lost connections, dead workers and clock jumps | random histories, for both stores | The four promises of [PROMISES.md](PROMISES.md) hold | [`test_random_histories_keep_every_promise`](../tests/test_histories.py) |
| Same key, different body | key reused with another amount | `409`; no second charge | [`test_same_key_different_payload_is_409`](../tests/test_pay.py) |
| Retry after the key expired | fake clock +3600 s | Key is gone, so the retry charges again (documented 1 h TTL) | [`test_key_expires_after_ttl`](../tests/test_pay.py) |
| One client floods fresh keys | 100 keys from one IP | `429` after 50 open keys per client; another client's stored payment still replays | [`test_flood_from_one_ip_cannot_evict_another_clients_record`](../tests/test_pay.py) |
| One IPv6 visitor floods keys from new addresses | 30 keys from 30 addresses of one `/64`, cap 5 | The network counts as one client: `429` after the cap; the other client's payment still replays | [`test_flood_from_one_ipv6_network_cannot_evict_another_clients_record`](../tests/test_pay.py) |
| Search price too big for SQLite | `min_price` or `max_price` of 2^63 | `422`. Before the fix it was an `OverflowError` and a `500` | [`test_prices_too_big_for_sqlite_are_422`](../tests/test_query.py) |
| Body with a value that JSON cannot write back | `NaN`, `1e999`, half a surrogate pair, 1,500 nested lists | `422` without the input. Before the fix the answer about the bad input failed too: `500` | [`test_input_that_json_cannot_repeat_is_still_422`](../tests/test_security.py) |
| Client never finishes its body | headers, then nothing, half the JSON, or one byte at a time | `408` and `Connection: close` when the 10 s for the whole body are over; no charge | [`test_body_that_never_arrives_is_408`](../tests/test_security.py), [`test_a_dripping_body_gets_no_new_time_with_every_byte`](../tests/test_security.py) |
| Fresh keys in parallel | 20 keys at once, cap 5 | Exactly 5 succeed; the cap is counted before the charge awaits | [`test_parallel_fresh_keys_cannot_overshoot_the_per_client_cap`](../tests/test_pay.py) |
| Duplicate requests on two workers | `uvicorn --workers 2`, 40 keys × 8 identical requests | With `STATE_BACKEND=redis` every key gets one `201` and seven replays | [`test_two_workers_with_redis_charge_each_key_once`](../tests/test_workers.py) |
| Same, with the in-memory backend (negative control) | as above, `STATE_BACKEND=memory` | At least one key is charged twice: why the memory backend needs one worker | [`test_two_workers_with_memory_can_charge_a_key_twice`](../tests/test_workers.py) |
| Redis connection drops while a finished charge is saved | first save fails, before or after Redis ran it | Saving is retried, so the retry of the payment is a replay: one charge | [`test_connection_lost_after_the_charge_keeps_the_payment`](../tests/test_redis_shared.py) |
| Redis stays unreachable after a charge | stand-in for Redis that fails every save | Four tries, then `500`; the handler is not run again by the same request. After the 30 s lease a client's retry charges again (documented) | [`test_saving_gives_up_after_four_tries_and_never_charges_again`](../tests/test_redis_save.py) |
| Wall clock goes back during an SSE stream | `time.time` that loses an hour on every read, `STATE_BACKEND=redis` | The stream still ends at its TTL, because stream limits use `time.monotonic` | [`test_wall_clock_going_back_does_not_stretch_a_stream`](../tests/test_faults.py) |
| Malformed `baggage` and `tracestate` headers | 100 bad entries in one request, tracing on and off | Nothing extra is logged | [`test_trace_headers_cannot_write_into_the_log`](../tests/test_tracing.py) |
| Wall clock changes (NTP step, DST) | default app clock | The memory backend uses `time.monotonic`, which wall-clock changes don't move (Redis needs wall-clock time; see the clock-back rows) | [`test_default_clock_ignores_wall_clock_changes`](../tests/test_faults.py) |
| Clock goes back: rate limit | fake clock −3600 s after draining | No tokens are granted for negative time: `429`, `Retry-After: 1` | [`test_clock_going_back_does_not_refill_the_bucket`](../tests/test_faults.py) |
| Clock goes back: payment | fake clock −3600 s after a charge | The stored payment still replays; one charge | [`test_clock_going_back_keeps_the_payment_replayable`](../tests/test_faults.py) |
| Clock goes back: open breaker | fake clock −1000 s while open | `Retry-After` stays at most the 10 s cooldown, and the breaker probes 10 s later | [`test_clock_going_back_while_open_waits_at_most_one_cooldown`](../tests/test_faults.py) |

## Not covered here

- A real process killed mid-charge: the random histories cut a worker off from Redis in the middle
  of a charge, but no test kills an operating system process there.
- Redis unreachable with `STATE_BACKEND=redis`: seen by hand, not tested. Stateful endpoints
  and `/metrics` answer `500`; `/health` and `/chaos/query` answer `200`.
- A charge slower than 10 s with Redis can outlive its claim, and a retry could charge again.
  The histories contain such charges and accept the second one ([PROMISES.md](PROMISES.md)).
- A clock that goes back and then forward again refills the bucket for the whole gap,
  but never above capacity (5 tokens).
