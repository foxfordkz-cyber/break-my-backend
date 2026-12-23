# Postmortem: one payment charged up to three times

This service is a demo lab. `/chaos/pay` simulates a charge: no real money and no real
customers were involved. The bug, the live service and the fix are real.

## Summary

`POST /chaos/pay` promises one charge per `Idempotency-Key`. On the live service, copies of one
payment sent at the same moment were charged two or three times. The app keeps keys per client
address, and on Render it read the wrong address: an internal one that changes between requests.
[PR #12](https://github.com/foxfordkz-cyber/break-my-backend/pull/12) fixed it on 2026-12-23.

## Impact

| Measured on the live service | Copies sent together | Result | Source |
| --- | --- | --- | --- |
| 22 Dec, before the fix | 6 series of 5 | charged twice in all 6 | local commit, not public |
| 23 Dec, before the fix | 5 series of 5 | two or three `201`s in all 5 | portfolio PR #9, first text |
| 23 Dec, after the fix | 5 series of 6 | one `201` and five replays in all 5 | PR #12 |

Rate limiting used the same address: one visitor had several buckets, and visitors behind the
same internal address shared one.

**Not known: how many visitors saw a double charge.** The charge counter lives in memory and is
lost on restart, nothing collects `/metrics`, and the app logs neither the key nor the address.

## How it was found

By sending parallel copies of one payment to the live service and counting the `201`s: on 22 Dec
(what prompted it is not recorded), and again on 23 Dec while checking the portfolio page that calls
this API. The first fix was not pushed, so the bug stayed live for about 22 more hours.

## Timeline

Times are UTC+5, from git, GitHub and the deploy records Render sends to GitHub.

| Time | Event |
| --- | --- |
| 17 Dec 13:50 | [PR #1](https://github.com/foxfordkz-cyber/break-my-backend/pull/1) merged. Its text says: "Not checked: how many `X-Forwarded-For` hops Render adds." |
| 17 Dec 13:57 | First version live. It already uses the last `X-Forwarded-For` entry. |
| 17 Dec 15:13 | README (`8db2de2`) lists "Client IP on Render (not verified yet)" as a known limit. |
| 17 Dec 16:08 | [PR #3](https://github.com/foxfordkz-cyber/break-my-backend/pull/3) adds `/debug/client-ip` and steps for checking the address by hand. |
| 17 Dec 18:26 | [PR #8](https://github.com/foxfordkz-cyber/break-my-backend/pull/8) adds `verify_deploy.py`. Its text says it was not run against the live service. |
| 22 Dec 16:34 | First recorded diagnosis, with a fix, in a local commit (`225a89d`) that was not pushed. |
| 23 Dec 14:51 | The bug is recorded again, in the first text of [portfolio PR #9](https://github.com/foxfordkz-cyber/foxfordkz-cyber.github.io/pull/9) (see its edit history). |
| 23 Dec 14:57 | PR #12 opened. CI passed at 14:58, merged at 15:00. |
| 23 Dec 15:01 | Fix live. |
| 23 Dec 15:02 | Live results added to PR #12: all 7 rows of `verify_deploy.py` pass. |
| 23 Dec 15:39 | Run again for this document: 6 of 6 rows pass, stream row skipped. |

**Not known: since when payments were charged twice.** The earliest possible time is 17 Dec 13:57,
about six days before the fix. That is the oldest deploy on record, and its code (`identity.py` and
`routers/pay.py` in `fb27fe4`) already put that address into the key. The first measurement is from
22 Dec; nothing recorded shows what Render sent before then.

## Root cause

Both copies come from one visitor with one key, `K`. The addresses are two of those seen on Render.

```text
copy 1 --> Cloudflare --> Render, 10.25.36.213 --> app looks up (10.25.36.213, K): new, charge
copy 2 --> Cloudflare --> Render, 10.29.87.5   --> app looks up (10.29.87.5, K):   new, charge
```

`client_ip()` took the last `X-Forwarded-For` entry, on the assumption that the proxy in front adds
the visitor's address last. On Render the last entry is Render's own. The lock is per pair of address
and key. It worked, but each copy had a different pair, so each took a different lock.

The copies do not have to be parallel. A later retry through another internal address was a new
payment too.

## Why the checks did not catch it

- **The race test used one address.** `test_concurrent_identical_requests_execute_once` sends 20
  copies from the same client address. It proves the lock, not the address. The load test
  (12,344 keys, no double charge) ran on loopback, and each client wrote its own address last.
- **The proxy test repeated the assumption.** `test_forwarded_for_is_used_only_when_proxy_is_trusted`
  builds a header with the visitor last. It proves what the code does, not what Render sends.
- **The deploy check had only passed locally.** There is no record of a run against the live
  service before the fix. It could also have missed the bug there: it sent two copies one after the
  other and never looked at the address, so it could pass if both came through the same one.
- **The risk was written down, but nothing enforced the check.** The README steps were manual, and
  there is no record that anyone ran them. The README expected visitors to *share* keys, not one
  visitor to be split into several.

## Fix

`Settings.client_ip_header` names a header that holds only the visitor's address. On Render it
defaults to `CF-Connecting-IP`. Cloudflare sets it and answered `403` to a request that already
carried one (tried on the live service, PR #12).

Alternatives, with the reasons given in the design notes, the README and the 22 Dec commit:

- **The first `X-Forwarded-For` entry.** The client writes it and could pick any identity.
- **One scope for everyone, without an address.** A visitor who reuses someone else's key would get
  that person's stored payment back.
- **`CF-Connecting-IP` whenever `TRUST_PROXY=1`**, as in the 22 Dec commit. Behind a proxy other than
  Cloudflare, a client could send that header itself.

## What prevents a repeat

- `test_retry_through_another_proxy_is_still_a_retry` sends one payment through changing internal
  addresses and expects one charge. Under the old rule the same requests give two.
- `test_client_ip_header_wins_over_forwarded_for` and `test_render_uses_the_cloudflare_header` pin
  which address is used, and that Render gets the right default.
- `verify_deploy.py` has a row "one address per visitor". It fails on several addresses or an
  internal one. `test_client_ip_must_be_one_public_address` tests it with the addresses from Render.

- After PR #12 a missing header would still have brought the bug back silently, through
  `X-Forwarded-For`. Since [PR #14](https://github.com/foxfordkz-cyber/break-my-backend/pull/14),
  merged the same day, payments and rate limiting answer `500` instead.

The tests replay what Render sent in December 2026. Only the deploy check can notice a change there.

## Still open

- **The deploy check runs only by hand.** Render deploys every merge to `main`, and nothing starts
  `verify_deploy.py` afterwards. It also sends no forged address; that was tried by hand for PR #12.
- **An address is not an identity.** A retry after moving from Wi-Fi to mobile data is charged again.
  Fixing that needs an account or a client token, which this demo does not have.
- **No alert would fire.** Nothing scrapes the live service, and [SLO 3](SLO.md) counts every `201` as
  good, so a double charge looks like two successes.
