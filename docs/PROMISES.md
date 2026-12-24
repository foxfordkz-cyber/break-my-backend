# What `/chaos/pay` promises

Four promises, for the memory store and for Redis. `tests/histories.py` builds random histories
of payments and faults and checks these four after each one. The exceptions below are the only
ones that its checker accepts.

1. **At most one charge.** One client and one `Idempotency-Key` are charged at most once within
   the hour that the key lives.
2. **The same answer.** A repeat with the same payload gets the stored answer of the first
   payment. It never gets the answer to another payload, or `409` for a true repeat.
3. **No key blocks for ever.** When the faults stop, every open request ends and every key can be
   used again. With Redis that takes at most one lease, 30 s. A payment that never finished does
   not count towards the 50 keys of its client after that.
4. **No foreign answer.** A client never sees the answer of another client, even with the same key.

A client is one IPv4 address or one IPv6 `/64` network, the same as for the rate limit. Everybody
behind that address or in that network counts as one client.

## When one charge can become two

These are limits, not faults. Each of them needs the payment provider's own idempotency key to
close, because this service cannot know whether the money moved.

| What happens | Why the promise ends there |
| --- | --- |
| The key is older than one hour, or more than 10,000 newer ones pushed it out | The answer is deleted on purpose, so that the store stays small. A repeat is a new payment. One client can hold 50 keys, so 200 clients together can push out everybody else's. |
| The memory store's process ends | The answers live in that process. Two processes do not know about each other either, so the memory store needs exactly one worker. |
| Redis loses its data (a restart without persistence, `FLUSHALL`, a failover to a replica that lags) | The claim or the answer is gone, and a key without a record looks new. |
| A worker dies after the money moved and before the answer is saved | Nobody knows about the charge. The key is free after the 30 s lease. The other choice, a key that stays taken, would break promise 3. |
| The provider needs more than 10 s | A lease of 30 s is split in three: 10 s for the answer to the claim, 10 s for the charge, 10 s for the save. A slower charge can outlive the lease, and then another request may take the key. |
| Redis cannot be reached for all four tries of the save, or for 10 s | The money moved, but the answer could not be stored. The client gets `500`. |
| The clocks of two workers are more than one hour apart, or a clock jumps ahead by more than an hour | A key's age is measured with the clocks of the workers. To such a clock the key is expired. |

When a slow request finds at its save that another one has taken the key, it writes an error line
to the log (`chaos_api.payments`) with the payment, because the client may be charged twice and
both answers look like a normal `201`. The histories check that this line is never missing.

The charge function has one duty of its own: it may raise an error only if no money moved. After
an error the key is free, and a repeat charges. A timeout of a real provider is not such an error.

## What the checker does not cover

- The connection inside redis-py. The scripts run in a real Redis, but the test puts its own
  waiting points around each call: before Redis runs it and before the answer arrives.
- The limit of 10,000 keys. The histories use at most four keys.
- A save whose four tries all fail. The checker would accept a second charge then, but no history of
  the long run got there. `tests/test_redis_save.py` tests that case directly.
- More than two workers, and Redis with replicas.
- The HTTP layer. `tests/test_pay.py` and `tests/test_workers.py` send real requests.
