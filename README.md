# RelayBench

> AI-assisted portfolio prototype; uses synthetic examples only.

**A durable webhook delivery queue that demonstrates what happens when the receiver fails.**
A Python CLI persists events and attempts in SQLite, workers send HMAC-signed HTTP requests, and the demo receiver deliberately returns `503` before accepting the retry. All sample events are synthetic. This is a localhost engineering lab, not a hosted service.

## Try it

Python 3.11+; no packages, accounts, or keys needed for the demo.

```sh
python relaybench.py --db demo.sqlite demo
python relaybench.py --db demo.sqlite status
python -m unittest -v
```

The demo runs against a real loopback HTTP server on an ephemeral port. Observe these three signals:

| Signal | Expected result |
| --- | --- |
| Attempt 1 | `503` → `transient_failure` |
| Attempt 2 | `204` → `accepted` |
| Final state and side effects | `delivered`, one receiver side effect |

Use a fresh filename per demo run; the demo rejects a nonempty database. The demo advances the scheduler's clock instead of sleeping, but the requests, signatures, and SQLite writes are real.

### Run separate processes

Give the receiver and each worker the same `RELAYBENCH_SECRET` environment variable (at least 32 bytes; for this localhost-only demo use a newly generated value). Run the following in separate shells with that value set:

```sh
# Shell 1: receiver deliberately fails the first valid request.
python relaybench.py receiver --fail-first 1

# Shell 2: worker polls SQLite every 250 ms when idle.
python relaybench.py worker

# Shell 3: enqueue a synthetic event or inspect progress.
python relaybench.py enqueue invoice-42 '{"type":"invoice.paid","amount_cents":4200}'
python relaybench.py status
```

PowerShell users can run the built-in demo the same way; for the three-process example, use a JSON-quoting method appropriate for your shell. Never commit a secret or a database file.

## Architecture

```text
 enqueue CLI ──BEGIN IMMEDIATE──▶ SQLite deliveries + attempt history
                                     │
                              atomic claim + lease
                                     ▼
                                 worker tick
                                     │ HTTP POST + HMAC
                                     ▼
                               local demo receiver
                                     │ status
                                     ▼
                         fenced completion → retry/delivered/dead
```

- **Queue:** Event IDs are idempotency keys. Equal IDs with the same canonical JSON bytes are a no-op; conflicting data is rejected. Input is bounded to 64 KiB. SQLite runs in WAL mode.
- **Worker:** Claims are serialized with SQLite write transactions. HTTP happens outside the transaction. A random lease token and expiry fence stale completions. On the next poll, expired work is recorded and retried or dead-lettered. Four attempts are allowed by default.
- **Retry policy:** Network errors, HTTP 429 and 5xx retry with capped exponential backoff; other non-2xx statuses become terminal. A successful 2xx completes delivery. Requests do not follow redirects.
- **Signing:** HMAC-SHA256 signs a version marker, timestamp, event ID, and exact body bytes. The receiver checks a five-minute freshness window and compares the tag in constant time. Duplicate receiver-side effects are avoided in-process using an event-ID/digest registry.
- **Destination:** Only `127.0.0.1` on a CLI-operator-selected port and a fixed route. Events cannot choose or change a URL. All commands target one receiver per queue.

## Trade-offs worth discussing

**At-least-once, not exactly-once.** A receiver can accept a request just before the worker dies. A replacement worker can resend it. A real receiver needs durable idempotency atomic with the business write; this receiver only demonstrates that behavior in memory.

**SQLite keeps the demo inspectable.** Claims are write-serialized. For multiple machines, consider a shared queue or database with row-level claims and a production receiver. A dead-letter alert, retention policy, metrics, and an audited redrive workflow are not implemented.

**Retry and trust limits.** Production integrations need authenticated admission, TLS, secret rotation, destination provisioning, jitter, `Retry-After`, durable receiver deduplication, and a hard end-to-end request deadline. The worker's HTTP socket timeout alone is not a hard deadline for streaming or a peer that dribbles bytes. This lab uses loopback only.

## Tests

CI checks Python 3.11–3.13. Tests cover real HTTP failure and recovery, stale-lease fencing, crash recovery, permanent and exhausted failures, enqueue idempotency, concurrent claims and enqueue, and signature tamper and freshness checks.
