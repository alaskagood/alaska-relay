# Alaska Relay

[![Tests](https://github.com/alaskagood/alaska-relay/actions/workflows/tests.yml/badge.svg)](https://github.com/alaskagood/alaska-relay/actions/workflows/tests.yml)

**A durable webhook outbox with an inspectable delivery history.**

Python 3.11+ · SQLite · zero runtime dependencies · early release

Store a JSON event before sending it. If the endpoint rate-limits you or temporarily fails, Relay keeps the event and schedules another attempt. Restarting the worker does not discard queued events.

## Quick start

```sh
python relay.py enqueue demo-001 examples/message.json
python relay.py status
```

These commands only enqueue and inspect. To actually send events, configure your own webhook destination:

```powershell
# PowerShell
$env:RELAY_WEBHOOK_URL = 'https://your-service.example/webhook'
python relay.py work --once
```

```sh
# Linux / macOS
export RELAY_WEBHOOK_URL='https://your-service.example/webhook'
python relay.py work
```

`--once` processes at most one due event. Without it, the worker continues polling. Use `--db path.sqlite3` before the subcommand to select a separate outbox. One database belongs to one destination; changing the environment variable redirects all pending events to the new destination.

## Delivery contract

| Result | Behavior |
| --- | --- |
| HTTP 2xx | Mark delivered |
| 408, 425, 429, 5xx, network error | Retry with exponential backoff |
| Retry-After header | Honor numeric seconds or HTTP date |
| Other HTTP response, including redirects | Mark failed |
| Eight unsuccessful attempts | Mark failed and retain event |
| Re-enqueue same ID and same JSON | No duplicate queue entry |
| Reuse ID with different JSON | Reject |

Attempt records contain event ID, timestamp, HTTP status, outcome and next due time in the SQLite `attempts` table. Destination URLs and response bodies are not written to logs or the database. Payloads **are stored unencrypted** in the local database; protect its access and backups.

### Important limits

- At-least-once delivery: a crash after remote acceptance but before commit can cause a duplicate. Receivers must implement idempotency; the `Idempotency-Key` header alone cannot guarantee it.
- Single destination, serial delivery, 10-second HTTP timeout. The database write lock is held during each send; this is for small outboxes, not high throughput.
- This is a CLI/library, not an HTTP ingest service or a drop-in Uptime Kuma integration. Your application calls `enqueue` or invokes the CLI.
- Payloads pass through unchanged. Use the schema your receiver expects. No automatic Discord payload conversion, body-based rate-limit parsing or cross-worker global rate limiter.
- No UI, authentication server, payload encryption or automatic replay of terminal failures in v0.1.
- Remote destinations require HTTPS. HTTP is allowed only for loopback testing. Redirects are not followed.

## Validation

```sh
python -m unittest -v
```

Tests cover durable storage, duplicate IDs, simulated 429 → 204 recovery, permanent failures, retry exhaustion, transaction rollback and a real local HTTP receiver. No tests contact Discord or send external messages.

## Why this exists

Uptime Kuma's community reports include [missing notifications (#7991)](https://github.com/louislam/uptime-kuma/issues/7991). A [user comment](https://github.com/louislam/uptime-kuma/issues/7991#issuecomment-6524584125) suggests checking concurrent notifications and HTTP 429 responses. Relay explores durable delivery as a focused standalone tool. It does not claim to reproduce or fix that upstream issue, or replace Uptime Kuma.

Original implementation; no upstream source copied. Maintained under the Alaska portfolio by [alaskagood](https://github.com/alaskagood).

## Contributing

Include the Python version, OS, a minimal payload without secrets, and expected versus actual behavior. Run the tests before submitting changes. Useful next steps: a replay command, queue metrics and endpoint-specific adapters.

MIT licensed. See [LICENSE](LICENSE).
