# PRECURSOR AI

Predictive cloud reliability platform. This repository currently contains telemetry ingestion and a storage foundation. It does **not** yet predict, diagnose or remediate anything.
The first pilot application is the Lignin Research Portal (React / FastAPI / MongoDB Atlas / PyTorch).

## Scope (v0.1)

- Validated telemetry ingestion: `POST /api/v1/telemetry`
- Aggregate metrics summary: `GET /api/v1/telemetry/summary`
- Structured JSON logging, input validation, error handling, tests
- Per application/environment aggregation service (not yet wired into the API)
- Background ingestion pipeline with `disabled`, `memory` and `mongodb` storage, fed by the API

Not implemented yet (deliberately): ML prediction, RAG, agents,
`database_monitor.py`, `middleware.py`, `risk_engine/baseline.py` (these files are still empty placeholders).

## Important: data is in-memory

The collector keeps aggregate counters in process memory. **All data resets when the service restarts**,
and with multiple workers/processes each process has its own independent counters. Run a single worker
(the default) while this is in-memory.

## Privacy rules

- Only request *metadata* is accepted: application_id, timestamp, route, method, status code, duration, environment.
- Unknown fields are rejected, so request bodies, headers, passwords, tokens or personal data cannot be submitted.
- `route` must be a path or route template with **no query string or fragment** (`/api/samples/{sample_id}`, not `/api/samples/42?token=...`).
  Clients should send route templates rather than raw paths, so identifiers (e.g. emails in URLs) never reach PRECURSOR.
- The summary endpoint uses aggregate counters only. The storage pipeline persists individual events with these fields only: application_id, environment, timestamp, method, status_code, duration_ms, receive_time. Routes are never persisted or logged for accepted events.
- Validation errors never echo submitted values, and logs never contain submitted values from rejected requests.

## Telemetry event

```json
{
  "application_id": "lignin-portal",
  "timestamp": "2026-12-21T10:15:30Z",
  "route": "/api/lignin/samples/{sample_id}",
  "method": "GET",
  "status_code": 200,
  "duration_ms": 42.5,
  "environment": "production"
}
```

| Field | Rules |
|---|---|
| application_id | 1-64 chars: letters, digits, `.`, `_`, `-` |
| timestamp | ISO-8601 with timezone offset; not more than `PRECURSOR_MAX_FUTURE_SKEW_SECONDS` in the future; stored as UTC |
| route | starts with `/`, max 256 chars, no query string, fragment, whitespace or control characters |
| method | GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS (case-insensitive) |
| status_code | integer 100-599 |
| duration_ms | finite number, 0 to 3,600,000 |
| environment | 1-32 chars: lowercase letters, digits, `_`, `-` (input is lower-cased) |

Responses: `202 {"status": "accepted"}`, `422` validation error (location/message/type only),
`503 {"detail": "Telemetry ingestion unavailable"}` event not queued, `500` generic error.

Errors are 4xx (client) and 5xx (server) responses; `error_rate = total_errors / total_requests`.

## Storage pipeline

With storage enabled, `POST /api/v1/telemetry` queues each valid event and responds without waiting for the write.
`202` means the event was accepted, **not** that it is durably stored. If it cannot be queued (queue full, or ingestion
not running or not accepting), the response is `503`, the event is not counted, and it is lost unless the client retries.

The summary counts accepted events, so it can differ from what is stored. In `disabled` mode events are only counted.

| Mode | Behaviour |
|---|---|
| `disabled` (default) | No queue, no worker, nothing stored or counted |
| `memory` | Newest `PRECURSOR_MEMORY_MAX_RECORDS` records, oldest evicted first; lost on restart; no time-based expiry |
| `mongodb` | Writes to `<database>.telemetry_events` |

**Queue.** Bounded, in memory, one worker, one write attempt per event (no retries). A full queue drops new events.
**Queued events are lost if the process crashes or is killed.** Each process has its own queue.

**Counters** (internal, not exposed by the API): *stored* (write acknowledged), *failed* (known not stored),
*uncertain* (may have been stored, e.g. timeout or disconnect), *dropped* (queue full, submitted while not accepting,
or unsent when shutdown expired). Logs report error types only.

**Retention.** A TTL index on `receive_time` expires records after `PRECURSOR_RETENTION_DAYS`.
MongoDB removes expired documents periodically, so deletion is not instant.
Nothing is written until the index is confirmed; events handled meanwhile are counted as failed and are not replayed.
Index creation is retried at most every 5 seconds. If an index with different options exists (for example after
changing the retention period), writes stay blocked until you change it manually; nothing is altered or dropped
automatically.

**Removed index (not detected at runtime).** The index is checked only until it is first confirmed. If the index,
collection or database is removed while the service is running, later writes succeed **without expiry** and are
still counted as stored. Safeguards:

1. Restart the service after any manual change to the database. Startup creates the index again, and it then
   applies to records already in the collection, including expired ones, which MongoDB will delete.
2. Do not give the service account or routine users permission to drop indexes, collections or the database.
3. Check the index after maintenance:
   `mongosh --eval 'db.getSiblingDB("precursor").telemetry_events.getIndexes()'`
   (expect `receive_time_ttl` with the configured `expireAfterSeconds`).

There is no periodic health check yet.

**Shutdown.** Intake stops, the queue drains for up to `PRECURSOR_DRAIN_TIMEOUT_SECONDS`, unsent events are
counted as dropped, an interrupted write is counted as uncertain, then the MongoDB client is closed.

**Shutdown has no guaranteed deadline.** The worker is cancelled and awaited, and that wait has no time limit of
its own. The index task is cancelled and given 3 seconds; if it has not finished, it is left running. Closing the
client is also given 3 seconds, then cancelled and given up to 3 more. If an index or client limit is hit, the
service logs `storage_close_failed`, and **driver-managed tasks or connections may remain until the process exits**.
The client close is attempted once and is not retried. The drain and close limits are not a hard cap on total
shutdown time.

### Integration tests (opt-in)

```bash
PRECURSOR_TEST_MONGODB_URI=mongodb://127.0.0.1:27017 python -m pytest tests/test_mongodb_integration.py -v
```

Only localhost URIs are accepted. Each test creates a random `precursor_test_<hex>` database and drops only that one.
If a test run is killed, that database may remain.

## Setup

Requires Python 3.10+.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
cp .env.example .env               # optional
```

## Run

```bash
uvicorn app.main:app --reload --env-file .env
```

Interactive docs: http://127.0.0.1:8000/docs

```bash
curl -i -X POST http://127.0.0.1:8000/api/v1/telemetry \
  -H "Content-Type: application/json" \
  -d '{"application_id":"lignin-portal","timestamp":"2026-12-21T10:15:30Z","route":"/api/lignin/samples/{sample_id}","method":"GET","status_code":200,"duration_ms":42.5,"environment":"production"}'

curl http://127.0.0.1:8000/api/v1/telemetry/summary
```

## Test

```bash
python -m pytest
```

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `PRECURSOR_LOG_LEVEL` | `INFO` | DEBUG, INFO, WARNING, ERROR, CRITICAL |
| `PRECURSOR_LOG_FORMAT` | `json` | `json` or `text` |
| `PRECURSOR_MAX_FUTURE_SKEW_SECONDS` | `300` | Allowed clock skew for event timestamps |
| `PRECURSOR_STORAGE_MODE` | `disabled` | `disabled`, `memory`, `mongodb` |
| `PRECURSOR_MONGODB_URI` | none | Required in `mongodb` mode; may hold credentials, never logged |
| `PRECURSOR_MONGODB_DATABASE` | `precursor` | Database name |
| `PRECURSOR_MONGODB_TIMEOUT_MS` | `1000` | MongoDB operation timeout |
| `PRECURSOR_RETENTION_DAYS` | `30` | TTL retention |
| `PRECURSOR_QUEUE_CAPACITY` | `1000` | Maximum queued events |
| `PRECURSOR_DRAIN_TIMEOUT_SECONDS` | `5` | Shutdown drain limit |
| `PRECURSOR_MEMORY_MAX_RECORDS` | `10000` | Record limit in `memory` mode |
| `PRECURSOR_MAX_AGGREGATION_PAIRS` | `1000` | Aggregation pair limit (service not yet wired in) |
| `PRECURSOR_REQUIRE_REGISTRATION` | `false` | Validated but not yet enforced by the API |
| `PRECURSOR_REGISTERED_APPLICATIONS` | empty | Comma-separated IDs; required if registration is on |

Invalid values stop startup with a clear error.

## Known limitations

- No authentication on the ingestion endpoint; deploy it on a private network or behind a gateway until auth is added.
- Metrics are global: they are not yet split by `application_id`, `environment` or route.
- No request-size limit beyond what the server enforces; add one at the reverse proxy.
