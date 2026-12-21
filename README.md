# PRECURSOR AI

Predictive cloud reliability platform. This repository currently contains **Task 1: telemetry ingestion** only.
The first pilot application is the Lignin Research Portal (React / FastAPI / MongoDB Atlas / PyTorch).

## Scope (v0.1)

- Validated telemetry ingestion: `POST /api/v1/telemetry`
- Aggregate metrics summary: `GET /api/v1/telemetry/summary`
- Structured JSON logging, input validation, error handling, tests

Not implemented yet (deliberately): MongoDB or any external storage, ML prediction, RAG, agents,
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
- Only aggregate counters are stored; individual events are not retained.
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

Responses: `202 {"status": "accepted"}`, `422` validation error (location/message/type only), `500` generic error.

Errors are 4xx (client) and 5xx (server) responses; `error_rate = total_errors / total_requests`.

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

Invalid values stop startup with a clear error.

## Known limitations

- No authentication on the ingestion endpoint; deploy it on a private network or behind a gateway until auth is added.
- Metrics are global: they are not yet split by `application_id`, `environment` or route.
- No request-size limit beyond what the server enforces; add one at the reverse proxy.
