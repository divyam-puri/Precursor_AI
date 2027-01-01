# PRECURSOR AI

A cloud reliability platform in early development. This repository currently contains telemetry ingestion, a storage foundation, windowed metrics and a statistical anomaly detector. It does **not** forecast, diagnose or remediate anything, and it is **not production-ready**.
The first pilot application is the Lignin Research Portal (React / FastAPI / MongoDB Atlas / PyTorch).

## Scope (v0.1)

- Validated telemetry ingestion: `POST /api/v1/telemetry`
- Aggregate metrics summary: `GET /api/v1/telemetry/summary`
- Structured JSON logging, input validation, error handling, tests
- Per application/environment aggregation service (not yet wired into the API)
- Background ingestion pipeline with `disabled`, `memory` and `mongodb` storage, fed by the API
- Time-windowed metrics per application/environment, fed by the API
- Baseline and anomaly detection, with an internal assessment service and an optional periodic scheduler (off by default; no API)

Not implemented yet (deliberately): ML prediction, RAG, agents,
`database_monitor.py`, `middleware.py` (these files are still empty placeholders), alerting and heartbeats.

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

## Time-windowed metrics

Accepted events are aggregated into fixed time buckets per `(application_id, environment)`, by server receive time.

| Variable | Default | Range |
|---|---|---|
| `PRECURSOR_WINDOW_BUCKET_SECONDS` | `60` | 1-3600 |
| `PRECURSOR_WINDOW_BUCKET_COUNT` | `120` | 1-1440 (including the open bucket) |
| `PRECURSOR_MAX_AGGREGATION_PAIRS` | `1000` | 1 or more |

Bucket status is `observed`, `no_events` (tracked, nothing recorded) or `unavailable` (not yet tracked, or known
loss). **`no_events` does not mean the application was down.** A pair is removed once its newest data or loss marker
leaves the window, between `bucket_count - 1` and `bucket_count` bucket lengths later. New pairs beyond the limit are
not tracked. A snapshot always holds exactly `bucket_count` buckets.

## Anomaly detection

`app.risk_engine.detector.assess(application_id, environment, snapshot, policy)` judges the latest complete
"target" buckets of one pair. It is deterministic and keeps no state. The policy is `Settings.detector`.

Internal code can assess the collected telemetry of one pair with
`app.services.assessment.assess_pair(collector, policy, application_id, environment)`. In a running app, the inputs
are `app.state.windowed` and `app.state.detector_policy`. The only caller in the running app is the optional periodic
scheduler below; there is no endpoint or alert.

### Periodic assessment

`PRECURSOR_ASSESSMENT_INTERVAL_SECONDS` sets the wait between assessment cycles. It is an integer from `0` to `3600`;
the default, `0`, disables the scheduler. Invalid values stop startup.

To enable it, set a value from `1` to `3600` in `.env` (loaded with `--env-file .env`) or in the process environment,
then restart:

```bash
PRECURSOR_ASSESSMENT_INTERVAL_SECONDS=60 uvicorn app.main:app
```

**Scheduling.** Each application process starts at most one scheduler task, with the application. Every cycle assesses
all `(application_id, environment)` pairs the windowed collector is tracking when the cycle starts. The first cycle
runs one interval after startup, and each later one an interval after the previous cycle ends, so cycles do not overlap.
At shutdown the task is cancelled and an unfinished cycle is discarded.

**Run a single worker.** With several workers or replicas, each process runs its own scheduler over only the telemetry
it received, so baselines and verdicts are partial and can be wrong. This is not detected or enforced.

**Results.** Only the latest completed cycle is held, in process memory; each completed cycle replaces the one before.
A pair whose assessment raised has no result in that cycle. If the pairs cannot be listed, the held results are cleared.
All results are lost on restart. There is **no public assessment API, no alerting and no persistent assessment
storage** yet.

**Logging.**

| Event | Level | When |
|---|---|---|
| `assessment_scheduler_started` | `INFO` | The scheduler started |
| `assessment_cycle` | `INFO` | A cycle completed, even with no pairs: `pairs`, count per `states`, `failures`, `duration_ms` |
| `assessment_failed` | `ERROR` | Listing pairs or assessing one failed: `stage`, `error_type`, `total` |
| `assessment_scheduler_start_failed` | `ERROR` | The scheduler could not start; the application runs without it |
| `assessment_scheduler_not_running` | `ERROR` | The task had already ended when shutdown reached it |
| `assessment_scheduler_stop_failed` | `ERROR` | Stopping the scheduler failed; shutdown continues |

`assessment_failed` is logged on the first failure of each stage and error type, then every 100th. These events carry
the exception type, not its message. `PRECURSOR_LOG_LEVEL` above `INFO` hides the two `INFO` events.

**All statistical thresholds are initial heuristics. They are not validated predictive models or statistical
guarantees.** A result says what is unusual, not why, and predicts nothing.

### States and precedence

The first matching row wins. Rows 1-5 produce no signal verdicts.

| # | Condition | State | Reason code |
|---|---|---|---|
| 1 | No snapshot | `telemetry_unavailable` | `not_tracked` |
| 2 | Window cannot hold the target buckets | `insufficient_data` | `window_capacity_too_small` |
| 3 | Telemetry lost in any target | `telemetry_loss` | `telemetry_loss` |
| 4 | Any target unavailable or not fully observed | `telemetry_unavailable` | `target_incomplete` |
| 5 | All targets have no events | `no_traffic` | `no_events` |
| 6 | Any signal has a sustained anomaly | `anomaly` | `sustained_anomaly` |
| 7 | All three signals are normal | `normal` | `all_signals_normal` |
| 8 | Anything else | `insufficient_data` | see below |

For row 8 the code is the first that applies to any signal: `silent_target_bucket`, `window_capacity_too_small`,
`insufficient_history`, `breach_pending`, otherwise `signals_not_evaluable`.

`telemetry_unavailable` says nothing about whether the application is up. No snapshot can mean never seen, expired,
service restarted, rejected at the pair limit or a wrong ID.

### Signal reason codes

Signals are `latency`, `errors` (5xx; 4xx is not judged) and `volume`.

| State | Reason code | Meaning |
|---|---|---|
| `anomaly` | `latency_high` | Bucket mean latency is high in all targets |
| `anomaly` | `error_severe` | Severe 5xx rule met in all targets |
| `anomaly` | `error_relative` | 5xx rate breaches in all targets, not all of them severely |
| `anomaly` | `volume_spike` / `volume_drop` | Same direction in all targets |
| `normal` | `within_thresholds` | No target breached and the signal could be evaluated (see the drop exception below) |
| `insufficient_data` | `silent_target_bucket` | Some targets have no events |
| `insufficient_data` | `window_capacity_too_small` | The configured window can never hold a baseline |
| `insufficient_data` | `insufficient_history` | Too few reference buckets qualify so far |
| `insufficient_data` | `low_baseline_volume` | Reference median volume is below `MIN_REQUESTS` |
| `insufficient_data` | `low_request_count` | A target has fewer than `MIN_REQUESTS` requests (latency, errors) |
| `insufficient_data` | `breach_pending` | A breach is not sustained across all targets |

A breach that is not sustained is never `normal`. `breach_pending=True` stays on the signal even when another code
explains why there is no verdict.

### Buckets and baseline

With `C` buckets, `K` targets and `G` gap buckets: the last bucket is open and never judged, the `K` before it are
targets, the `G` before those are skipped, and everything earlier is a reference candidate.

A reference bucket qualifies only if it is fully observed, loss-free and has events. Latency and errors also need
`MIN_REQUESTS` requests in the bucket. Each signal needs `MIN_HISTORY` qualifying buckets. The baseline is the median,
with MAD (median absolute deviation) as spread.

### Formulas

`m` is the reference median, `K`-target rules must hold in **every** target.

```
latency  x = bucket mean ms,  s = max(1.4826 * MAD, 1)
         (x - m) / s >  LATENCY_Z
         and x - m   >= LATENCY_MIN_DELTA_MS
         and x       >= LATENCY_MIN_RATIO * m

errors   e = 5xx count, n = requests, p = e / n
         severe:    e >= ERROR_SEVERE_MIN_COUNT and p >= ERROR_SEVERE_RATE
         relative:  n >= MIN_REQUESTS and e >= ERROR_MIN_COUNT
                    and p - p0 >= max(ERROR_MIN_DELTA, 3 * sqrt(p0 * (1 - p0) / n))
                    where p0 = max(median of reference 5xx rates, 0.01)

volume   r = requests in bucket,  s = max(1.4826 * MAD, sqrt(m)),  requires m >= MIN_REQUESTS
         spike: (r - m) / s >  VOLUME_Z and r >= VOLUME_SPIKE_RATIO * m
         drop:  (r - m) / s < -VOLUME_Z and r <= VOLUME_DROP_RATIO * m
                and active_fraction >= MIN_ACTIVE_FRACTION
```

Z comparisons are strict; the others include the boundary (with a `1e-9` rounding tolerance).

**Severe 5xx** needs no baseline, so it works during warm-up and when the window is too small for a baseline. It still
needs complete, loss-free targets. Without a baseline, not meeting it gives `insufficient_data`, never `normal`.

**Volume drops with intermittent traffic.** `active_fraction` is the share of fully observed, loss-free reference
candidates that had events, ignoring a trailing silent run. Below `MIN_ACTIVE_FRACTION`, **volume drops are not
evaluated**. The volume signal, and the overall result, can still be `normal`; **this is not evidence that traffic is
healthy.** Both the volume signal reason and the overall reason say that drops were not evaluated.

### Telemetry loss and silence

Lost telemetry in a target withholds every verdict, including severe 5xx; partial counts are kept as evidence.
Missing data is never read as zero traffic or normal behaviour. Lost buckets are left out of baselines.

For `no_traffic`, `unexpected_silence` is `true` (at least `MIN_HISTORY` qualifying buckets, median of at least
`MIN_REQUESTS`, and active fraction of at least `MIN_ACTIVE_FRACTION`), `false` (enough history, but not steady
traffic) or `null` (not enough history). It is not an outage verdict: idle traffic, an outage and failed delivery look
the same. Reliable outage detection needs an independent heartbeat.

### Configuration

Each variable is `PRECURSOR_DETECT_` plus the name below. Invalid values stop startup.

| Name | Default | Valid values | Meaning |
|---|---|---|---|
| `TARGET_BUCKETS` | `2` | integer >= 1 | Complete buckets that must all breach |
| `GAP_BUCKETS` | `5` | integer >= 0 | Buckets skipped between reference and targets |
| `MIN_HISTORY` | `30` | integer >= 5 | Qualifying reference buckets needed |
| `MIN_REQUESTS` | `20` | integer >= 1 | Per-bucket sample floor and volume median floor |
| `LATENCY_Z` | `3.5` | > 0 | Latency robust z threshold |
| `LATENCY_MIN_DELTA_MS` | `100` | >= 0 | Minimum latency increase |
| `LATENCY_MIN_RATIO` | `1.5` | >= 1 | Minimum latency multiple |
| `ERROR_MIN_COUNT` | `5` | integer >= 1 | Minimum 5xx count, relative rule |
| `ERROR_MIN_DELTA` | `0.05` | (0, 1] | Minimum rate increase |
| `ERROR_SEVERE_MIN_COUNT` | `5` | integer >= 1 | Minimum 5xx count, severe rule |
| `ERROR_SEVERE_RATE` | `0.50` | (0, 1] | Severe 5xx rate |
| `VOLUME_Z` | `4` | > 0 | Volume robust z threshold |
| `VOLUME_SPIKE_RATIO` | `2` | > 1 | Spike multiple of the median |
| `VOLUME_DROP_RATIO` | `0.5` | (0, 1) | Drop fraction of the median |
| `MIN_ACTIVE_FRACTION` | `0.90` | (0, 1] | Steadiness needed for drops and unexpected silence |

### Window capacity and warm-up

Baselines need `bucket_count >= MIN_HISTORY + GAP_BUCKETS + TARGET_BUCKETS + 1` (38 by default). A smaller window
never stops startup or ingestion: baseline signals report `window_capacity_too_small`, and severe 5xx still works if
the window holds `TARGET_BUCKETS + 1` buckets. At exactly the minimum, every reference candidate must qualify.

With defaults and 60-second buckets, steady traffic gets its first baseline-backed result about 37-38 minutes after
the first event; 300-second buckets take about 3 hours. The severe rule can fire in the fourth bucket. Restart or pair
expiry starts warm-up again.

### Detection limitations

- A long incident can become the baseline and then read as `normal`.
- At most `bucket_count` buckets of history (2 hours by default); no daily or weekly seasonality.
- Latency uses bucket means, not percentiles, and mixes all routes.
- A single-bucket spike is reported only as `breach_pending`.
- Applications below `MIN_REQUESTS` per bucket mostly get `insufficient_data`.
- During long silence, `unexpected_silence` can turn `null` (after about 90 silent buckets with full default history),
  then the pair expires. Neither means recovery.
- Telemetry that never reaches the service is invisible and looks like no traffic.
- Ingestion is unauthenticated, so false events can distort baselines.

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
| `PRECURSOR_MAX_AGGREGATION_PAIRS` | `1000` | Pair limit for windowed metrics |
| `PRECURSOR_REQUIRE_REGISTRATION` | `false` | Validated but not yet enforced by the API |
| `PRECURSOR_REGISTERED_APPLICATIONS` | empty | Comma-separated IDs; required if registration is on |
| `PRECURSOR_ASSESSMENT_INTERVAL_SECONDS` | `0` | Periodic assessment interval, 0-3600; 0 disables. Single worker only |

Window and detection variables are listed under Time-windowed metrics and Anomaly detection.

Invalid values stop startup with a clear error.

## Known limitations

- No authentication on the ingestion endpoint; deploy it on a private network or behind a gateway until auth is added.
- The summary endpoint is global. Windowed metrics are split by application and environment (not route) and have no endpoint.
- No request-size limit beyond what the server enforces; add one at the reverse proxy.
