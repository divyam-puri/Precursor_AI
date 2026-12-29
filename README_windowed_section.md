## Time-windowed metrics

Accepted events are also aggregated into fixed time buckets per
`(application_id, environment)`, by server receive time. Defaults: 60-second
buckets, 120 per pair (119 elapsed plus the current one).

| Variable | Default | Range |
|---|---|---|
| `PRECURSOR_WINDOW_BUCKET_SECONDS` | 60 | 1-3600 |
| `PRECURSOR_WINDOW_BUCKET_COUNT` | 120 | 1-1440 |
| `PRECURSOR_MAX_AGGREGATION_PAIRS` | 1000 | 1 or more |

Interval status: `observed`, `no_events` (nothing recorded while the pair was
tracked) or `unavailable` (not yet tracked, or known loss). **`no_events` does
not mean the application was down.**

Loss (an ingestion 503 or a windowed analytics recording failure) is tracked per pair. A pair that sent nothing
during an outage of this service shows `no_events`. New pairs beyond the limit are
not tracked: `dropped_events` counts their accepted events, and warnings are logged
at the first drop, every 1000th, and with the total at shutdown.

Snapshots are available in process only (`app.state.windowed`); there is no HTTP
endpoint yet. Data is per process and resets on restart.
