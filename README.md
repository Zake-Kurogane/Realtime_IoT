## Features

- **Data ingestion:** simulated generator or file/stdin stream; robust JSON parsing with graceful handling of malformed data.
- **Performance:** targets \>= 1000 events/sec with \<100ms per-event processing on a single process.
- **Real-time analysis:**
  - **Temperature anomalies:** sudden jumps (\>5°C in 2min), and out-of-range persistence (outside 18–26°C for \>10min).
  - **Motion:** stuck sensor (no movement \>30min during 9–17h) and after-hours motion (\>=22:00, weekdays).
  - **Cross-sensor correlation:** poor air quality + recent motion -> CRITICAL; simple comfort index from temperature+humidity.
- **Alerts:** INFO/WARNING/CRITICAL, per-sensor rate limiting (1 alert/5min), location-based aggregation.
- **State management:** rolling windows per sensor, sensor health (last seen, failure count), location snapshots, JSON persistence on clean shutdown and restore on start.
- **Configuration:** all thresholds in `config.yaml`.
- **Graceful shutdown:** persists important state (`processor_state.json`).

## Quick Start

> Requires Python 3.9+

```bash
cd realtime_iot_challenge
pip install pyyaml
# Run with the built-in simulator for 20 seconds (see config)
python main.py --simulate --duration 20
```

You should see occasional JSON-like alert lines printed to stdout and a final throughput summary.

### Use with a pre-recorded file

```bash
python main.py --config config.yaml --simulate  # default simulated
python main.py --config config.yaml --file sample_events.ndjson
# or
cat sample_events.ndjson | python main.py --config config.yaml
```

## Configuration

All tunables live in `config.yaml`, including business hours, thresholds, aggregation window, rate limiting, and generator parameters.

## Performance Analysis (fill in on your machine)

- **Throughput achieved:** _e.g., 50,000 events/sec synthetic; 2,000 ev/s with generator pause_
- **Latency:** Most events processed in \< 1 ms; algorithmic checks run in O(1) average due to deques/hash maps.
- **Memory:** Per-sensor rolling window is capped by a 15-minute horizon; for K sensors with R readings/minute, memory is O(K·R·15).
- **Bottlenecks:** Python print I/O for alerts; JSON parse/serialize; sleep-based generator to target real-time rates; GIL.
- **Scale to 100× sensors:**
  - Move to asyncio or multiprocessing with partitioned queues (by location/floor) and shared-nothing workers.
  - Offload alert sink to non-blocking queue with batched output or logging framework.
  - Use a compiled JSON parser (or msgpack), and vectorized checks for hot paths.
  - For persistence/HA, store state in Redis/RocksDB; use Kafka for ingestion, Flink/Spark Structured Streaming for production.

## Design Decisions

### Algorithms
- **Temperature sudden jump:** track a deque of (ts, value) over a 2-minute window; check |Δ| > 5°C against earliest readings — O(W) worst case but small due to constant window; short-circuit on first match.
- **Out-of-range persistence:** mark timestamp when first observed out-of-range; emit warning if duration exceeds threshold.
- **Motion patterns:** keep `last_motion_detect_ms`; check business hours; detect stuck if `now - last` exceeds 30min.
- **Correlation:**
  - **Air quality + motion:** keep latest per location; CRITICAL if poor AQ and motion seen within last 2 minutes.
  - **Comfort index:** simple function of temp & humidity; INFO if above threshold.

### Data Structures
- Per-sensor **hash map** → `SensorWindow` with a **deque** for recent readings (time-capped), O(1) average updates.
- Per-location **hash map** for latest values per sensor type → O(1) lookups for correlation.
- Alert **rate limiting** uses a dict keyed by sensor+type+level.
- Alert **aggregation** buckets by location with a small time window.

### Time vs Space
- Favor O(1) updates and constant-size windows to bound memory. Deques allow cheap head pruning by timestamp.

### State Management
- **Persistence:** JSON file on shutdown; restore on start.
- **Memory:** 15-minute windows per sensor; prune on each insert by timestamp.
- **Restart:** Restored state re-enables long-horizon checks (e.g., out-of-range timers) and correlation continuity.

### Edge Cases
- **Malformed/heartbeat events:** ignore or increment failure count (no crash).
- **Out-of-order/clock skew:** window pruning is timestamp-based; slight skew tolerated since checks use ranges (minutes).
- **Sensor failures/recovery:** generator simulates disconnects; processor tracks `failure_count` and `last_seen_ms`.
- **Overload:** backpressure via OS pipes; in production use bounded queues + drop/degenerate to sampling.

### Real-world Considerations
- **Deployment:** containerize; run multiple workers behind Kafka; state in Redis; metrics & dashboards via Prometheus/Grafana.
- **Monitoring:** ingest lag, per-sensor last-seen, alert rates, queue depth, memory growth; export via `prometheus_client`.
- **Schema evolution:** version fields in events; default/ignore unknown; keep translation layer at ingress.

## Files

- `main.py` – entry point (simulate or stream from file/stdin)
- `generator.py` – realistic simulator with noise, spikes, failures
- `processor.py` – detection, correlation, alerting, aggregation, rate limiting, state persistence
- `state.py` – rolling windows & persistence helpers
- `alerts.py` – alert models and sinks
- `config.yaml` – thresholds and knobs
- `quick_benchmark.py` – fast synthetic benchmark

---

