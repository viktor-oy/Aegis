# Operations

Running Aegis day to day: repairing incidents with `aegis-cli`, what the Watchdog tells you, the
corrupt-FSM DLQ topic, and the logs.

## SRE Operations & Incident Management (How-To & Engineering Judgement)

### How-To: Resolving Incidents & Repairing Corrupt FSMs (`aegis-cli`)

> [!IMPORTANT]
> **Fully Qualified Worker IDs**
> The Control Plane tracks workers using their fully qualified Kubernetes identifiers (e.g., `namespace--podname`). You must use this fully qualified format (e.g., `aegis-system--aegis-agent-pxl65`) when providing the `<worker_id>` argument to the CLI.

The Makefile builds the SRE CLI and passes your arguments through.

By default, the CLI loads connection ports from `scripts/ports.json` by matching the `--usecase` flag (`local`, `intg-test`, or `scenario`; it defaults to `AEGIS_USECASE`, else `local`). To point the CLI at an external environment, pass `--etcd-urls` / `--kafka-brokers`, or set the `AEGIS_ETCD_ENDPOINTS` and `AEGIS_KAFKA_BROKERS` environment variables (the flags win).

**1. Production / SRE Operations (`make cli`)**
This compiles the binary into `bin/aegis` (if it doesn't already exist) and runs it:

> [!WARNING]
> **Resolve once the pipeline is done with the incident.** `aegis-cli` writes the state straight to Etcd without taking the FSM lock. If you resolve while the FSM consumer is in the middle of applying an event for the same incident, the two writes race and the last one wins.
>
> Late events after you've resolved are fine: once an FSM is `RESOLVED` or `HEALTHY`, the consumer ignores late `REPORT_GENERATED` and delivery-status events for it (`LATE_EVENT_IGNORED`).

```sh
# Default resolve: moves the FSM to RESOLVED. Refuses if there's a DLQ marker or the move isn't
# a legal transition (only SUSPECTED, DELIVERED and DELIVERY_FAILED go to RESOLVED).
make cli ARGS="resolve <worker_id> <error_type>"

# Fix corrupt FSM: needs a DLQ marker (or --force). Clears it, resets the FSM to HEALTHY without
# validating the transition, and publishes an aegis.cp.corrupt-fsm.repair audit event.
make cli ARGS="resolve <worker_id> <error_type> --fix-corrupt-fsm"

# Force: skips the transition check and the DLQ marker refusal, writes RESOLVED. Asks [y/N] first.
make cli ARGS="resolve <worker_id> <error_type> --force"

# Force a specific state (--state needs --force)
make cli ARGS="resolve <worker_id> <error_type> --force --state HEALTHY"

# Disaster recovery: --fix-corrupt-fsm + --force, back to HEALTHY. You type RESOLVE to confirm.
make cli ARGS="resolve <worker_id> <error_type> --fix-all"

# Run against a specific cluster (local, intg-test, or scenario) without manual port-forwarding:
make cli ARGS="resolve <worker_id> <error_type> --usecase scenario"

# Enable verbose/debug structured logging for the CLI (can also use AEGIS_DEBUG=1):
make cli ARGS="resolve <worker_id> <error_type> --verbose"
```

Every resolve also deletes the DLQ marker (if any) and any deferred `DELIVERED` for that incident. `--yes` skips the confirmation prompts, and `--non-interactive` switches to the structured log format, which is what you want in scripts.

*(You can also explicitly compile it once via `make cli-build` and run `./bin/aegis ...` manually if you prefer the raw binary UX).*

**2. Development (`make cli-dev`)**
During development, if you are actively editing the CLI source code in `services/control-plane/cmd/aegis-cli/main.go`, use the `cli-dev` target. It uses `go run` under the hood to ensure your changes are reflected immediately without compiling to `bin/aegis`:
```sh
make cli-dev ARGS="resolve <worker_id> <error_type> --force"
```

#### Engineering Judgement: Why Publish Repair Audit Events?
When `--fix-corrupt-fsm` (or `--fix-all`) repairs a corrupt FSM, the CLI also publishes an audit event to `aegis.cp.corrupt-fsm.dlq` (`event_type: "aegis.cp.corrupt-fsm.repair"`). Anything watching that topic sees the operator step in, without polling Etcd. A plain `resolve` or `--force` doesn't publish one.

### How-To: Configuring & Monitoring the Indefinite State Watchdog
Every Control Plane runs a background Watchdog that scans the FSM states it owns in Etcd every `AEGIS_FSM_WATCHDOG_INTERVAL_SECONDS`, looking for stuck incidents, corrupt DLQ markers and deferred events about to expire. (Why each CP only scans what it owns: [Watchdog Sharding](architecture.md#watchdog-sharding).)

```sh
# Configure watchdog scan interval (default: 300 seconds)
export AEGIS_FSM_WATCHDOG_INTERVAL_SECONDS=60
export AEGIS_FSM_WATCHDOG_STUCK_THRESHOLD_SECONDS=900

# Configure deferral window and scanning tolerance (optional)
# AEGIS_FSM_DEFERRAL_TTL_SECONDS defaults to the stuck threshold + 120s (1020s)
export AEGIS_FSM_DEFERRAL_TTL_SECONDS=1020
export AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS=120
```

- **Stuck Incident Detection**: If an FSM sits in any state other than `HEALTHY` or `RESOLVED` (so `DELIVERED` and `DELIVERY_FAILED` count too, until someone resolves them) for longer than `AEGIS_FSM_WATCHDOG_STUCK_THRESHOLD_SECONDS` (15m), the Watchdog logs a warning (`metric: "aegis_fsm_stuck_incident"`) and publishes an `aegis.cp.fsm_stuck_incident` alert to `aegis.cp.corrupt-fsm.dlq`.

#### Engineering Judgement: Purpose of "aegis_fsm_stuck_incident"
The point of `aegis_fsm_stuck_incident` is to surface hidden pipeline failures and split-brain scenarios early. A stuck incident usually indicates that a downstream asynchronous dependency (like the AI Composer, SMTP Sink, or a Kafka broker) silently dropped an event or timed out, or that a network partition caused the control-plane to lose track of the incident. Alerting on it gives SREs the exact `worker_id` and `error_type` needed to manually investigate the downstream systems or use `aegis-cli resolve` to unblock the state.

**The Watchdog re-publishes this alert to the Kafka DLQ topic** (`aegis.cp.corrupt-fsm.dlq`) on every scan for as long as the incident stays stuck, so it never goes quiet. SREs can inspect these alerts using Kafka UI tools (like `topicctl`, Redpanda Console, or AKHQ) to filter and trace exactly which state transitions are failing.
- **Corrupt Marker Alerting**: For every DLQ marker in Etcd, the Watchdog logs `metric: "aegis_fsm_corrupt_marker_detected"` and publishes an `aegis.cp.fsm_corrupt_marker` alert, on every scan.
- **Expiring Deferrals**: A deferred event with less than `AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS` left on its lease means `REPORT_GENERATED` never came. The Watchdog marks that FSM corrupt and deletes the stale deferral.
- **No-Auto-Resolve Policy**: The Watchdog never resolves an incident or clears a marker; that's a human call, and it keeps root causes visible. The one thing it writes is a corrupt marker for an expiring deferral.

## DLQ Log Compaction Semantics

`aegis.cp.corrupt-fsm.dlq` is the one compacted topic (`cleanup.policy: compact`). The rest, `aegis.report.delivery.dlq` included, are time-retained (`cleanup.policy: delete`). Its records are described in [kafka.md](../api/kafka.md#aegiscpcorrupt-fsmdlq).

### 1. Clean Section vs. Dirty Section
In compacted Kafka topics, log storage is logically divided across underlying closed segment files for each partition:
- **Clean Section**: Comprises the oldest closed segment files where the log cleaner has already scanned and merged records, retaining only the latest value for each distinct message key. Our producer keys every message by `worker_id`.
- **Dirty Section**: Comprises newer closed segment files containing uncompacted records awaiting cleaner processing.

```text
[Oldest Segments: Clean Section (Unique Keys)] | [Newer Segments: Dirty Section (Uncompacted)] | [Active Segment]
```

Four kinds of record land on this topic, all keyed by `worker_id`: the `aegis.cp.fsm_illegal_transition` alert from a rejected transition, the Watchdog's `aegis.cp.fsm_stuck_incident` and `aegis.cp.fsm_corrupt_marker` alerts (re-sent every scan), and the `aegis.cp.corrupt-fsm.repair` audit event from `aegis-cli`. Once compacted, the topic holds the latest of these per worker.

#### Engineering Judgement: Compaction Tuning
We configure custom compaction thresholds on `aegis.cp.corrupt-fsm.dlq` in `infra/kafka/topics.yaml`:
- `segment.ms: "60000"` and `min.compaction.lag.ms: "0"`: segments roll every minute and can be compacted straight away.
- `min.cleanable.dirty.ratio: "0.01"`: Triggers the background Kafka log cleaner as soon as 1% of closed segment log data is dirty. Operators inspecting the topic see a small, current view per worker instead of scanning historical noise.
- `delete.retention.ms: "60000"`: how long the cleaner keeps a tombstone (a null-value record) before removing it, at least 60s. Aegis itself doesn't publish null-value records; the `aegis-cli` repair event is an ordinary record.

## Logs

Every service logs to stdout in one format, through the shared loggers (`services/pkg/logger` for Go, `services/pkg/pylogger` for Python, `services/agent/src/log` for C++). Each line has a component, an event, a short message and key/value fields:

```text
YYYY-MM-DD HH:MM:SS.mmm [LEVEL] [instance_id] [COMPONENT] [EVENT] | msg="..." key="value"
```

`LOG_FORMAT=json` gives one JSON object per line instead. We pass correlation IDs across gRPC, Kafka, Composer, the Sinks, and even CP owner redirects so you never lose the thread.

There's no metrics exporter. The names you'd alert on (`aegis_fsm_illegal_transitions_total`, `aegis_fsm_stuck_incident`, `aegis_fsm_corrupt_marker_detected`) are a `metric` field on the matching log lines.
