# aegis-control-plane

The Go brains. Handles ownership, ingestion, failure detection, incident locks, diagnostics, and
Kafka publication. Telemetry goes through a bounded queue to a pool of workers, so ingest uses
every core. It never calls the LLM, SMTP or the file system; that's the Composer's and the Sinks'
side of Kafka.

How the ring, the FSM and the Watchdog fit together is in
[docs/guides/architecture.md](../../docs/guides/architecture.md). Running `aegis-cli` is in
[docs/guides/operations.md](../../docs/guides/operations.md).

## Layout

```
main.go              wiring, env config, gRPC server, consumer loops
cmd/aegis-cli/       the SRE CLI (resolve, repair corrupt FSMs)
internal/
  hashring/          consistent hash ring with virtual nodes
  membership/        Etcd leases, locks, FSM state, deferrals, DLQ markers
  server/            gRPC ingest, owner redirects, the telemetry queue
  heartbeat/         deadline min-heap for missed heartbeats
  detection/         the failure rules
  incident/          incident manager, FSM consumer, transitions, Watchdog
  kafka/             envelope + producer
  state/             shared types
```

## Failure rules

Rules run in this order on every sample and the first match wins (`internal/detection/rules.go`,
defaults in `DefaultRules`). `missed_heartbeat` comes from the expiry heap, not from a sample.

| Rule | Severity | Fires when |
|---|---|---|
| `synthetic_failure` | critical | the agent reports a synthetic failure flag other than `normal` |
| `gpu_lost` | critical | a GPU fell off the bus |
| `silent_data_corruption` | critical | see [the agent's SDC section](../agent/README.md#silent-data-corruption) |
| `model_unhealthy` | critical | the model server health check says unhealthy |
| `gpu_overheat` | critical | ≥ 85 °C on the same GPU for 3 samples |
| `vram_pressure` | warning | ≥ 92% VRAM on the same GPU for 3 samples |
| `ecc_burst` | critical | +8 uncorrected ECC errors on one GPU within the window |
| `latency_spike` | warning | ≥ 2500 ms inference latency for 3 samples |
| `missed_heartbeat` | critical | no sample before the worker's deadline (`AEGIS_HEARTBEAT_EXPIRY_SECONDS`) |

## Configuration

Required: `AEGIS_CP_ID`, `AEGIS_CP_ADDRESS` (what other CPs hand out as the redirect hint),
`AEGIS_GRPC_ADDRESS` (where this CP listens) and `AEGIS_KAFKA_BROKERS`. Optional:
`AEGIS_ETCD_ENDPOINTS` (default `http://localhost:2379`), `AEGIS_MEMBERSHIP_INTERVAL` (`10s`),
`AEGIS_FSM_GROUP_ID` (`aegis-cp-fsm-group`) and `AEGIS_GRPC_MAX_MSG_SIZE` (in bytes, for accepting
large diagnostic payloads). Then:

- **`AEGIS_DEBUG`**: (Control Plane, Sink, Composer, Agent) Set to `true` to enable verbose `DEBUG` level structured logging; the Control Plane also takes `1`. Default is `false`. With `true` (not `1`) the Control Plane also turns on gRPC server reflection.
- **`AEGIS_TRACE_FILE`**: (Control Plane) If set, the process writes a Go execution trace (`runtime/trace`) to that path until it exits. Unset by default.
- **`AEGIS_INCIDENT_ID_TUMBLING_WINDOW`**: (Control Plane) Defines the size of the tumbling time window for deterministic incident deduplication (e.g. `1m`, `5s`). Default is `1m`.
- **`AEGIS_QUEUE_SIZE`**: (Control Plane) Size of the telemetry queue in front of the ingest workers. Default is `256` (zero or a negative value gives 64).
- **`AEGIS_HEARTBEAT_EXPIRY_SECONDS`**: (Control Plane) Default is `15`. CP expiry seconds must be far greater than the agent's interval (`AEGIS_HEARTBEAT_INTERVAL_SECONDS`, default `5`) to accommodate various delays (e.g., network latency, compute delays, and agent pod/container(a DaemonSet) restarts by the Kubernetes cluster manager) in order to avoid a `missed_heartbeat` incident storm. The Helm values ship `30` against an agent interval of `15`.
- **`AEGIS_FSM_WATCHDOG_INTERVAL_SECONDS`**: (Control Plane) How often the Watchdog scans. Default is `300`.
- **`AEGIS_FSM_WATCHDOG_STUCK_THRESHOLD_SECONDS`**: (Control Plane) Time in seconds before an incident state is considered stuck by the watchdog. Default is `900` (15m), in code and in the Helm values.
- **`AEGIS_FSM_DEFERRAL_TTL_SECONDS`**: (Control Plane) Lease, in seconds, on a deferred out-of-order event. Default is the stuck threshold plus 120s, so `1020`.
- **`AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS`**: (Control Plane) How close to expiry (in seconds) a deferred event has to be for the Watchdog to mark its FSM corrupt. Default is `120`.

### Heartbeat Tolerance & Network Jitter

The Agent ping interval (`AEGIS_HEARTBEAT_INTERVAL_SECONDS`) and the Control Plane expiry window (`AEGIS_HEARTBEAT_EXPIRY_SECONDS`, Helm `controlPlane.heartbeatExpirySeconds`) are separate knobs on purpose.

> [!WARNING]
> The Control Plane's heartbeat expiry must **ALWAYS** be configured significantly higher (e.g. 3x) than the Agent's ping interval!
> If the Agent pings every 5s, the CP expiry should be 15s (those are the code defaults). This 10s buffer absorbs network jitter, queuing delays, and "Stop-The-World" (STW) Garbage Collection pauses in Go, preventing healthy GPUs from being falsely flagged as dead.

## Testing

`make test-control-plane` (unit + integration). The integration tests start real CP processes
(`cp-a`, `cp-b`) against the test cluster's Etcd and Kafka; see
[docs/guides/testing.md](../../docs/guides/testing.md).
