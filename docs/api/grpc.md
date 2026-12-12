# Aegis gRPC API Reference

Generated from [`proto/aegis/v1/aegis.proto`](../../proto/aegis/v1/aegis.proto).

---

## Services

### ControlPlaneTelemetry

The primary interface between GPU Agents and the Control Plane. Agents open a
bidirectional stream to send telemetry and receive directives. The Control Plane
uses this stream to track heartbeats, detect failure signals, and return
ownership redirects when a replica is not the authoritative owner of a worker.

**Package**: `aegis.v1`
**Default port**: `50051` (TCP, gRPC)
**Transport**: unencrypted in MVP; mTLS is a future TODO once certificate issuance is decided.

| RPC | Request | Response | Type |
|-----|---------|----------|------|
| `StreamTelemetry` | `stream AgentTelemetry` | `stream ControlPlaneDirective` | Bidirectional streaming |
| `SubmitDiagnostics` | `DiagnosticBundle` | `Ack` | Unary |

#### StreamTelemetry

Agents call this RPC immediately after connecting. The stream stays open for
the lifetime of the agent-to-CP session.

**Behaviour**:
- The agent sends `AgentTelemetry` messages at a configured interval (heartbeat).
- The CP responds with a `ControlPlaneDirective` for each received message.
- If the CP is not the authoritative owner of `worker_id`, it returns a
  `redirect` directive containing `owner_hint` (the owning replica's address).
- If the ingest queue is full, the CP closes the stream with
  `codes.ResourceExhausted`.
- Agent disconnection causes the heartbeat deadline for that `worker_id` to
  stop refreshing; the CP will eventually mark the worker as `SUSPECTED` via
  the min-heap expiry loop.
- A sample with `lifecycle = LIFECYCLE_SHUTTING_DOWN` is the agent's goodbye
  (SIGTERM, rollout). The CP stops tracking that `worker_id`, so a replaced pod
  doesn't expire into a `missed_heartbeat`. Samples received before the goodbye
  are ignored afterwards.
- `artifacts` are only attached when their content changed, plus once on every
  new stream, so a new owner after a redirect gets the full set. The CP keeps
  the latest artifact of each kind per worker and attaches them to incidents.

**Error codes**:

| Code | Meaning |
|------|---------|
| `codes.ResourceExhausted` | Ingest queue is full; agent should back off |
| `codes.Internal` | Unexpected processing error |

#### SubmitDiagnostics

Agents may proactively push a diagnostic bundle. This is complementary to the
CP-initiated `TriggerDiagnostics` flow on `AgentDiagnostics`.

**Validation**: `worker_id` and `incident_id` are required; returns
`codes.InvalidArgument` if either is empty.

---

### AgentDiagnostics

A callback interface meant to be exposed by the agent, not by the Control
Plane. **Not implemented yet on either side**: the CP uses a local stub and the
agent doesn't serve it (tracked in `docs/notes/todo.md`). GPU state reaches the
CP through `AgentTelemetry.artifacts` in the meantime.

| RPC | Request | Response | Type |
|-----|---------|----------|------|
| `TriggerDiagnostics` | `DiagnosticRequest` | `DiagnosticBundle` | Unary |

**Note**: for now the CP's local stub answers with a `partial` bundle. If the call
fails, the incident manager builds an `unavailable` bundle instead ("agent
unreachable; using last known telemetry window") and the incident carries on.

---

## Messages

### AgentTelemetry

Sent by the agent on every heartbeat tick.

| Field | Type | Description |
|-------|------|-------------|
| `worker_id` | `string` | The agent instance, `<namespace>--<pod>`. Determines ownership via consistent hash ring. No `:` or `/`. |
| `timestamp` | `string` | RFC 3339 UTC with microseconds. Strictly increasing per agent process: the CP uses it as a sequence number. |
| `gpu_utilization` | `double` | GPU compute utilization ratio (0.0–1.0). |
| `vram_used_bytes` | `uint64` | VRAM currently in use, in bytes. |
| `vram_total_bytes` | `uint64` | Total available VRAM, in bytes. |
| `temperature_celsius` | `double` | GPU die temperature in degrees Celsius. |
| `power_watts` | `double` | GPU power draw in watts. |
| `ecc_error_count` | `uint64` | Sum of the GPUs' uncorrected volatile ECC counters (reset by the driver on GPU reset). Rules use the per-GPU counters. |
| `inference_latency_ms` | `optional double` | Model-server latency in milliseconds. Unset when the agent has no model-server probe. |
| `local_queue_depth` | `optional uint64` | Pending inference requests. Unset without a probe. |
| `model_server_healthy` | `optional bool` | Model-server health. Unset means "unknown", never "unhealthy". |
| `synthetic_failure` | `string` | Non-empty string activates a synthetic failure mode (for local validation). `"normal"` or empty means healthy. |
| `correlation_id` | `string` | Propagated across gRPC, Kafka, Composer, and sinks for trace correlation. |
| `node_id` | `string` | Kubernetes node the agent runs on. |
| `lifecycle` | `Lifecycle` | `LIFECYCLE_UNSPECIFIED` (running) or `LIFECYCLE_SHUTTING_DOWN` (last sample). |
| `system` | `GpuSystemInfo` | Vendor, model, driver, CUDA driver version, `data_source` (`GPU`, `GPU-MOCK`, `SYNTHETIC`) and `type_source` (`env`, `autodetect`, `synthetic`). |
| `gpus` | `repeated GpuDeviceTelemetry` | Every GPU on the node. Fields 3-8 hold the worst case across these. |
| `sdc_results` | `repeated SdcResult` | Latest silent-data-corruption test verdict per GPU and test. |
| `artifacts` | `repeated DiagnosticArtifact` | Sanitized artifacts, only when changed (see StreamTelemetry). |

Field numbers 1-13 are unchanged from v1; 9-11 gained `optional` (wire compatible).

### GpuDeviceTelemetry

| Field | Type | Description |
|-------|------|-------------|
| `index`, `uuid`, `pci_bus_id`, `name` | | Physical identity (`GPU-...` UUID). |
| `serial_pseudonym` | `string` | HMAC of the board serial (`ps_...`); the serial itself never leaves the node. |
| `health` | `GpuHealth` | `OK`, `DEGRADED` (row remap pending/failed) or `LOST` (`NVML_ERROR_GPU_IS_LOST`). |
| `mig_enabled`, `mig_devices` | | MIG instances: index, `MIG-...` UUID, GPU/compute instance IDs, profile (`1g.10gb`). |
| `virtualization_mode`, `vgpu_instances` | | `NONE`, `PASSTHROUGH`, `VGPU`, `HOST_VGPU`, ... and the vGPU instances on a host. |
| `utilization`, `memory_used_bytes`, `memory_total_bytes`, `temperature_celsius`, `power_watts` | | Gauges. |
| `throttle_reasons` | `uint64` | NVML clocks-event reason bitmask. |
| `ecc_corrected_volatile`, `ecc_uncorrected_volatile` | `uint64` | Counters since driver load. |
| `remap_pending`, `remap_failure` | `bool` | Row remapping state. |
| `xids` | `repeated uint32` | XID codes seen since the previous sample. |

### SdcResult

The agent's raw report; the CP's `silent_data_corruption` rule decides.

| Field | Type | Description |
|-------|------|-------------|
| `gpu_uuid`, `test`, `run_id`, `started_at`, `finished_at` | | Which test ran where and when. |
| `verdict` | `SdcVerdict` | `PASS`, `FAIL`, `SKIP`, `WARN`, `ERROR` (could not run). |
| `error_codes` | `repeated string` | DCGM failure reasons, e.g. `DCGM_FR_FAULTY_MEMORY`. |
| `consecutive_failures_by_code` | `map<string, uint32>` | How many runs in a row each code failed. |
| `message`, `source` | `string` | Sanitized DCGM message; `dcgm-4.7.0` or `synthetic`. |

### DiagnosticArtifact

| Field | Type | Description |
|-------|------|-------------|
| `kind` | `ArtifactKind` | `GPU_STATE_DUMP`, `XID_LOG`, `SDC_REPORT`, `STACKTRACE`. |
| `gpu_uuid`, `source` | `string` | Where it came from. |
| `summary` | `string` | Deterministic summary (<= 2 KiB). |
| `content` | `string` | Sanitized content (<= 16 KiB; 48 KiB of artifacts per message). |
| `content_sha256`, `original_size_bytes`, `truncated` | | Integrity and size. |
| `redaction_counts` | `map<string, uint32>` | Replacements per redaction rule; never the values. |

### ControlPlaneDirective

Returned by the CP in response to each `AgentTelemetry` message.

| Field | Type | Description |
|-------|------|-------------|
| `directive_type` | `string` | `"accepted"` (telemetry queued) or `"redirect"` (not the owner). |
| `owner_hint` | `string` | Network address of the owning CP replica. Set only when `directive_type == "redirect"`. |
| `message` | `string` | Human-readable description. |
| `correlation_id` | `string` | Echoes the correlation ID from the triggering telemetry message. |

**Agent redirect behaviour**: on receiving `"redirect"`, the agent should
connect to `owner_hint`. If `owner_hint` is unreachable, the agent falls back
to its configured bootstrap CP URLs with full-jitter exponential backoff.

### DiagnosticRequest

Sent by the CP to trigger on-demand diagnostics.

| Field | Type | Description |
|-------|------|-------------|
| `worker_id` | `string` | Target worker. |
| `incident_id` | `string` | Deterministic incident ID (`inc_<sha256[:24]>`). |
| `failure_type` | `string` | One of: `missed_heartbeat`, `gpu_overheat`, `vram_pressure`, `ecc_burst`, `model_unhealthy`, `latency_spike`, `synthetic_failure`, `gpu_lost`, `silent_data_corruption`. |
| `requested_at` | `string` | RFC 3339 Nano timestamp of the diagnostic request. |
| `correlation_id` | `string` | Correlation trace ID. |

### DiagnosticBundle

Returned by `TriggerDiagnostics`; also pushed via `SubmitDiagnostics`.

| Field | Type | Description |
|-------|------|-------------|
| `worker_id` | `string` | Worker this bundle belongs to. |
| `incident_id` | `string` | Incident this bundle belongs to. |
| `collected_at` | `string` | RFC 3339 Nano timestamp of collection. |
| `diagnostic_status` | `string` | `"complete"`, `"partial"`, or `"unavailable"`. |
| `json_payload` | `string` | JSON-encoded diagnostic data: telemetry window, logs, failure indicators, GPU/model/agent health, suspected causes. |
| `correlation_id` | `string` | Correlation trace ID. |

### Ack

Returned by `SubmitDiagnostics`.

| Field | Type | Description |
|-------|------|-------------|
| `accepted` | `bool` | `true` if the bundle was accepted. |
| `message` | `string` | Human-readable status. |

---

## Connection Notes

- Agents find a CP through their bootstrap list (`AEGIS_CP_BOOTSTRAP_URLS`). A
  redirect's `owner_hint` is the owning CP's `AEGIS_CP_ADDRESS`.
- The CP registers the gRPC health service (`grpc.health.v1.Health`) on the same
  port for Kubernetes readiness and liveness probes. The agent's probes are
  HTTP (`/health`, `/ready`) on its admin port.
- Schema version for Kafka events published downstream: `aegis.events.v1`.

See [`docs/api/kafka.md`](kafka.md) for the Kafka event schema that follows
incident detection.
