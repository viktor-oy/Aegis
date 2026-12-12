# Aegis Kafka Event Reference

All Kafka events use a common JSON envelope, except the sink's delivery results (see
`aegis.report.delivery.status`). Topics are defined in
[`infra/kafka/topics.yaml`](../../infra/kafka/topics.yaml).

---

## Common Envelope Schema

Every event published to an Aegis Kafka topic uses this envelope, except the delivery results
on `aegis.report.delivery.status` and `aegis.report.delivery.dlq`:

```json
{
  "event_id":       "<random-hex-32>",
  "event_type":     "<string>",
  "incident_id":    "<inc_sha256[:24]>",
  "worker_id":      "<string>",
  "producer":       "<service-name>[/<instance-id>]",
  "timestamp":      "<RFC3339-UTC>",
  "schema_version": "aegis.events.v1",
  "correlation_id": "<string>",
  "causation_id":   "<worker_id>:<failure_type> | <source event_id>",
  "payload":        { ... }
}
```

| Field | Description |
|-------|-------------|
| `event_id` | Random 128-bit hex string; unique per publication. Not used as primary identity. |
| `event_type` | Usually the topic name (e.g. `aegis.incident.detected`). The two `aegis.cp.*` FSM topics carry several types each, listed under the topic. |
| `incident_id` | Deterministic: `inc_` + first 24 hex chars of `SHA256(worker_id | failure_type | time_bucket)`. |
| `worker_id` | Stable worker identifier from the GPU Agent. |
| `producer` | `aegis-control-plane/<cp_id>` from the CP; `aegis-composer` and `aegis-cli` have no instance part. |
| `timestamp` | UTC time of publication. |
| `schema_version` | Always `aegis.events.v1` for the current schema. |
| `correlation_id` | End-to-end trace identifier propagated from gRPC through sinks. |
| `causation_id` | Not always a parent `event_id`. The CP's incident events carry `<worker_id>:<failure_type>` (the FSM key). The Composer sets it to the `event_id` of the `aegis.report.requested` it answered, so the CP can't use it to find the FSM and looks the incident up instead. The `aegis.cp.*` topics are described per topic below. |
| `payload` | Event-specific body described per topic below. |

---

## Topics

### aegis.incident.detected

**Published by**: Go Control Plane  
**Partitions**: 12 | **Retention**: 7 days

Emitted when the CP confirms ownership, acquires the Etcd incident lock,
and transitions the worker to `SUSPECTED`.

**Payload**:
```json
{
  "reason":       "<human-readable detection reason>",
  "failure_type": "missed_heartbeat | gpu_overheat | vram_pressure | ecc_burst | model_unhealthy | latency_spike | synthetic_failure | gpu_lost | silent_data_corruption",
  "severity":     "warning | critical",
  "node_id":      "<kubernetes node>",
  "gpu":          { "index": 1, "uuid": "GPU-...", "pci_bus_id": "...", "mig_uuids": ["MIG-..."] },
  "gpus":         [ { "index": 0, "uuid": "GPU-...", "health": "OK", "temperature_celsius": 64, ... } ],
  "sdc_results":  [ { "gpu_uuid": "GPU-...", "test": "diagnostic", "verdict": "FAIL", "error_codes": ["DCGM_FR_FAULTY_MEMORY"], "consecutive_failures_by_code": {"DCGM_FR_FAULTY_MEMORY": 2}, ... } ]
}
```

`node_id` and `gpu` are what a Kubernetes controller needs to cordon the node or taint the GPU.
`gpu` is `null` for worker-level failures (missed heartbeat, model server, latency spike,
synthetic). This
event carries no artifacts on purpose: it is the alerting event and stays small.

---

### aegis.diagnostics.requested

**Published by**: Go Control Plane  
**Partitions**: 12 | **Retention**: 7 days

Emitted immediately after `aegis.incident.detected`, right before the CP calls
`TriggerDiagnostics`. For now that's a stub inside the CP; the agent doesn't serve it yet
(see [grpc.md](grpc.md#agentdiagnostics)).

**Payload**:
```json
{
  "diagnostic_status": "requested"
}
```

---

### aegis.diagnostics.collected

**Published by**: Go Control Plane  
**Partitions**: 12 | **Retention**: 7 days

Emitted after `TriggerDiagnostics` returns (or times out). Carries the
diagnostic bundle whether complete or unavailable.

**Payload**:
```json
{
  "diagnostic_status": "complete | partial | unavailable",
  "diagnostics":       { ... },
  "reason":            "<detection reason>",
  "failure_type":      "<failure type>",
  "severity":          "warning | critical",
  "node_id":           "<kubernetes node>",
  "gpu":               { ... },
  "gpus":              [ ... ],
  "sdc_results":       [ ... ],
  "artifacts": [
    {
      "kind":                "GPU_STATE_DUMP | XID_LOG | SDC_REPORT | STACKTRACE",
      "gpu_uuid":            "GPU-...",
      "source":              "nvml | nvml-events | dcgm-4.7.0 | synthetic",
      "summary":             "<= 2 KiB, deterministic",
      "content":             "<= 16 KiB, sanitized on the node",
      "content_sha256":      "<hex>",
      "original_size_bytes": 1234,
      "truncated":           false,
      "redaction_counts":    { "email": 1 }
    }
  ]
}
```

`diagnostics` is the `TriggerDiagnostics` bundle; until that RPC is implemented it is the CP's
`partial` placeholder. The GPU state the incident report needs arrives in `artifacts`, which the CP
caches per worker from telemetry (latest artifact of each kind and GPU). An incident about one GPU
gets that GPU's artifacts plus the worker-level ones (`XID_LOG`, `STACKTRACE`, no `gpu_uuid`); one
without a GPU (`missed_heartbeat`) gets all of them.

---

### aegis.report.requested

**Published by**: Go Control Plane  
**Partitions**: 12 | **Retention**: 14 days

Emitted after diagnostics are collected. Triggers the Python Composer to
generate a Markdown incident report.

**Payload**: the same fields as `aegis.diagnostics.collected`, plus:
```json
{
  "report_format": "default"
}
```

The Composer puts every payload field except `artifacts` into the prompt as JSON; the artifacts
go into its GPU context block instead.

---

### aegis.report.generated

**Published by**: Python Composer  
**Partitions**: 12 | **Retention**: 14 days

Emitted once the Composer has the AI-generated Markdown incident report. It is published even
when validation fails: the Composer then appends an `### Auto-Recovered Metadata` section with
the IDs and sets `validation_status` to `invalid`. When the event carried artifacts, the Markdown
ends with `## Appendix: Diagnostic Artifacts`, holding the exact sanitized artifact content.

**Payload**:
```json
{
  "markdown": "<full Markdown string>",
  "severity": "warning | critical",
  "metadata": {
    "model":                 "<model name>",
    "prompt_version":        "aegis-report-v3",
    "generated_at":          "<ISO-8601-UTC>",
    "validation_status":     "valid | invalid",
    "validation_errors":     ["<string>"],
    "artifacts_appended":    2,
    "artifact_echo_removed": 0,
    "redactions":            { "prompt": 0, "appendix": 0 }
  }
}
```

`artifact_echo_removed` counts copies of artifacts the model wrote itself and the Composer
removed; `redactions` counts hits of the pre-LLM redaction guard. `severity` is the CP's
detection severity, copied from `aegis.report.requested`; the email sink puts it in the subject.
The sink fills the report's `incident_id`, `worker_id` and `correlation_id` from the envelope.

---

### aegis.report.delivery.requested

**Partitions**: 12 | **Retention**: 14 days

Reserved: the topic exists, but nothing publishes or consumes it yet. The sink consumes
`aegis.report.generated` directly.

---

### aegis.report.delivery.status

**Published by**: Go Sink Workers  
**Partitions**: 12 | **Retention**: 14 days

Emitted when at least one sink (File, Email) delivered the report. Unlike the other topics,
this is the bare delivery result, not the common envelope.

**Payload** (whole message):

```json
{
  "incident_id":    "<string>",
  "sink":           "aggregated",
  "status":         "delivered",
  "attempts":       1,
  "correlation_id": "<string>",
  "completed_at":   "<RFC3339-UTC>"
}
```

The Control Plane moves the FSM to `DELIVERED` on `status: "delivered"`. A `DELIVERED` that
arrives before `REPORT_GENERATED` is deferred (see
[Out-of-Order Kafka Event Deferral](../guides/architecture.md#3-out-of-order-kafka-event-deferral-fsm-integrity)).

---

### aegis.report.delivery.retry

**Partitions**: 6 | **Retention**: 14 days

Reserved: nothing publishes to it yet. The sink retries each sink in-process (3 attempts)
before giving up.

---

### aegis.report.delivery.dlq

**Published by**: Go Sink Workers  
**Partitions**: 3 | **Retention**: 30 days

Emitted when every sink failed after its attempts. Same bare result as `delivery.status`, with
`status: "dlq"` and the last sink's `error`. The Control Plane moves the FSM to
`DELIVERY_FAILED`.

---

### aegis.cp.corrupt-fsm.dlq

**Published by**: Control Plane (FSM transitions, Watchdog); `aegis-cli` sends the tombstones  
**Partitions**: 12 | **Retention**: compacted (`cleanup.policy: compact`)

One record per corrupt FSM, keyed `<worker_id>:<error_type>` (`causation_id` is the same
string). Once compacted, the topic holds the FSMs that are corrupt right now and nothing else.

| `event_type` | Sent when | Payload |
|-------|-----------|---------|
| `aegis.cp.fsm_illegal_transition` | a transition is rejected, or the Watchdog finds a deferred event about to expire | `from_state`, `to_state`, `error`, `metric` (plus `deferred: true` from the Watchdog) |

On a repair (`--fix-corrupt-fsm` or `--fix-all`), or a `--force` resolve that clears a marker,
`aegis-cli` sends a tombstone for that key: a null value, no envelope.
Compaction then drops the FSM from the topic; see
[operations.md](../guides/operations.md#dlq-log-compaction-semantics).

---

### aegis.cp.fsm.alerts

**Published by**: Control Plane (Watchdog) and `aegis-cli`  
**Partitions**: 12 | **Retention**: 30 days

Watchdog alerts and the repair audit trail. It's time-retained, so a later alert never replaces
an earlier record. Keyed `<worker_id>:<error_type>`. `causation_id` is the same string, except
for marker alerts, where it's the Etcd marker key.

| `event_type` | Sent when | Payload |
|-------|-----------|---------|
| `aegis.cp.fsm_stuck_incident` | every Watchdog scan while an FSM is stuck | `stuck_duration_seconds`, `metric` |
| `aegis.cp.fsm_corrupt_marker` | every Watchdog scan while a DLQ marker exists | `marker`, `metric` |
| `aegis.cp.corrupt-fsm.repair` | `aegis-cli resolve` clears a DLQ marker, or runs with `--fix-corrupt-fsm` | `action`, `fix_corrupt_fsm`, `force`, `from_state`, `new_state`, `evidence` (the cleared marker, empty if there wasn't one) |

---

## Failure Type Values

| Value | Detection trigger |
|-------|-------------------|
| `missed_heartbeat` | Heartbeat deadline expired in the CP min-heap |
| `synthetic_failure` | `synthetic_failure` field non-empty and not `"normal"` |
| `gpu_lost` | A GPU fell off the bus (`health: LOST`) |
| `silent_data_corruption` | A DCGM integrity code failed twice in a row on one GPU, or once with corroborating evidence |
| `model_unhealthy` | `model_server_healthy == false` on any single sample |
| `gpu_overheat` | ≥ 85 °C on the same GPU for 3 samples |
| `vram_pressure` | ≥ 92% VRAM on the same GPU for 3 samples |
| `ecc_burst` | +8 uncorrected ECC errors on one GPU within the window |
| `latency_spike` | `inference_latency_ms` ≥ 2500 for 3 samples |

The order the rules run in, and the SDC evidence, are in the
[control plane README](../../services/control-plane/README.md#failure-rules). See
[`docs/api/grpc.md`](grpc.md) for the telemetry fields that drive these rules.
