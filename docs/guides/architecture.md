# Architecture

The long version of the README's "How it works". For the picture, start with the
[system diagram](../../README.md#aegis) at the top of the README.

## Components and flow

- Agents identify as `worker_id` = the agent pod (`<namespace>--<pod>`), plus `node_id` (the Kubernetes node) and the GPU UUIDs (physical `GPU-...`, MIG `MIG-...`, vGPU), and connect to the Control Plane (CP) via bootstrap URLs.
- Each Go CP keeps a TTL lease in Etcd, and every CP builds the same in-memory consistent hash ring from the live members.
- If an agent hits the wrong CP, the CP simply returns a network redirect hint to the rightful owner.
- Worker state follows a strict state machine: `HEALTHY -> SUSPECTED -> DIAGNOSTICS_TRIGGERED -> DIAGNOSTICS_COLLECTED -> REPORT_REQUESTED -> REPORT_GENERATED -> DELIVERY_IN_PROGRESS -> DELIVERED/DELIVERY_FAILED -> RESOLVED`. The last step is an operator's, through `aegis-cli`.
- Kafka acts as the durable spine for incident, diagnostics, report and delivery events. Most of them share a common envelope; the sink's delivery status and DLQ messages are a bare result object.
- The Composer only reaches out to an OpenAI-compatible endpoint *after* we've deterministically caught an incident.
- Go Sink Workers handle the final mile: they write incident reports to local files or send them by Email over SMTP, try each sink up to 3 times, skip a report the pod has already handled, and send what still fails to a DLQ topic.

**Incident report workflow:**

```text
Agent (sanitized telemetry + GPU artifacts) -> gRPC -> CP (deterministic incident, GPU context) -> Kafka -> Composer (redaction guard -> AI endpoint -> verbatim artifact appendix) -> Kafka generated incident report
```

**Sink fanout workflow:**

```text
Kafka generated incident report -> Go Sink Workers -> File + Email -> status/DLQ topics
```

## Ownership and redirects

Every CP polls the live members and builds the same ring, so they all agree on who owns a
`worker_id` without talking to each other. The agent never builds the ring; it just follows hints.

```mermaid
sequenceDiagram
    participant A as aegis-agent
    participant B as CP (from the bootstrap list)
    participant O as CP (owner)
    A->>B: open telemetry stream
    B-->>A: redirect (owner's address)
    A->>O: open stream to the owner
    O-->>A: accepted
    Note over A,O: stale hint? the agent goes back to the bootstrap list
```

## Worker identity

**Worker ID = pod instance, plus a node ID**: `AEGIS_WORKER_ID` is `$(POD_NAMESPACE)--$(POD_NAME)` and `AEGIS_NODE_ID` is `$(NODE_NAME)`, both from the Downward API. An incident then names the exact agent instance and the node it ran on, which is what you need once pods get rescheduled. The catch is that every rollout retires worker IDs for good. So an agent says goodbye on SIGTERM (a last sample with `lifecycle=SHUTTING_DOWN`), and the CP stops tracking it instead of raising a `missed_heartbeat` for every replaced pod. A late sample from before the goodbye can't bring it back. A crashed or killed pod still produces a `missed_heartbeat`, as it should.

## Incident FSM

Each incident is tracked by a deterministic Finite State Machine (FSM). Its state lives in Etcd, so any CP replica can pick it up, and the asynchronous Kafka consumers move it forward.

### 1. Per-Error-Type State Tracking & Mutex Separation
FSM state is stored in Etcd per `(worker_id, error_type)`, under `aegis:cp:state:worker:<worker_id>:<error_type>`, so incidents of different types on the same worker don't clobber each other: a `vram_pressure` warning and an `ecc_burst` each get their own state machine. Detection runs the rules in priority order and returns the first one that matches, so a sample raises at most one incident.

#### Engineering Judgement: Etcd Key Namespaces & Infrastructure Wiping
To make resets between integration tests and scenario runs quick and safe, Aegis splits its Etcd keys into two namespaces:
- **`aegis:cp:chashring:*`**: CP membership only (`aegis:cp:chashring:active_members/<cp_id>`, each on a 30s lease). The ring itself lives in memory and every CP rebuilds it from these. Never delete them during a test run: the CPs would drop out of the ring and the tests would sit through a rebalance.
- **`aegis:cp:state:*`**: everything operational. Between tests `wipe_infra_state.py` just runs `etcdctl del "aegis:cp:state:" --prefix`, which drops all incident data and leaves the ring alone. The keys under it:
  - `aegis:cp:state:worker:<worker_id>:<error_type>`: Authoritative FSM state.
  - `aegis:cp:state:fsm:lock:<worker_id>:<error_type>`: Distributed mutex locks.
  - `aegis:cp:state:defer:<worker_id>:<error_type>:<event_type>`: Deferred out-of-order FSM events.
  - `aegis:cp:state:dlq:corrupt:<worker_id>:<error_type>`: FSM corruption markers. Written when a transition is rejected (and by the Watchdog for a deferred event that's about to expire); only `aegis-cli` removes them.
  - `aegis:cp:state:fencing:<topic>:<partition>`: the last Kafka offset the FSM consumer applied per partition, so a consumer that lost its partition can't write stale state.

#### Engineering Judgement: Short-Lived Mutex vs. Authoritative FSM State
Aegis keeps the short-lived distributed lock (`aegis:cp:state:fsm:lock:<worker_id>:<error_type>`) apart from the long-lived FSM state (`aegis:cp:state:worker:<worker_id>:<error_type>`).
- **The lock** serialises writers. The incident manager holds it (10m TTL) while it opens an incident, from `SUSPECTED` to `REPORT_REQUESTED`, and lets go once `aegis.report.requested` is published. The FSM consumer takes it (5s TTL) for each event it applies; if the lock is busy, it skips the event and commits the offset.
- **The FSM state** carries the incident end to end, across the Composer and the Sinks, and nobody holds the lock while they work, so a slow LLM doesn't matter. It also stops duplicates: while a state machine is open (anything but `HEALTHY` or `RESOLVED`), a new detection of that type on that worker doesn't start another incident.

#### Engineering Judgement: FSM Handoff via Etcd Between Control Planes
CP replicas keep no FSM state of their own; Etcd is the handoff. If a CP crashes or the ring rebalances, the new owner of a `worker_id` reads the current state, incident ID and correlation ID straight from Etcd, so a scale-out or rolling update doesn't drop an incident or open a duplicate. And because Etcd is the one FSM authority, it doesn't matter which replica's consumer picks up a Kafka event (e.g. the Composer's `REPORT_GENERATED`): they all read and write the same keys.

### 2. State Transition Matrix
Worker state goes through a fixed sequence:
`HEALTHY -> SUSPECTED -> DIAGNOSTICS_TRIGGERED -> DIAGNOSTICS_COLLECTED -> REPORT_REQUESTED -> REPORT_GENERATED -> DELIVERY_IN_PROGRESS -> DELIVERED/DELIVERY_FAILED -> RESOLVED`.

| From State | Allowed Target States |
| :--- | :--- |
| `HEALTHY` | `SUSPECTED` |
| `RESOLVED` | `SUSPECTED` |
| `SUSPECTED` | `DIAGNOSTICS_TRIGGERED`, `RESOLVED` |
| `DIAGNOSTICS_TRIGGERED` | `DIAGNOSTICS_COLLECTED` |
| `DIAGNOSTICS_COLLECTED` | `REPORT_REQUESTED` |
| `REPORT_REQUESTED` | `REPORT_GENERATED` |
| `REPORT_GENERATED` | `DELIVERY_IN_PROGRESS` |
| `DELIVERY_IN_PROGRESS` | `DELIVERED`, `DELIVERY_FAILED` |
| `DELIVERY_FAILED` / `DELIVERED` | `RESOLVED` |

Repeating the current state is a no-op (an idempotent retry), except for `HEALTHY` and `RESOLVED`. Nothing in the pipeline resolves an incident on its own: `RESOLVED` is set by an operator with `aegis-cli`.

#### Corrupt FSM Handling & Non-Panic Guarantee
**The Control Plane never panics on an illegal FSM transition.** When one is attempted:
1. The transition is rejected and logged (`TRANSITION_REJECTED`, with `metric=aegis_fsm_illegal_transitions_total` on the line).
2. A corrupt-FSM marker is written to Etcd (`aegis:cp:state:dlq:corrupt:<worker_id>:<error_type>`), and any deferred `DELIVERED` for it is dropped.
3. An `aegis.cp.fsm_illegal_transition` alert (from, to, error) is published to `aegis.cp.corrupt-fsm.dlq` for SRE inspection and alerting. The original Kafka message isn't forwarded.
4. The Kafka event is then committed, not retried. The marker already freezes the FSM, so a retry can't succeed and would only hold up every event behind it on the partition.

The incident manager hits the same thing if the FSM changes under it mid-flow (an operator resolve, say): it just stops there, without an error, and publishes nothing more for that incident.

Any other processing error (a malformed message included) isn't committed: the consumer retries it every 5s.

> [!IMPORTANT]
> **FSM Integrity Rule**
> A DLQ marker blocks every later transition for that `(worker_id, error_type)`, valid ones included, and stops a new incident from opening. The timeline of a compromised state machine stays frozen until an SRE repairs it with `aegis-cli` (`--fix-corrupt-fsm`, or `--force` / `--fix-all`). See [operations.md](operations.md#how-to-resolving-incidents--repairing-corrupt-fsms-aegis-cli).

### 3. Out-of-Order Kafka Event Deferral (FSM Integrity)
Kafka events can arrive out of order. The classic race is between the `Composer` (which generates incident reports) and the `Sink` (which delivers them):
the Composer publishes `aegis.report.generated`, the Sink picks it up straight away and may publish `aegis.report.delivery.status` (DELIVERED) back to the Control Plane *before* the CP's consumer has even seen `REPORT_GENERATED`.

To keep that from tripping an illegal transition (`REPORT_REQUESTED` -> `DELIVERED`), the Control Plane catches a premature `DELIVERED` and, instead of flagging the FSM as corrupt, **defers** it: the raw Kafka payload is parked in an Etcd key (`aegis:cp:state:defer:<worker_id>:<error_type>:<event_type>`) on a lease of `AEGIS_FSM_DEFERRAL_TTL_SECONDS`. Only `DELIVERED` is deferred; an early `DELIVERY_FAILED` is handled like any other illegal transition.

When `REPORT_GENERATED` does arrive, the Control Plane moves the FSM to `REPORT_GENERATED`, then `DELIVERY_IN_PROGRESS`, pulls the deferred event out of Etcd and applies the `DELIVERED`. The partition never waits on it. That replayed `DELIVERED` is written without an offset fence: its own offset was committed when it was parked, and the `report.generated` offset belongs to another topic.

```mermaid
sequenceDiagram
    participant C as Composer
    participant S as Sink
    participant CP as CP FSM consumer
    participant E as Etcd
    C->>S: aegis.report.generated
    S->>CP: aegis.report.delivery.status (delivered)
    Note over CP: FSM is still at REPORT_REQUESTED
    CP->>E: park it under aegis:cp:state:defer:...
    C->>CP: aegis.report.generated (finally)
    CP->>E: REPORT_GENERATED, then DELIVERY_IN_PROGRESS
    CP->>E: take the deferred event, apply DELIVERED
```

If `REPORT_GENERATED` never shows up, the Watchdog, on each scan, picks up deferral keys with less than `AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS` of lease left and marks those FSMs corrupt, so the missing upstream event gets noticed.

## Watchdog Sharding
Rather than introducing a distributed locking mechanism (like a Etcd lock per FSM or a leader-election algorithm) for Watchdog duties, we reused the exact same Consistent Hash Ring used by the data plane routing. This gives us:
1. **Symmetry:** The same node that handles a worker's telemetry also runs the Watchdog checks for it.
2. **Simplicity:** No new infrastructure, dependencies, or complex race-condition mitigation are required.
3. **Resilience:** The Watchdog's share of workers rebalances along with normal control-plane scaling and failover.

What the Watchdog actually checks is in [operations.md](operations.md#how-to-configuring--monitoring-the-indefinite-state-watchdog).
