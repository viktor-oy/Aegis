# Aegis

An out-of-band control plane that watches your GPU nodes, catches failures with plain rules, and gets an incident report into someone's inbox.

[Quickstart](#quickstart) · [Architecture](docs/guides/architecture.md) · [Scenario runner](#scenario-runner) · [Docs](#documentation)

A C++ agent on every GPU node streams heartbeats, per-GPU telemetry and sanitized GPU artifacts to a sharded Go control plane. The control plane decides (deterministically) whether a worker is in trouble, runs the incident through a state machine kept in Etcd, and puts the events on Kafka. A Python composer turns them into a readable report with an LLM, and Go sink workers deliver it to files and email.

```mermaid
flowchart LR
    subgraph gpunode["GPU node (DaemonSet, one per node)"]
        A["aegis-agent (C++)<br/>NVML / DCGM / nvml-mock"]
    end
    subgraph cps["Control plane (Go, N replicas)"]
        CP["hash ring, failure rules,<br/>incident FSM"]
    end
    A -- "gRPC telemetry stream" --> CP
    CP <-->|"leases, locks, FSM state"| E[(Etcd)]
    CP -- "incident, diagnostics,<br/>report.requested" --> K[(Kafka)]
    K -- "report.requested" --> C["aegis-composer (Python)"]
    C -- "/chat/completions" --> L["LLM<br/>(OpenAI-compatible)"]
    C -- "report.generated" --> K
    K -- "report.generated" --> S["aegis-sink (Go)"]
    S --> F[File]
    S --> M[Email / SMTP]
    S -- "delivery.status / dlq" --> K
    K -- "report.generated,<br/>delivery.status / dlq" --> CP
```

## Why

AI infra breaks in boring ways. GPUs overheat, VRAM fills up, ECC errors pile up, model servers crash and the network partitions. We wanted to catch that fast and the same way every time, grab the context before it's gone, and get a useful report out, without our monitoring getting tangled up with how reports are delivered.

- **Out of band.** Aegis never sits on the inference path. Model servers (vLLM, Triton, whatever you run) are black boxes; we watch the GPUs and the node under them.
- **Rules decide, the LLM writes.** Detection is a fixed rule set with thresholds. The LLM is only called after an incident is already open. The golden rule: a flaky model endpoint never gets to decide whether a worker is dead.
- **Sharded without a leader.** Every CP builds the same consistent hash ring (virtual nodes) from Etcd leases. Hit the wrong CP and you get a redirect to the owner.
- **Missed heartbeats** come off a deadline min-heap with generation numbers; the timer sleeps until the earliest deadline instead of polling.
- **An incident FSM that freezes instead of panicking.** Illegal transitions leave a DLQ marker and stop that FSM until someone repairs it with `aegis-cli`.
- **Sanitized on the node, redacted again before the LLM.** One rule set in `contracts/redaction/`, shared by the agent and the composer.
- **`correlation_id` end to end**: gRPC, Kafka, composer, sinks, redirects.

## How it works

```mermaid
stateDiagram-v2
    direction LR
    [*] --> HEALTHY
    HEALTHY --> SUSPECTED: a rule fires
    SUSPECTED --> DIAGNOSTICS_TRIGGERED
    DIAGNOSTICS_TRIGGERED --> DIAGNOSTICS_COLLECTED
    DIAGNOSTICS_COLLECTED --> REPORT_REQUESTED
    REPORT_REQUESTED --> REPORT_GENERATED: composer
    REPORT_GENERATED --> DELIVERY_IN_PROGRESS
    DELIVERY_IN_PROGRESS --> DELIVERED: sink
    DELIVERY_IN_PROGRESS --> DELIVERY_FAILED: sink
    DELIVERED --> RESOLVED: aegis-cli
    DELIVERY_FAILED --> RESOLVED: aegis-cli
    SUSPECTED --> RESOLVED: aegis-cli
    RESOLVED --> SUSPECTED: fires again
```

1. The agent connects to any CP from its bootstrap list. If that CP doesn't own the worker (`hash(worker_id)` on the ring), it answers with a hint and the agent reconnects to the owner.
2. The owner runs the failure rules on every sample (overheat, VRAM pressure, ECC burst, GPU lost, SDC, model server down, latency spike) and expires missed heartbeats. When one fires it makes a deterministic `incident_id`, takes an Etcd lock and walks the FSM from `SUSPECTED` up to `REPORT_REQUESTED`, publishing to Kafka on the way.
3. The composer reads `aegis.report.requested`, asks the LLM for the prose, appends the exact GPU artifacts and publishes `aegis.report.generated`.
4. The sinks deliver it and publish the outcome. The CP's FSM consumer follows along (an early `DELIVERED` is parked in Etcd until the report event catches up), and an operator resolves the incident with `aegis-cli`. A watchdog flags anything stuck.

The full story (Etcd keys, the transition table, deferral, watchdog sharding) is in [docs/guides/architecture.md](docs/guides/architecture.md).

## Components

| Component | Lang | What it does | Docs |
| --- | --- | --- | --- |
| `control-plane` | Go | Ownership, telemetry ingest, failure rules, incidents, the FSM, Kafka publication | [README](services/control-plane/README.md) |
| `agent` | C++20 | One per GPU node. NVML/DCGM telemetry, idle-time SDC tests, sanitized artifacts | [README](services/agent/README.md) |
| `composer` | Python | `report.requested` -> LLM -> `report.generated`, with a redaction guard and a verbatim artifact appendix | [README](services/composer/README.md) |
| `sink` | Go | Delivers reports to files and email, publishes status or DLQ | [README](services/sink/README.md) |
| `aegis-cli` | Go | Operator tool: resolve incidents, repair corrupt FSMs (`scripts/aegis` runs it from the repo) | [operations.md](docs/guides/operations.md) |

## Quickstart

> [!CAUTION]
> The Makefile is for local dev and CI. It runs sysctl hacks on the kind nodes and wipes clusters without asking. Don't point it at anything you care about; deploying is in [docs/guides/deployment.md](docs/guides/deployment.md).

You need Docker and curl. `make deps` installs the rest (mise, then Go, Python, Terraform, kind, Tilt, kubectl, Helm and friends, all pinned). Give the Docker VM about 8 CPUs / 12 GiB, the first build compiles gRPC and at 2 GiB the compiler gets OOM-killed (`colima start --cpu 8 --memory 12`).

```sh
make deps
# then in ~/.zshrc, so the Makefile finds go, python3 and tilt:
export PATH="$HOME/.local/bin:$PATH"
eval "$(mise activate zsh)"

make dev-up        # kind cluster via Terraform, then the whole stack via Tilt
```

The Tilt UI is on [localhost:10350](http://localhost:10350). The first run takes a while (the LLM pod pulls its model, the agent image builds), so go make coffee.

To break a GPU, run the same cluster with agents on simulated GPUs. Stop that Tilt first, then:

```sh
make tilt-gpu-mock-up                               # agents on nvml-mock
make gpu-mock-ctl ARGS="fail --gpu 0 --mode lost"   # in another terminal
```

The report lands in Mailpit at [localhost:38025](http://localhost:38025). Other faults, the port maps, the Ollama model, troubleshooting and teardown: [docs/guides/development.md](docs/guides/development.md).

## Scenario runner

Tests are good at pass/fail and bad at showing what happens when faults hit several nodes at different times. So we built a scenario runner: a YAML-driven chaos script (`scripts/scenario-runner/runner.py`) that stands up its own kind cluster (several CP replicas, one agent per worker node), injects staggered faults and checks the FSM in Etcd wherever a stage asks it to.

```sh
make scenario FILE=scripts/scenario-runner/examples/incident-handling.yaml   # ARGS="-v" for debug logs
```

Then follow it in Tilt: [logs filtered to this incident](http://localhost:10354/r/(all)/overview?term=scenario-latency). Pre-filtered links like that one (the runner prints more, from `show_urls_with_regex`) cut out the background pods, so you can follow one `correlation_id` from agent -> CP -> Kafka -> composer -> sink.

Actions: `print`, `wait`, `pause`, `inject_fault`, `wait_for_fsm_state`, `kafka_produce_message`, `aegis-cli` and `kubectl_scale`. Faults go to the agents' `POST /simulate` (`SYNTHETIC` data source). `missed_heartbeat` keeps the agent running but silent, which is what makes the CP raise it; deleting the pod wouldn't, since on SIGTERM the agent says goodbye and the CP stops tracking it. `kubectl_scale` can stall the pipeline (composer to zero) so the watchdog has something to flag, and `env_overrides` patches env vars into the workloads with Kustomize strategic merge patches, without touching the shared overlays.

Faults land on random agents unless a stage targets an earlier stage's pods (`target_ref_id`), so two runs aren't identical. The runner exits non-zero when a stage fails, so a scenario doubles as an end-to-end check. Every action is in `scripts/scenario-runner/scenario.sample.yaml`, and `examples/` has four that work (incident handling, missed heartbeat, corrupt FSM, stuck FSM). Logs go to `/tmp`, see [docs/guides/testing.md](docs/guides/testing.md#local--integration-test-logging).

> [!WARNING]
> Don't use the `aegis-cli` action with `--force` before the FSM settles, it races the CP's own transitions. `wait_for_fsm_state` for `DELIVERED` first.
>
> Keep `node.count` at 3 to 5. Kind nodes are containers sharing your CPUs, and 7 on an 11-core M3 Pro choked the API server (`TLS handshake timeout` during `kubectl apply`). Same node count as last time and the runner reuses the cluster; change it and the cluster gets rebuilt, which takes several minutes.

## What you get

A report the composer wrote for a test incident with the local 0.5B model. Don't judge the prose, the shape is the point ([full file](docs/sample-incident-ai-gen-report.md)):

```markdown
# Aegis Incident Report
## Key Details
* Event ID: **edb6abc2-3f2d-4db1-820c-df8e103a30df**
* Incident ID: **test-inc-1**
* Worker ID: **test-worker**

## Summary
A critical incident has occurred in the Aegis system, affecting GPU/AI infrastructure. ...

## Detection
## Impact
## Suspected Cause
## Recovery Steps
```

When the agent sent artifacts (XID logs, state dumps, stack traces), the composer appends them after the LLM's part as `## Appendix: Diagnostic Artifacts`, exactly as sanitized on the node.

## Common commands

| Command | Does |
| --- | --- |
| `make deps` | Fresh machine: mise, toolchains, Go and Python deps, the agent's builder image |
| `make dev-up` | Cluster + stack. `dev-up-0` rebuilds the cluster, `dev-up-0-lite` wipes the namespace and keeps it |
| `make test` | `test-unit` + `test-intg` |
| `make test-agent-intg` | Agent black-box tests, no cluster |
| `make agent-build agent-test` | The C++ agent in its builder image (also `agent-asan`, `agent-tsan`, `agent-tidy`, `agent-fuzz`) |
| `make lint` / `make format` | Linters and format checks / fix the formatting |
| `make proto` | Go + Python stubs (`make agent-proto` for C++) |
| `make scenario FILE=...` | Run a scenario |
| `make docs-check` | Every Kafka topic is documented in `docs/api/kafka.md` |
| `make tf-destroy-all` / `make tf-kill-all` | Graceful / nuclear teardown of every local cluster |

## Documentation

| Doc | TL;DR |
| --- | --- |
| [docs/guides/architecture.md](docs/guides/architecture.md) | The design: components and flow, ownership and redirects, worker identity, the incident FSM (keys, transitions, corrupt FSMs, out-of-order deferral), watchdog sharding |
| [docs/guides/development.md](docs/guides/development.md) | Local setup in full: deps, mise, Tilt, port maps per environment, the Ollama model, triggering failures, troubleshooting and teardown |
| [docs/guides/testing.md](docs/guides/testing.md) | Suites and layout, why the test infra is the way it is, running specific tests, wiping state, where the logs go |
| [docs/guides/deployment.md](docs/guides/deployment.md) | Helm vs Kustomize, environments, production defaults, cloud notes |
| [docs/guides/operations.md](docs/guides/operations.md) | `aegis-cli`, the watchdog, how the DLQ topic compacts, the log format |
| [services/control-plane/README.md](services/control-plane/README.md) | Code layout, the failure rules and their thresholds, env vars, heartbeat tolerance |
| [services/agent/README.md](services/agent/README.md) | Data sources, identity, SDC, artifacts, health, threads, env vars, building and testing, GPU-MOCK |
| [services/composer/README.md](services/composer/README.md) | Config, artifacts in the prompt vs the report, retries, prompt overrides |
| [services/sink/README.md](services/sink/README.md) | Delivery, retries, status/DLQ, config |
| [docs/api/grpc.md](docs/api/grpc.md) | gRPC services, messages, connection notes |
| [docs/api/kafka.md](docs/api/kafka.md) | Topics, the event envelope, payload shapes |

## Design decisions

- **No AI in detection.** We'd rather page someone on a plain threshold than have a model guess. [Failure rules](services/control-plane/README.md#failure-rules)
- **A hash ring, not a coordinator.** Ownership falls out of the Etcd member list, so there's no leader election to get wrong. [Ownership and redirects](docs/guides/architecture.md#ownership-and-redirects)
- **The lock isn't the state.** Etcd locks only guard a transition; the FSM state is its own key, so another CP can pick the incident up if one dies. [Why](docs/guides/architecture.md#engineering-judgement-short-lived-mutex-vs-authoritative-fsm-state)
- **Freeze, don't panic.** An illegal transition marks the FSM corrupt and the event is committed, not retried (a retry can't succeed). [Corrupt FSMs](docs/guides/architecture.md#corrupt-fsm-handling--non-panic-guarantee)
- **Defer the early `DELIVERED`.** The sink can beat the composer's event back to the CP; that's a race, not corruption. [Deferral](docs/guides/architecture.md#3-out-of-order-kafka-event-deferral-fsm-integrity)
- **Every repair leaves a trail.** `aegis-cli` publishes an audit event when it fixes a corrupt FSM. [Audit events](docs/guides/operations.md#engineering-judgement-why-publish-repair-audit-events)
- **The LLM endpoint is where data leaves the cluster**, so the composer redacts again even though the agent already did. [Composer](services/composer/README.md)
- **GPU mocking lives in the tool.** `GPU-MOCK` is NVIDIA's nvml-mock on the agent's real code path, and nothing ever falls back to synthetic data. [Data sources](services/agent/README.md#data-sources-aegis_telemetry_data_source)
- **A CP outage doesn't make the agent unready.** Gating rollouts on the CP would turn a CP outage into an agent outage. [Health](services/agent/README.md#health)

## Tech stack

| | |
| --- | --- |
| Languages | Go, C++20 (CMake, vcpkg, GoogleTest, libFuzzer), Python 3.13 |
| Wire | protobuf + gRPC for control and telemetry, JSON envelopes on Kafka |
| State and messaging | Etcd (leases, locks, FSM state), Kafka |
| GPU | NVML, DCGM (SDC diagnostics), nvml-mock / nvml-mock-ctl |
| AI | Any OpenAI-compatible `/chat/completions` endpoint, Ollama in the local stack |
| Infra | Kubernetes, Helm, Kustomize, Kind, Tilt, Terraform, mise |
| Distributed bits | Consistent hashing with virtual nodes, TTL membership leases, Etcd locks, bounded queues, min-heap heartbeat expiry, deterministic incident IDs, Kafka offset fencing, DLQ topics |
| Observability | One structured log format across Go, Python and C++, correlation IDs end to end |
| Security | Kubernetes Secrets; the chart runs every Aegis workload non-root with all capabilities dropped (the local LLM pod still runs as root) |

## Repository layout

```text
services/
  control-plane/   Go CP + cmd/aegis-cli
  agent/           C++ GPU agent
  composer/        Python report composer
  sink/            Go delivery workers
  pkg/             shared loggers (Go, Python)
proto/  gen/       protobuf sources and generated Go/Python stubs
contracts/         redaction rules + test vectors (agent and composer)
infra/             helm, kustomize, terraform, kind, kafka topics, docker
scripts/           scenario runner, topic/infra helpers, aegis-cli shim
tests/             unit and integration
docs/guides/       architecture, development, testing, deployment, operations
docs/api/          gRPC and Kafka reference
```

## Status

It runs end to end locally and in the scenario runner. Not built yet: `TriggerDiagnostics` is a stub on both sides (the CP fills in a `partial` bundle, and the report works from the GPU context the CP already has), gRPC has no mTLS, and there's no metrics exporter (the metric names are fields on log lines).
