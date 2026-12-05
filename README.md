# Aegis

## Overview

Aegis is a watchdog control plane for your GPU/AI infra. It sits completely out-of-band so it never bottlenecks your actual inference requests. A C++ agent sits on every GPU node, reads the GPUs through NVML, and streams heartbeats, per-GPU telemetry and sanitized GPU artifacts to a Go control plane. The Go backend handles all the heavy lifting: sharding, deterministic failure detection, acquiring Etcd locks, and publishing incident events to Kafka. Finally, a downstream Composer service spits out a neat incident report and hands it to sink workers for delivery.

We treat inference servers (vLLM, KServe, Triton) as black boxes: Aegis watches the GPUs and the node under them, not the model code. File and Email delivery sit behind narrow adapters. The golden rule: we never let a flaky AI endpoint dictate whether a worker is actually dead.

## Problem Statement

AI infra is messy. GPUs overheat, VRAM blows up, model servers crash, and networks randomly partition. We needed a deterministic way to catch these failures fast, grab diagnostic context before it's lost, and fan out a useful incident report, all without letting our observability tools couple tightly to our delivery systems.

## Architecture Summary

- Agents identify as `worker_id` = the agent pod (`<namespace>--<pod>`), plus `node_id` (the Kubernetes node) and the GPU UUIDs (physical `GPU-...`, MIG `MIG-...`, vGPU), and connect to the Control Plane (CP) via bootstrap URLs.
- Each Go CP keeps a TTL lease in Etcd, and every CP builds the same in-memory consistent hash ring from the live members.
- If an agent hits the wrong CP, the CP simply returns a network redirect hint to the rightful owner.
- Worker state follows a strict state machine: `HEALTHY -> SUSPECTED -> DIAGNOSTICS_TRIGGERED -> DIAGNOSTICS_COLLECTED -> REPORT_REQUESTED -> REPORT_GENERATED -> DELIVERY_IN_PROGRESS -> DELIVERED/DELIVERY_FAILED -> RESOLVED`. The last step is an operator's, through `aegis-cli`.
- Kafka acts as the durable spine for incident, diagnostics, report and delivery events. Most of them share a common envelope; the sink's delivery status and DLQ messages are a bare result object.
- The Composer only reaches out to an OpenAI-compatible endpoint *after* we've deterministically caught an incident.
- Go Sink Workers handle the final mile: they write incident reports to local files or send them by Email over SMTP, try each sink up to 3 times, skip a report the pod has already handled, and send what still fails to a DLQ topic.

## Control Plane FSM Architecture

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

Any other processing error (a malformed message included) isn't committed: the consumer retries it every 5s.

> [!IMPORTANT]
> **FSM Integrity Rule**
> A DLQ marker blocks every later transition for that `(worker_id, error_type)`, valid ones included, and stops a new incident from opening. The timeline of a compromised state machine stays frozen until an SRE repairs it with `aegis-cli` (`--fix-corrupt-fsm`, or `--force` / `--fix-all`).

### 3. Out-of-Order Kafka Event Deferral (FSM Integrity)
Kafka events can arrive out of order. The classic race is between the `Composer` (which generates incident reports) and the `Sink` (which delivers them):
the Composer publishes `aegis.report.generated`, the Sink picks it up straight away and may publish `aegis.report.delivery.status` (DELIVERED) back to the Control Plane *before* the CP's consumer has even seen `REPORT_GENERATED`.

To keep that from tripping an illegal transition (`REPORT_REQUESTED` -> `DELIVERED`), the Control Plane catches a premature `DELIVERED` and, instead of flagging the FSM as corrupt, **defers** it: the raw Kafka payload is parked in an Etcd key (`aegis:cp:state:defer:<worker_id>:<error_type>:<event_type>`) on a lease of `AEGIS_FSM_DEFERRAL_TTL_SECONDS`. Only `DELIVERED` is deferred; an early `DELIVERY_FAILED` is handled like any other illegal transition.

When `REPORT_GENERATED` does arrive, the Control Plane moves the FSM to `REPORT_GENERATED`, then `DELIVERY_IN_PROGRESS`, pulls the deferred event out of Etcd and applies the `DELIVERED`. The partition never waits on it.

If `REPORT_GENERATED` never shows up, the Watchdog, on each scan, picks up deferral keys with less than `AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS` of lease left and marks those FSMs corrupt, so the missing upstream event gets noticed.

## Cloud Deployment Notes

Built for K8s. We use Helm and Kustomize to spin up the standalone Aegis services alongside Kafka, Etcd, and an OpenAI-compatible LLM endpoint (Ollama in the local stack). We lean on Kubernetes for the boring stuff (DNS, scheduling, secrets, restarts) so Aegis code can focus entirely on shard routing, failure detection, state transitions, and correlation propagation.

## Local Validation

> [!CAUTION]
> **Not for Production**
> The `Makefile` and scripts provided in this repository are strictly designed for local development, testing, and CI environments. Because they export hardcoded flags (like `AEGIS_DEBUG=1` on verbose runs), execute dynamic sysctl hacks, and perform highly destructive infrastructure wipes, you MUST NOT use the Makefile targets to manage or deploy production environments.

How to run this beast locally:

1. Your developer filesystem stores the repository.
2. We rely heavily on [mise](https://mise.jdx.dev/) to pin our toolchains and CLIs so nobody has "works on my machine" issues.
3. Kind runs the Kubernetes side. Terraform creates the clusters with the kind provider, and Tilt only accepts `kind-aegis*` contexts.

On a fresh machine, `make deps` installs everything (needs curl and a running Docker):

| Target | Installs |
| --- | --- |
| `deps-mise` | mise into `~/.local/bin` (pinned, sha256-checked), unless one is on PATH |
| `deps-tools` | the tools in `mise.toml` and the protoc Go plugins |
| `deps-go` | Go modules and gotestsum |
| `deps-python` | `requirements-dev.lock` and the editable project, into mise's Python |
| `deps-scenario` | the same lock into the scenario runner's venv |
| `deps-cpp` | buildx if missing, then the C++ agent's builder image |

Then activate mise in your shell, the Makefile calls `go`, `python3` and `tilt` directly. `make deps` puts mise in `~/.local/bin`, so in `~/.zshrc`:

```sh
export PATH="$HOME/.local/bin:$PATH"
eval "$(mise activate zsh)"
```

> [!NOTE]
> **Engineering Judgement: dated Python locks**
> `pyproject.toml` pins direct deps only. `make python-lock` (uv) writes two full locks, each package at its newest release before `PYTHON_LOCK_CUTOFF`: `requirements-dev.lock` for the host and `requirements.lock` (runtime only, no pytest/mypy/ruff) for the composer image. Both are installed with `--no-deps --only-binary=:all:` and then `pip check`, so nothing unpinned sneaks in. Rerun it after editing `pyproject.toml`.

> [!NOTE]
> **Test environment dependency: Docker VM size and buildx**
> The first `make deps-cpp` compiles gRPC in Docker; Colima needs about 8 CPUs / 12 GiB (`colima start --cpu 8 --memory 12`), at 2 GiB the compiler gets OOM-killed. The agent Dockerfile uses `RUN --mount`, so it needs buildx. Colima with Homebrew's docker CLI has none, so `deps-buildx` puts the pinned release in `~/.docker/cli-plugins`.

Then, here are your lifesavers:

```sh
make dev-up            # Starts infra (Terraform) and aegis apps (Tilt)
make dev-up-0          # Full nuclear teardown (destroys Kind cluster) and recreates everything
make dev-up-0-lite     # Fast clean slate: force-deletes everything in the aegis-system namespace, keeps the cluster
make scenario          # Provisions a custom topology and runs chaos injection testing 
```

*See [Troubleshooting & Common Issues](#troubleshooting--teardown) below if things crash or run incredibly slow.*

> [!NOTE]
> **Hack / Gotcha: Fast Teardowns without Finalizer Deadlocks**
> If you've ever had a cluster hang during teardown, you know the pain of Kubernetes finalizers deadlocking when a Kubelet refuses to release a volume mount. The `dev-up-0-lite` command intentionally wipes active workloads (Pods/StatefulSets) *before* touching persistent volumes (PVCs) and ConfigMaps to dodge that one.

### Troubleshooting & Teardown

If commands are consistently failing (particularly at infrastructure setup stages, `terraform init`, or during `kubectl apply`) across your integration tests, scenario runner, or direct cluster startup, you might see errors like `net/http: TLS handshake timeout`. 

This is usually caused by one of two things:
1. **Internet / Network Issues**: Poor connectivity or VPN drops can cause Terraform to fail when attempting to connect to `registry.terraform.io` to pull provider plugins.
2. **CPU Starvation**: Your Docker VM / Host is overloaded from running multiple heavy Kind clusters simultaneously (e.g. leaving `test-intg` clusters running while trying to run `scenario` clusters).

To fix this, you should shut down **all** clusters to fully clear your Docker Engine's compute queue, and then restart only the specific environment you are currently working on. We provide two tiers of teardown commands for every environment:

**1. Graceful Teardown (Terraform Destroy)**
These commands politely ask Terraform to tear down the infrastructure, giving Kubernetes workloads time to shut down cleanly:
```sh
make tf-down             # Gracefully stops the default dev cluster
make test-tf-down        # Gracefully stops the integration test cluster
make scenario-tf-down    # Gracefully stops the scenario runner cluster

# --- OR ---

make tf-destroy-all      # Gracefully stops ALL clusters
```

**2. Forceful Teardown (Nuclear Kill)**
If the graceful teardowns freeze due to Kubernetes deadlocks, API starvation, or lost state, use these commands to murder the underlying Docker containers and wipe the local state cache. Each one only touches its own workspace:
```sh
make tf-kill             # Forcefully kills the default dev cluster
make test-tf-kill        # Forcefully kills the integration test cluster
make scenario-tf-kill    # Forcefully kills the scenario runner cluster

# --- OR ---

make tf-kill-all         # Forcefully kills ALL clusters
```

> [!WARNING]
> **Gotcha: The "More is Better" Trap (Resource Contention)**
> It's super tempting to bump the replica counts in your `values-local.yaml` to watch Aegis scale, but remember you're running all of this on a local Docker VM or Colima. If you aggressively crank up the replicas for Kafka, Control Planes, or the LLM endpoint, your host machine will choke hard. Services will mysteriously crash-loop, Kafka connections will drop, and pods will hang forever, all down to compute/memory starvation, not code bugs. If things start acting weird, dial back your replicas or bump your Docker VM's RAM allocation!
>
> **Gotcha: Kubernetes OOMKills vs CPU Starvation (JVM Heap Limits)**
> Kafka runs on the JVM. In `values-local.yaml` (which the `intg-test` and `scenario` overlays reuse) the Kafka controller gets a `1536Mi` memory limit and `controller.heapOpts: "-Xmx768m -Xms768m"`, down from the Bitnami chart's default of `-Xmx1024m -Xms1024m`.
> 
> *Do NOT* squeeze the heap much further (e.g. to `512m`). If you restrict Kafka's heap too aggressively, the JVM will churn CPU running Garbage Collection (GC). This CPU spike will cause the Kubernetes `pgrep -f kafka` liveness probes to time out, resulting in Kafka pods continuously crash-looping with `Exit Code 1` (Graceful Shutdown Timeout) due to CPU starvation, drastically slowing down integration tests. Raise the container limit first if you want to play with the heap.

Tilt applies the Helm/Kustomize artifacts. The Composer has a live update rule, so Python tweaks sync into the running pod without an image rebuild. A Go change rebuilds that service's image, the C++ agent is a normal image rebuild too (its gRPC layer stays cached), and stateful infra doesn't reboot on app edits. `Tiltfile.infra` handles the heavy backing services (Kafka, Etcd, the LLM, Mailpit) and can be spun up on its own, which is what the integration tests do.

> [!NOTE]
> **Tiltfile Context Overrides & Port Collision Avoidance**
> Running multiple Kind clusters simultaneously (e.g. leaving a `dev` cluster running while executing `make test-intg` or `make scenario`) easily leads to localhost port collisions. To prevent this, the `AEGIS_ENV` variable switches internal port-forwarding maps between `local`, `intg-test`, and `scenario` modes. The specific port sets mapped to your host are:
> - **local** (`make dev-up`): Kafka (30090-30092), Etcd (36379), LLM (31434), Mailpit (30250)
> - **intg-test** (`make test-intg`): Kafka (30094-30096), Etcd (36380), LLM (31435), Mailpit (30251)
> - **scenario** (`make scenario`): Kafka (30098-30100), Etcd (36381), LLM (31436), Mailpit (30252)
> 
> The `AEGIS_KUSTOMIZE_OVERLAY` env variable pairs with this to ensure the correct overlay is rendered (by default `infra/kustomize/overlays/intg-test` when `AEGIS_ENV=intg-test`, `infra/kustomize/overlays/local` otherwise).

> [!TIP]
> **Configuring the Local LLM Model (Ollama)**
> By default the LLM pod pulls `qwen2.5:0.5b` on its first start into `~/.aegis-ollama-cache` (mounted into the kind nodes), so later clusters reuse it. It's a compact (~400 MB) sub-1B model that reliably generates structured Markdown incident reports without failing formatting validation. You can swap in any Ollama or Qwen model between 0.5B and 2B parameters (e.g., `qwen2.5:1.5b`, `llama3.2:1b`, `gemma2:2b`). The model comes from the Helm values, in two places: `llm.model` is what the pod pulls and `composer.llmModel` is what the Composer asks for, so change both (in `values-local.yaml` for local runs). `OLLAMA_MODEL` in `Tiltfile.infra` is only a build arg for the image; the pod's own `OLLAMA_MODEL` comes from `llm.model`. The pod stays unready until the model is pulled.
>
> [!IMPORTANT]
> **Shared Infrastructure Impact**
> `values-local.yaml` is shared by `make dev-up`, `make test-intg` and the scenario runner, so a model change there hits all three. Ensure any selected model consistently passes both incident report Markdown validation and integration tests.

## Services

- `aegis-control-plane`: The Go brains. Handles ownership, ingestion, failure detection, incident locks, diagnostics, and Kafka publication. Configured via `AEGIS_CP_ID` (required), `AEGIS_CP_ADDRESS`, `AEGIS_GRPC_ADDRESS`, `AEGIS_ETCD_ENDPOINTS`, `AEGIS_KAFKA_BROKERS`, `AEGIS_MEMBERSHIP_INTERVAL`, `AEGIS_FSM_GROUP_ID`, and `AEGIS_GRPC_MAX_MSG_SIZE` (in bytes, for accepting large diagnostic payloads). Telemetry goes through a bounded queue to a pool of workers, so ingest uses every core.
- `aegis-agent`: The C++ GPU worker agent (one per GPU node). Real GPUs via NVML, simulated ones via NVIDIA's nvml-mock, idle-time silent-data-corruption tests via DCGM, sanitized GPU state dumps and stack traces. See [GPU Agent (C++)](#gpu-agent-c) below.
- `aegis-composer`: The Incident Report Composer (Python, FastAPI, Kafka). It grabs diagnostics, formats them via an OpenAI-compatible endpoint, validates the Markdown, appends the exact sanitized GPU artifacts as an appendix, and throws the generated incident report back into Kafka. Also exposes a synchronous API endpoint for quick testing.

#### Composer Configuration
- `AEGIS_COMPOSER_GROUP_ID`: Kafka consumer group for Composer.
- `AEGIS_COMPOSER_INPUT_TOPIC`: Kafka topic Composer consumes from (code default `aegis.diagnostics.collected`; the Helm chart sets `aegis.report.requested`).
- `AEGIS_COMPOSER_OUTPUT_TOPIC`: Kafka topic Composer publishes incident reports to.
- `AEGIS_COMPOSER_INFERENCE_MODE`: `live` (default, the OpenAI-compatible endpoint) or `simulated` (a deterministic stand-in, no model needed). `AEGIS_COMPOSER_SIM_LATENCY_MS` and `AEGIS_COMPOSER_SIM_FAILURE=none|error|invalid_markdown|echo_artifacts` exercise the slow and unhappy paths. `make test-composer-intg` runs the Kafka round trip both ways: against the in-cluster model, and simulated with `echo_artifacts` (no model needed) to check the appendix, the echo stripping and the redaction guard.
- `AEGIS_COMPOSER_ARTIFACT_INLINE_LIMIT`: artifacts up to this many bytes (default `4096`) go into the prompt whole; bigger ones go in as their summary.
- `AEGIS_REDACTION_PATTERNS`: path to the redaction rules (default `contracts/redaction/patterns.json`, the same file the agent compiles in).

> [!NOTE]
> **GPU artifacts: in the prompt for reasoning, in the incident report for evidence**
> The prompt gets a "GPU STATE CONTEXT (reference only)" block (affected GPU, artifact summaries, small artifacts inline) and is told not to reproduce any of it. After generation the Composer strips any copy the model wrote anyway (an appendix-like section, a fenced block mostly made of artifact lines, a run of verbatim lines), validates the body, and only then appends `## Appendix: Diagnostic Artifacts` with the exact content. The prompt and the appendix both go through a last redaction pass first: the LLM endpoint is where data actually leaves the cluster, so the Composer doesn't trust that every producer scrubbed correctly.

> [!TIP]
> **Composer retries**
> If generating or publishing a report fails (say the model endpoint is overloaded), the Composer logs it and retries the same message in-process every 5s, without committing, until it goes through. A message that isn't valid JSON stops the consumer: `/health` then fails, Kubernetes restarts the pod and it reads the same message again.

#### Prompt Injection Overrides
Composer reads its default system architecture and formatting prompts at startup from `/workspace/services/composer/prompts/` (`sys-arch.md`, `report-format.md`). Outside the Helm chart you can override them by passing raw markdown strings into these env vars:
- `AEGIS_COMPOSER_SYS_ARCH_PROMPT`: Overrides the system architecture context.
- `AEGIS_COMPOSER_FORMAT_PROMPT`: Overrides the LLM formatting guidelines.

Alternatively, you can volume mount your custom markdown files over that directory. The chart sets both env vars to empty strings and mounts nothing there, so a Helm install uses the defaults.

- `aegis-sink`: The Go Kafka consumer that handles the final delivery of incident reports to File systems and Email.
  - **File Sink Config**: `AEGIS_FILE_SINK_ENABLED`, `AEGIS_FILE_SINK_PATH` (default `/tmp/aegis-reports`).
  - **Email Sink Config**: `AEGIS_EMAIL_SINK_ENABLED`, `AEGIS_SMTP_HOST`, `AEGIS_SMTP_PORT`, `AEGIS_SMTP_USER`, `AEGIS_SMTP_PASS`, `AEGIS_SMTP_TO`, `AEGIS_SMTP_FROM`.

## GPU Agent (C++)

`services/agent` is C++20, one pod per GPU node (DaemonSet). It measures and reports; it never decides that something is an incident. That's the Control Plane's job, for SDC included.

### Data sources (`AEGIS_TELEMETRY_DATA_SOURCE`)

| Value | GPUs come from | Use it for |
|---|---|---|
| `GPU` | the real driver (`libnvidia-ml.so`, optionally a DCGM nv-hostengine) | GPU nodes |
| `GPU-MOCK` | NVIDIA's [nvml-mock](https://github.com/NVIDIA/k8s-test-infra) `libnvidia-ml.so` and a profile (8x H100, MIG 2x 1g.10gb). Same agent code path as `GPU`; faults come from `nvml-mock-ctl` | kind, black-box tests |
| `SYNTHETIC` (default; `MOCK` still accepted) | a small port of the old Python synthetic collector | fast tests, the scenario runner, machines without GPU tooling |

`GPU` refuses to start if `MOCK_NVML_CONFIG` is set (that's nvml-mock), and `GPU-MOCK` refuses to start without it, so simulated data can't pass for real data. Neither ever falls back to `SYNTHETIC`.

### Identity and GPU type

- `AEGIS_WORKER_ID` (required): Helm sets it to `$(POD_NAMESPACE)--$(POD_NAME)`. Lowercase DNS characters only: a `:` would split the CP's etcd keys.
- `AEGIS_NODE_ID` (required): `$(NODE_NAME)`.
- `AEGIS_GPU_VENDOR`, `AEGIS_GPU_MODEL`, `AEGIS_GPU_DRIVER_VERSION` (optional): pick the provider and are checked against what the driver reports (model is a case-insensitive substring, driver an exact or prefix match). Unset means autodetect. A mismatch, an unsupported vendor (`amd` and `intel` for now, or a name we don't know) or no detectable GPU exits with `78` (EX_CONFIG) and a log line saying why.

Every sample carries all GPUs: index, `GPU-` UUID, PCI bus ID, MIG instances (`MIG-` UUID, GI/CI, profile), vGPU instances, health (`LOST` when it falls off the bus), utilization, memory, temperature, power, throttle reasons, volatile ECC counters, row-remap state and the XIDs seen since the last sample. Board serials and process names are HMAC-pseudonymized with `AEGIS_REDACTION_KEY`.

### Silent data corruption

- **Agent:** runs DCGM's `diagnostic` test (sustained GEMM, every result checked) through `AEGIS_DCGM_HOSTENGINE_ADDR`, and reports the verdict, the `DCGM_FR_*` codes and how many runs in a row each code has failed.
- **Agent scheduling:** a GPU is only tested when it's idle (no compute processes, under 5% utilization for 5 minutes) and not lost. Its first test lands at a random point in the first 24h after the agent sees it, then every 24h ±10%, so a DaemonSet doesn't test every GPU at once; each run takes 60s. Tunable with `AEGIS_SDC_ENABLED`, `AEGIS_SDC_INTERVAL_SECONDS`, `AEGIS_SDC_JITTER`, `AEGIS_SDC_TEST_DURATION_SECONDS`, `AEGIS_SDC_IDLE_UTILIZATION`, `AEGIS_SDC_IDLE_WINDOW_SECONDS`.
- **Control Plane:** `silent_data_corruption` (critical) fires when an integrity code (`DCGM_FR_FAULTY_MEMORY`, `DCGM_FR_MEMORY_MISMATCH`, `DCGM_FR_NAN_VALUE`, `DCGM_FR_L1TAG_MISCOMPARE`) failed twice in a row, or once with uncorrected ECC growth, a row-remap failure or a memory XID (48/63/64/94/95) on the same GPU. "Reproduce before you quarantine", as Meta describes in *Detecting Silent Data Corruptions in the Wild*.
- No hostengine just means no SDC tests, reported in `/ready`. The agent retries the hostengine once a minute, so starting before the GPU Operator's DCGM pod is fine. `GPU-MOCK` runs without one: DCGM diagnostics need a real CUDA device, and the chart sets no hostengine for it. `SYNTHETIC` has an `sdc` mode for exercising the whole path.

### Artifacts and sanitization

The agent captures GPU state dumps (from NVML), XID logs, SDC reports and, in `SYNTHETIC` `model_crash`, a stack trace. Each one is UTF-8 repaired, stripped of ANSI/control characters, run through the redaction rules, capped at 512 bytes per line, summarized and hashed. It's only sent when it changes, plus once on every new stream, so a new owner CP after a redirect still gets it. The rules live in one place, [`contracts/redaction/patterns.json`](contracts/redaction/patterns.json): the agent compiles them in (RE2), the Composer loads them (Python `re`), and both run [`vectors.json`](contracts/redaction/vectors.json) in their tests.

### Health

- `GET /health` (liveness): the collector, the CP stream and the SDC scheduler each tick a heartbeat; 503 if one stalls for more than 3 periods (a long DCGM test declares itself busy first).
- `GET /ready`: GPU provider, collector (a recent sample), CP stream, telemetry queue (`degraded` when full), SDC and admin API. A missing Control Plane shows as `degraded` but stays ready; gating rollouts on the CP would turn a CP outage into an agent outage.
- `POST /simulate` keeps the Python agent's contract (`GET /diagnostics/buffer` is gone until `TriggerDiagnostics` is built). `/simulate` takes GPU faults only in `SYNTHETIC`; in `GPU-MOCK` only agent-process modes (`normal`, `missed_heartbeat`, `freeze`, `network_partition`, `restart`), and in `GPU` it doesn't exist.

### Building and testing

```sh
make agent-build agent-test     # debug build + unit tests (GoogleTest)
make test-agent-intg            # black-box: the binary vs a mock CP, SYNTHETIC and GPU-MOCK
make agent-asan agent-tsan      # sanitizer presets
make agent-tidy agent-fuzz      # clang-tidy, 60s libFuzzer per target (FUZZ_SECONDS)
make agent-bench agent-format agent-image agent-proto
```

All of these except `agent-image` (a plain `docker build` of the whole Dockerfile) run in the pinned builder image (`services/agent/Dockerfile`, target `deps`) with the repo mounted, so any machine with Docker gets the same compiler and dependencies. `AGENT_NATIVE=1` uses the host toolchain instead (cmake and ninja from mise; `mise run vcpkg-bootstrap`). It also needs NVIDIA's `cuda-nvml-dev-13-4` and `datacenter-gpu-manager-4-dev` packages, with their include folders on `CPLUS_INCLUDE_PATH` (the builder image copies the headers into `/usr/local/include`).

### GPU-MOCK locally

```sh
make tilt-gpu-mock-up                                  # local stack, agents on nvml-mock GPUs
make gpu-mock-ctl ARGS="fail --gpu 0 --mode lost"      # -> gpu_lost incident
make gpu-mock-ctl ARGS="temp --gpu 3 95"               # -> gpu_overheat after 3 samples
make gpu-mock-ctl ARGS="reset --gpu all"
```

### Engineering judgements

1. **dlopen, not link.** NVML and DCGM are loaded at runtime through function tables. One binary runs on real drivers and on nvml-mock, a missing symbol means "capability absent" rather than a crash, and the tests swap in fake tables.
2. **GPU-MOCK without nvml-mock's node agent.** nvml-mock can inject its library node-wide through NRI/CDI, but that depends on containerd NRI and its device-plugin machinery, none of which a read-only monitoring pod needs. The chart instead copies `libnvidia-ml.so.1` out of the pinned `ghcr.io/nvidia/nvml-mock:0.6.0` image in an initContainer, mounts the profile from a ConfigMap (`infra/helm/aegis/files/gpu-mock`, rendered by nvml-mock's own chart), and keeps a sidecar with `nvml-mock-ctl` in it. `make gpu-mock-ctl` execs into that sidecar to write the overrides file, which the library re-reads every second. Every GPU value still comes from nvml-mock; the agent can't tell the difference.
3. **Builder image with prebuilt dependencies.** vcpkg (tag `2026.07.29`) builds gRPC, protobuf and friends once, into the `deps` layer, with one release-only triplet used as both host and target (`services/agent/cmake/triplets`). The first `make agent-build` is slow (tens of minutes); every preset after that reuses the layer. CMake 4.4.4 comes from Kitware's tarball because vcpkg at that tag needs CMake 4 and Debian trixie ships 3.31. apt is pinned to a `snapshot.debian.org` date.
4. **Official NVIDIA headers, not vendored.** The builder image takes `nvml.h` from `cuda-nvml-dev-13-4` (13.4.92) and the DCGM headers from `datacenter-gpu-manager-4-dev` (4.7.0), straight from NVIDIA's apt repo with sha256 checks. go-nvml's copy of `nvml.h` wasn't an option: it wraps every handle in a struct for cgo.
5. **Strictly increasing timestamps.** The CP treats the agent timestamp as a sequence number and drops anything not newer than the last sample. NTP stepping the agent clock back used to silently drop samples until the clock caught up. The agent now never emits a timestamp that isn't at least 1µs past the previous one.
6. **512-byte line cap.** It keeps hostile input in check, and keeps the artifact lines in an email well under SMTP's 998-character limit.
7. **TSan runs with ASLR off.** On 6.x kernels ThreadSanitizer dies with "unexpected memory mapping" because mmap randomization uses more bits than its shadow layout expects. The tsan preset runs the tests under `setarch -R`, and `make agent-tsan` starts its container with `--security-opt seccomp=unconfined` so `setarch` may call `personality()`. Only that target is affected. gRPC and abseil come from vcpkg uninstrumented, so TSan can't see their locking and flags races inside their frames that aren't real; the tsan preset therefore skips the stream-client and HTTP-server tests (they run under ASan/UBSan and debug) and concentrates on the agent's own synchronization.
8. **`AEGIS_REDACTION_KEY` comes from a Secret** you name in `agent.redactionKeySecret.name`. It's empty by default, and then each agent picks a random key, so pseudonyms only match within one process lifetime.
9. **clang-tidy runs two jobs by default.** Each process parses the gRPC/protobuf headers and needs 1-2 GB. Running one per core took down an 8 GB Colima VM, Docker daemon included. `make agent-tidy TIDY_JOBS=8` on a bigger machine. The generated protobuf sources aren't linted (`aegis_proto` clears `CXX_CLANG_TIDY`).

## Kafka Topics

- `aegis.incident.detected`
- `aegis.diagnostics.requested`
- `aegis.diagnostics.collected`
- `aegis.report.requested`
- `aegis.report.generated`
- `aegis.report.delivery.requested` (reserved, unused)
- `aegis.report.delivery.status`
- `aegis.report.delivery.retry` (reserved, unused: the sink retries in-process)
- `aegis.report.delivery.dlq`
- `aegis.cp.corrupt-fsm.dlq`

## DLQ Log Compaction Semantics

`aegis.cp.corrupt-fsm.dlq` is the one compacted topic (`cleanup.policy: compact`). The rest, `aegis.report.delivery.dlq` included, are time-retained (`cleanup.policy: delete`).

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

## Workflows

**Incident report workflow:**

```text
Agent (sanitized telemetry + GPU artifacts) -> gRPC -> CP (deterministic incident, GPU context) -> Kafka -> Composer (redaction guard -> AI endpoint -> verbatim artifact appendix) -> Kafka generated incident report
```

**Sink fanout workflow:**

```text
Kafka generated incident report -> Go Sink Workers -> File + Email -> status/DLQ topics
```

## Observability

Every service logs to stdout in one format, through the shared loggers (`services/pkg/logger` for Go, `services/pkg/pylogger` for Python, `services/agent/src/log` for C++). Each line has a component, an event, a short message and key/value fields:

```text
YYYY-MM-DD HH:MM:SS.mmm [LEVEL] [instance_id] [COMPONENT] [EVENT] | msg="..." key="value"
```

`LOG_FORMAT=json` gives one JSON object per line instead. We pass correlation IDs across gRPC, Kafka, Composer, the Sinks, and even CP owner redirects so you never lose the thread.

There's no metrics exporter. The names you'd alert on (`aegis_fsm_illegal_transitions_total`, `aegis_fsm_stuck_incident`, `aegis_fsm_corrupt_marker_detected`) are a `metric` field on the matching log lines.

## Configuration & Environment Variables

Aegis services are configured heavily via environment variables. Recently added/modified variables include:

- **`AEGIS_DEBUG`**: (Control Plane, Sink, Composer, Agent) Set to `true` to enable verbose `DEBUG` level structured logging; the Control Plane also takes `1`. Default is `false`.
- **`AEGIS_INCIDENT_ID_TUMBLING_WINDOW`**: (Control Plane) Defines the size of the tumbling time window for deterministic incident deduplication (e.g. `1m`, `5s`). Default is `1m`.
- **`AEGIS_QUEUE_SIZE`**: (Control Plane) Size of the telemetry queue in front of the ingest workers. Default is `256` (zero or a negative value gives 64).
- **`AEGIS_HEARTBEAT_EXPIRY_SECONDS`**: (Control Plane) Default is `15`. CP expiry seconds must be far greater than the agent's interval (`AEGIS_HEARTBEAT_INTERVAL_SECONDS`, default `5`) to accommodate various delays (e.g., network latency, compute delays, and agent pod/container(a DaemonSet) restarts by the Kubernetes cluster manager) in order to avoid a `missed_heartbeat` incident storm. The Helm values ship `30` against an agent interval of `15`.
- **`AEGIS_FSM_WATCHDOG_INTERVAL_SECONDS`**: (Control Plane) How often the Watchdog scans. Default is `300`.
- **`AEGIS_FSM_WATCHDOG_STUCK_THRESHOLD_SECONDS`**: (Control Plane) Time in seconds before an incident state is considered stuck by the watchdog. Default is `900` (15m), in code and in the Helm values.
- **`AEGIS_FSM_DEFERRAL_TTL_SECONDS`**: (Control Plane) Lease, in seconds, on a deferred out-of-order event. Default is the stuck threshold plus 120s, so `1020`.
- **`AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS`**: (Control Plane) How close to expiry (in seconds) a deferred event has to be for the Watchdog to mark its FSM corrupt. Default is `120`.

## Disaster Simulation (Scenario Runner)

End-to-End tests are great for binary CI/CD pipelines, but they absolutely suck for demonstrating system resilience at async scale. 
To actually prove Aegis's fault tolerance, we built a **Scenario Runner**.

Instead of a rigid test, the Scenario Runner is a chaos script that injects staggered faults into a multi-node cluster (several CP replicas, one agent per kind worker node) and checks the incident FSM in Etcd wherever a stage asks it to. You get to watch the system detect, report and recover in real time.

### Example: Successful FSM Validation
1. **Trigger the scenario:**
   ```bash
   make scenario FILE=scripts/scenario-runner/examples/incident-handling.yaml
   ```
2. **Observe the system react:**
   👉 [Click here to view the live filtered logs for this incident in Tilt](http://localhost:10354/r/(all)/overview?term=scenario-latency)

> [!TIP]
> **Engineering Decision: Unified Observability UX**
> Pre-filtered Tilt links (like the one above, and the `/regex/` ones the runner prints from `show_urls_with_regex`) cut through the noise of every background pod, so you can follow a single `correlation_id` hopping from Agent -> CP -> Kafka -> Composer -> Sink.

### Advanced Scenario Primitives
The Scenario Runner manipulates the cluster in real time. It supports injecting deterministic faults like `latency_spike` directly into agent processes (via `POST /simulate` on agents running the `SYNTHETIC` data source), as well as plain Kubernetes primitives to simulate catastrophic infrastructure failure:
- **Agent-process faults**: `missed_heartbeat` keeps an agent running but silent, so the CP's heartbeat expiry raises the incident. Deleting the pod would not: on SIGTERM the agent says goodbye and the CP stops tracking it.
- **`kubectl_scale`**: Scale a Deployment (e.g. the composer to zero) to stall the pipeline and watch the watchdog flag the stuck incident.
- **`env_overrides` (Dynamic Kustomize Injection)**: To force edge cases (like heartbeat timeouts), the runner injects scenario-specific environment variables into the workloads via Kustomize strategic merge patches, without touching the shared overlays.

## Testing

```sh
make test-unit             # Go, Python (composer) and C++ (agent) unit tests
make test-agent-intg       # agent black-box tests, no cluster needed
make test-intg             # brings up its own kind-aegis-intg-test cluster and infra first
```

Test layout:

- `tests/unit/`: fast, isolated Python unit tests (the composer). Go unit tests sit next to their packages, and the agent's in `services/agent/tests`.
- `tests/integration/`: component-boundary tests for the agent and the composer, plus the shared `testutils`. The Go integration tests live next to their code (`services/**/*_integration_test.go`).

> **Note on Integration Testing State:** The `test-*-intg` targets provision their own cluster and infra, so nothing has to be running first. The tests handle their own state cleanup before executing. To keep things fast, Kafka state wiping is scoped *only* to the topics touched by the specific test (e.g., `kafka:aegis.incident.detected,aegis.diagnostics.requested`).

### Engineering Decisions & Test Infrastructure

1. **Worker ID = pod instance, plus a node ID**: `AEGIS_WORKER_ID` is `$(POD_NAMESPACE)--$(POD_NAME)` and `AEGIS_NODE_ID` is `$(NODE_NAME)`, both from the Downward API. An incident then names the exact agent instance and the node it ran on, which is what you need once pods get rescheduled. The catch is that every rollout retires worker IDs for good. So an agent says goodbye on SIGTERM (a last sample with `lifecycle=SHUTTING_DOWN`), and the CP stops tracking it instead of raising a `missed_heartbeat` for every replaced pod. A late sample from before the goodbye can't bring it back. A crashed or killed pod still produces a `missed_heartbeat`, as it should.
2. **Heartbeat Tolerance & Network Jitter**: The Agent ping interval (`AEGIS_HEARTBEAT_INTERVAL_SECONDS`) and the Control Plane expiry window (`AEGIS_HEARTBEAT_EXPIRY_SECONDS`, Helm `controlPlane.heartbeatExpirySeconds`) are separate knobs on purpose.

   > [!WARNING]
   > The Control Plane's heartbeat expiry must **ALWAYS** be configured significantly higher (e.g. 3x) than the Agent's ping interval!
   > If the Agent pings every 5s, the CP expiry should be 15s (those are the code defaults). This 10s buffer absorbs network jitter, queuing delays, and "Stop-The-World" (STW) Garbage Collection pauses in Go, preventing healthy GPUs from being falsely flagged as dead.

To keep testing consistent and the output clean, we stick to a few conventions:

1. **Go Test Runner (`gotestsum`)**: We don't run `go test` directly because it can be messy. The `Makefile` runs `gotest.tools/gotestsum` at `GOTESTSUM_VERSION` (v1.13.0) for all Go tests. You get colorized output and clean summaries: `--format testname` by default, and `--format standard-verbose` with `VERBOSE=1` so logs stream as they happen.
2. **Python Test Runner (`pytest`)**: Our Python `Makefile` targets always pass `--color=yes` because nobody likes reading raw monochrome logs, plus `--log-cli-level=WARNING` (`INFO` and `-s` with `VERBOSE=1`).
3. **Optimized Kafka State Wiping**: Wiping state between tests by deleting and recreating Kafka topics is agonizingly slow. Instead, we use a custom Python script (`scripts/wipe_infra_state.py`) that queries `infra/kafka/topics.yaml` for partition limits and deletes records in *exactly* the scoped topics via `kafka-delete-records.sh` (e.g. `"kafka:aegis.report.generated"`). It's a lot faster than tearing down topics or bouncing JVM containers.
4. **Cyan Test Logs**: Test-progress prints are cyan so you can spot your test boundaries inside the noisy async app logs: Go's `LogInfo` (`tests/integration/testutils/infra.go`) prints a `[TEST: <name>]` prefix, and Python's `log_info` (`scripts/wipe_infra_state.py`) prints the message on its own.
5. **Isolated Integration Test Cluster**: All integration tests target a dedicated Kind cluster (`aegis-intg-test`) with its own host ports (`AEGIS_ENV=intg-test`), so they don't share state or ports with your dev cluster. You don't manage this: invoking `make test-intg` fires up `tests/integration/testutils/ensure_test_infra.py`. It provisions the cluster (`make test-tf-up`), kills any process hogging the test ports, spins up `tilt` in the background, and waits for the services (including the heavy LLM) and the `init-kafka` Tilt resource that creates the topics. If the infra is already up, it returns straight away. Heads up: creating the cluster runs `pkill tilt`, and clearing the ports kills every `resilient-port-forward.sh`, so a running `make dev-up` session loses its Tilt and port-forwards too.

   > [!WARNING]
   > `make test-intg` creates the cluster through Terraform's kind provider, and kind switches your active `kubectl` context to the newly created cluster. If you run tests in a background tab, be aware that your active terminal context might unexpectedly switch on you!
   
   > **Hack / Gotcha (inotify limits):** We run ~15 microservices concurrently during testing, so Tilt tries to stream logs for all of them at once. This blows past the default Linux `fs.inotify.max_user_instances` limit (128) on the Kind node, throwing annoying `failed to create fsnotify watcher: too many open files` errors. Instead of forcing everyone to manually bump sysctl limits on their Mac or Docker VM, the Terraform cluster boot process uses a `null_resource` to sneak in a dynamic sysctl hack (`fs.inotify.max_user_instances=512`) directly inside the Kind node container before handing off to Tilt. It's held up fine so far.

### How-to: Running Specific Tests

To run tests individually and still get all our custom formatting and state clearing wrappers:

- **Run all tests**: `make test` (or `make test-unit` for the fast half)
- **Run all integration tests**: `make test-intg`
- **Start test infrastructure with HUD**: `make tilt-test-infra-up` (can be run manually before `make test-intg` to view the infrastructure spin-up via Tilt's interactive UI on port 10352)
- **View integration test infra logs**: `make test-tilt-logs`
- **Clear test ports manually**: `AEGIS_KUBE_CONTEXT="<context>" make clear-tilt-ports` (frees that context's Tilt and infra ports, and kills every `resilient-port-forward.sh` along the way, whatever its context)
- **Run specific Go integration test**: `go run gotest.tools/gotestsum@v1.13.0 --format standard-verbose -- -count=1 -tags=integration -run TestIntegration_SinkService_FileSink ./services/sink`
- **Run a specific agent black-box test**: `make test-agent-intg PYTEST_FLAGS="-s -k test_gpu_mock_faults_come_from_nvml_mock_ctl"`
- **Run specific Python integration test**: `PYTHONPATH=. python3 -m pytest -s --color=yes --log-cli-level=INFO tests/integration/composer/test_composer_integration.py`
  > **Note for Composer Tests:** The Composer integration test (`test_composer_integration.py`) generates a real incident report using the local LLM and writes the resulting markdown file to `docs/services/composer/local/artifacts/` for manual inspection.
- **Restart Tilt**: If an anomaly persists (e.g. out of memory because you reduced limits), you can always restart the test infra's Tilt with `make tilt-test-infra-up` (`make tilt-infra-up` is the dev cluster's).
- **Pre-provision Kafka Topics**: You MUST run `tests/integration/testutils/ensure_test_infra.py` (it waits for the `init-kafka` Tilt resource that creates the topics) before directly running any integration tests locally via your IDE or raw Go/Python commands. Running the tests via the Makefile (e.g., `make test-intg`) already covers this automatically. Tests assume standard topics already exist; they only dynamically provision randomized/namespaced test topics.

## Wiping State

- **Wipe all test state**: Run `make wipe-infra-state AEGIS_KUBE_CONTEXT="kind-aegis-intg-test"`
- **Wipe infra state manually**: `AEGIS_KUBE_CONTEXT="kind-aegis" make wipe-infra-state TARGETS="etcd kafka:aegis.incident.detected,aegis.diagnostics.requested"` (Targets are space separated, and a `kafka:` target takes a comma-separated topic list. The `AEGIS_KUBE_CONTEXT` environment variable governs which cluster is targeted; you MUST provide it explicitly. If wiping your dev cluster, pass `AEGIS_KUBE_CONTEXT="kind-aegis"`. If wiping tests, pass `AEGIS_KUBE_CONTEXT="kind-aegis-intg-test"`).

**Useful Flags:**
- `VERBOSE=1` (e.g., `make test-intg VERBOSE=1`): Instructs the underlying test runners (`pytest`, `gotestsum`) to stream all debug output and inner service logs as they run, and also pipes the background Control Plane subprocess logs to your terminal for Go integration tests. By default (`VERBOSE=0`), integration tests run in a quiet mode and only print the results of the tests themselves to keep your terminal clean.
- `AEGIS_KUBE_CONTEXT` (No default): `make wipe-infra-state` and `make clear-tilt-ports` refuse to run without it, because they can be highly destructive to state. `make init-kafka` takes it too, but falls back to your current context.

## Watchdog Sharding
Rather than introducing a distributed locking mechanism (like a Etcd lock per FSM or a leader-election algorithm) for Watchdog duties, we reused the exact same Consistent Hash Ring used by the data plane routing. This gives us:
1. **Symmetry:** The same node that handles a worker's telemetry also runs the Watchdog checks for it.
2. **Simplicity:** No new infrastructure, dependencies, or complex race-condition mitigation are required.
3. **Resilience:** The Watchdog's share of workers rebalances along with normal control-plane scaling and failover.

## Helm, Kustomize, and Deployment Environments

Helm owns the reusable cloud chart under `infra/helm/aegis`. We employ a hybrid architecture where Kustomize orchestrates the rendering of the Helm chart for specific environments, located under `infra/kustomize/overlays/`. Terraform under `infra/terraform/local` is strictly optional and just provisions the local foundation; Aegis expects to deploy into an existing cluster without relying on Terraform.

### Engineering Judgment on Production Defaults
We keep Kustomize overlays for `local`, `dev`, `intg-test`, `staging`, `scenario` and `gpu-mock`, plus a `prod` skeleton. `local`, `dev` and `staging` have their own `values-<env>.yaml`; `intg-test`, `scenario` and `gpu-mock` reuse `values-local.yaml`. However, **we intentionally omit a default `values-prod.yaml` for production**.  
This is a conscious security and engineering decision to ensure that default configurations (such as weak passwords, open NodePorts, or debug modes) are never accidentally pushed to production. An engineer or an automated CI/CD pipeline must explicitly provide a hardened production values file to successfully deploy to production.

> [!WARNING]
> **SECURITY WARNING: DRY Kustomize & LoadRestrictionsNone**
> To keep our Helm configuration DRY across local environments, the `intg-test`, `scenario` and `gpu-mock` Kustomize overlays do not duplicate the massive `values-local.yaml` file. Instead, their `HelmChartInflationGenerator`s point to `valuesFile: ../local/values-local.yaml` and override specific fields (like `nodePorts`) using `valuesInline`. 
> Because they read a file outside their direct folder hierarchy, you MUST pass the `--load-restrictor LoadRestrictionsNone` flag to Kustomize to bypass the default security sandbox. 
> 
> **Yes, our `Tiltfile.infra` intentionally uses this flag.** That's fine because Aegis is a trusted, internal monorepo. **Do NOT add untrusted GitHub repository URLs or remote resources to any `kustomization.yaml` file in the `/infra` directory.** A malicious remote resource could exploit `LoadRestrictionsNone` to read arbitrary files (like SSH keys or AWS credentials) from your developer machine during a local `tilt up`.

### Usage Guides

The infrastructure deployment instructions are split into two categories:

#### 1. Development Use Case

For active development, contributing, and testing against the source repository, we use a combination of Terraform, Tilt, and Kustomize to orchestrate the Helm chart across environments.

**Local Development (with Live Updates)**:
We use a wrapper command that first provisions the local Kind cluster via Terraform and then attaches Tilt for live updates.
```sh
make dev-up
```

**Manual Local Deployment**:
```sh
kustomize build --enable-helm infra/kustomize/overlays/local | kubectl apply -f -
```
**Development & Staging Environments**:
```sh
kustomize build --enable-helm infra/kustomize/overlays/dev | kubectl apply -f -
# OR
kustomize build --enable-helm infra/kustomize/overlays/staging | kubectl apply -f -
```
**Production Kustomize Deployment**:
Since there are no default production values, supply your own `values-prod.yaml` first:
```sh
cat <<EOF > infra/kustomize/overlays/prod/values-prod.yaml
# Production overrides go here
EOF
kustomize build --enable-helm infra/kustomize/overlays/prod | kubectl apply -f -
```

#### 2. Deployment Use Case

The chart isn't published to a Helm repository, so install it straight from the repo:

1. Create your hardened `values-prod.yaml` securely. The chart's image defaults (`aegis-<service>:latest`) are the locally built images, so point each service's `image` at images you've pushed.

2. Deploy the chart to your cluster:
```sh
helm install aegis-production infra/helm/aegis --namespace aegis-system --create-namespace -f values-prod.yaml
```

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
Every Control Plane runs a background Watchdog that scans the FSM states it owns in Etcd every `AEGIS_FSM_WATCHDOG_INTERVAL_SECONDS`, looking for stuck incidents, corrupt DLQ markers and deferred events about to expire.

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

## Disaster Simulation & Scenario Runner

SREs can run disaster scenarios against a local `kind` cluster with `scripts/scenario-runner/runner.py`. Faults land on randomly picked agents, unless a stage targets the pods of an earlier stage (`target_ref_id`).

The runner orchestrates multiple control planes and agent daemonsets on the cluster, executing a sequence of time-delayed faults directly against the agent instances.

### How-To: Writing and Executing Scenarios

Scenarios are defined in YAML. A sample configuration with all available opcodes is available at `scripts/scenario-runner/scenario.sample.yaml`.

```sh
# Execute a scenario (append ARGS="--verbose" or ARGS="-v" to show all debug/subprocess logs in the console)
make scenario FILE=<path-to-scenario.yaml> [ARGS="--verbose"]
```

Actions: `print`, `wait`, `pause`, `inject_fault`, `wait_for_fsm_state`, `kafka_produce_message`, `aegis-cli` and `kubectl_scale`. The runner exits non-zero if a stage fails, so a scenario doubles as an end-to-end check. Working examples live in `scripts/scenario-runner/examples/`.

> [!WARNING]
> **FSM CORRUPTION WARNING IN SCENARIOS**
> If a scenario uses the `aegis-cli` action with `--force` before the FSM settles, it can race the CP's own transitions (see the CLI section above). Wait for `DELIVERED` with `wait_for_fsm_state` before resolving.

### Local & Integration Test Logging
The Control Plane integration tests (`make test-control-plane-intg`) spawn local CP processes (`cp-a`, `cp-b`), and the scenario runner drives Tilt in the background, so their logs aren't in one place and would clutter the test output. So both write to files:
- **Scenario Runner:** Core orchestrator logs are exported to `/tmp/aegis_scenario_runner_<timestamp>.log`, and Tilt's output to `/tmp/aegis_scenario_tilt.log`.
- **Control Plane Local Subprocesses:** The integration test harness streams complete `DEBUG` level control-plane logs to `/tmp/aegis-integration-tests-cp--<id>--<YYYYMMDD_HHMMSS>.log` regardless of whether the `AEGIS_TEST_VERBOSE` flag is enabled.

When diagnosing tricky split-brain, sharding, or watchdog race conditions locally, check these `/tmp` files to trace exact FSM state transitions across nodes.

> [!WARNING]
> **Performance Warning on Large Clusters:** 
> Running `kind` locally means all Kubernetes nodes are massive Docker containers sharing your host's CPU pool. Anecdotally, attempting to scale to `node.count: 7` on an 11-core M3 Pro choked the Kubernetes API server due to CPU starvation, causing `TLS handshake timeout` errors during `kubectl apply`. A `node.count` of 3 to 5 is the sweet spot for local simulations without starving your host machine!
>
> The scenario runner uses **Smart Node Caching**: If you repeatedly run scenarios with the exact same total node count, the script applies the infra updates and skips cluster recreation. However, if you change `node.count` between runs, the runner *must* completely destroy and rebuild the cluster to provision the new worker nodes, which takes several minutes.

## Technologies Used

**Languages and protocols:** Go, C++20 (agent: CMake, vcpkg, GoogleTest, libFuzzer), Python 3.13, protobuf, gRPC, JSON event envelopes, Markdown.
**GPU tooling:** NVML, DCGM (diagnostics for SDC), nvml-mock / nvml-mock-ctl for simulated GPUs.
**Distributed systems:** consistent hashing with virtual nodes, Etcd TTL membership leases, Etcd incident locks, bounded queues, min-heap heartbeat expiry, deterministic incident IDs, Kafka offset fencing, DLQ topics.
**Infrastructure:** Kubernetes, Helm, Kustomize, Kind, Tilt, Terraform, mise.
**Data and messaging:** Kafka, Etcd.
**Observability:** one structured log format across Go, Python and C++, correlation IDs end to end.
**AI integration:** an OpenAI-compatible `/chat/completions` endpoint (Ollama in the local stack).
**Security and hardening:** Kubernetes Secrets; the chart's defaults run every Aegis workload non-root with all capabilities dropped (the local values run the LLM pod as root).

## API Reference

- [`docs/api/grpc.md`](docs/api/grpc.md) — gRPC services, messages, and connection notes
- [`docs/api/kafka.md`](docs/api/kafka.md) — Kafka topics, envelope schema, and payload shapes
