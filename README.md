# Aegis

## Overview

Aegis is a watchdog control plane for your GPU/AI infra. It sits completely out-of-band so it never bottlenecks your actual inference requests. A C++ agent sits on every GPU node, reads the GPUs through NVML, and streams heartbeats, per-GPU telemetry and sanitized GPU artifacts to a Go control plane. The Go backend handles all the heavy lifting: sharding, deterministic failure detection, acquiring Etcd locks, and publishing incident events to Kafka. Finally, a downstream Composer service spits out a neat postmortem and hands it to sink workers for delivery.

We treat inference servers (vLLM, KServe, Triton), file paths, and Email SMTP as external, black-box systems. Aegis integrates with them through narrow adapters. The golden rule: we never let a flaky AI endpoint dictate whether a worker is actually dead.

## Problem Statement

AI infra is messy. GPUs overheat, VRAM blows up, model servers crash, and networks randomly partition. We needed a deterministic way to catch these failures instantly, grab diagnostic context before it's lost, and fan out a useful postmortem—all without letting our observability tools couple tightly to our delivery systems.

## Architecture Summary

- Agents identify as `worker_id` = the agent pod (`<namespace>--<pod>`), plus `node_id` (the Kubernetes node) and the GPU UUIDs (physical `GPU-...`, MIG `MIG-...`, vGPU), and connect to the Control Plane (CP) via bootstrap URLs.
- The Go CPs register themselves in Etcd and build a shared, in-memory consistent hash ring.
- If an agent hits the wrong CP, the CP simply returns a network redirect hint to the rightful owner.
- Worker state follows a strict state machine: `HEALTHY -> SUSPECTED -> DIAGNOSTICS_TRIGGERED -> DIAGNOSTICS_COLLECTED -> POSTMORTEM_REQUESTED -> POSTMORTEM_GENERATED -> DELIVERY_IN_PROGRESS -> DELIVERED/DELIVERY_FAILED -> RESOLVED`.
- Kafka acts as the durable spine, carrying all incident, diagnostic, postmortem, retry, and DLQ events wrapped in a common envelope.
- The Composer only reaches out to an OpenAI-compatible endpoint *after* we've deterministically caught an incident.
- Go Sink Workers handle the final mile: dumping postmortems to local files or Email via SMTP, complete with idempotency, retries, and dead-letter queues.

## Control Plane FSM Architecture & Formal Verification

Aegis enforces a mathematically rigorous, deterministic Finite State Machine (FSM) to govern GPU/AI worker lifecycle state across distributed control plane replicas and asynchronous Kafka pipelines. 

### 1. Per-Error-Type State Tracking & Mutex Separation
To prevent concurrent failure signals on a single GPU node from clobbering one another, authoritative FSM state is stored in Etcd keyed by composite tuple `(worker_id, error_type)` under `aegis:cp:state:worker:<worker_id>:<error_type>`. This ensures that a transient non-fatal warning (e.g., `GPUOverheat`) operates independently from a concurrent hardware fault (`ECCBurst`).

#### Engineering Judgement: Etcd Key Namespaces & Infrastructure Wiping
To enable blazing-fast, safe infrastructure resets during integration and chaos testing, Aegis strictly segregates its Etcd keys into two distinct namespaces:
- **`aegis:cp:chashring:*`**: Reserved exclusively for ephemeral Control Plane membership leases and consistent hash ring state. These keys are heavily cached by test assertions and MUST NEVER be deleted during a test run to avoid triggering artificial ring-rebalance delays.
- **`aegis:cp:state:*`**: The general umbrella prefix for all operational data. When a test finishes, `wipe_infra_state.py` performs a lightning-fast, surgical wipe by simply calling `etcdctl del "aegis:cp:state:" --prefix`. This instantly purges all incident data while keeping the Control Plane ring perfectly stable. Key formats under this namespace include:
  - `aegis:cp:state:worker:<worker_id>:<error_type>`: Authoritative FSM state.
  - `aegis:cp:state:fsm:lock:<worker_id>:<error_type>`: Distributed mutex locks.
  - `aegis:cp:state:defer:<worker_id>:<error_type>:<event_type>`: Deferred out-of-order FSM events.
  - `aegis:cp:state:dlq:corrupt:<worker_id>:<error_type>`: FSM corruption markers (dropped by the Watchdog).

#### Engineering Judgement: Short-Lived Mutex vs. Authoritative FSM State
Aegis decouples short-lived distributed mutex locks (`aegis:cp:state:fsm:lock:<worker_id>:<error_type>`, default TTL 10m) from long-lived authoritative FSM state (`aegis:cp:state:worker:<worker_id>:<error_type>`). 
- **The Short-Lived Mutex Lock** prevents race conditions across the *entire* lifecycle, perfectly synchronizing concurrent Control Plane replicas during initial suspicion (`SUSPECTED`) as well as synchronizing the CP with the asynchronous `FSMConsumer`. If a CP node experiences a Stop-The-World GC pause mid-transition, the unified lock ensures that downstream Kafka consumers safely block until the authoritative state is securely persisted.
- **The Authoritative FSM State** persists the end-to-end incident lifecycle (`HEALTHY -> ... -> RESOLVED`) across asynchronous downstream services (Composer and Sinks). If diagnostics collection or LLM postmortem composition exceeds 10 minutes, the distributed mutex lock expires safely while the authoritative FSM state prevents duplicate incident triggering for that failure mode.

#### Engineering Judgement: FSM Handoff via Etcd Between Control Planes
Control Plane replicas are entirely stateless regarding FSM logic, relying exclusively on Etcd for state handoff. If a CP node crashes or the consistent hash ring rebalances due to scaling, the newly assigned CP node for a given `worker_id` seamlessly inherits the exact FSM state, timeline, and correlation IDs from Etcd. This prevents "dropped incidents" and "duplicate postmortems" during Kubernetes autoscaling or rolling updates. Furthermore, because Etcd is the singular FSM authority, any state updates produced by asynchronous Kafka consumers (e.g., the downstream Composer emitting `POSTMORTEM_GENERATED`) are safely and deterministically applied to the FSM regardless of which CP replica happens to consume the Kafka event.

### 2. State Transition Matrix
Worker state progresses through a strict, formally verified sequence:
`HEALTHY -> SUSPECTED -> DIAGNOSTICS_TRIGGERED -> DIAGNOSTICS_COLLECTED -> POSTMORTEM_REQUESTED -> POSTMORTEM_GENERATED -> DELIVERY_IN_PROGRESS -> DELIVERED/DELIVERY_FAILED -> RESOLVED`.

| From State | Allowed Target States |
| :--- | :--- |
| `HEALTHY` | `SUSPECTED` |
| `SUSPECTED` | `DIAGNOSTICS_TRIGGERED`, `RESOLVED` |
| `DIAGNOSTICS_TRIGGERED` | `DIAGNOSTICS_COLLECTED` |
| `DIAGNOSTICS_COLLECTED` | `POSTMORTEM_REQUESTED` |
| `POSTMORTEM_REQUESTED` | `POSTMORTEM_GENERATED` |
| `POSTMORTEM_GENERATED` | `DELIVERY_IN_PROGRESS` |
| `DELIVERY_IN_PROGRESS` | `DELIVERED`, `DELIVERY_FAILED` |
| `DELIVERY_FAILED` / `DELIVERED` | `RESOLVED` |

#### Corrupt FSM Handling & Non-Panic Guarantee
Control plane routing and state transitions are deterministic: **the Control Plane never panics on illegal FSM transitions or malformed state messages**. If an illegal state transition is attempted:
1. The transition is rejected and logged with structured error context.
2. The counter metric `aegis_fsm_illegal_transitions_total` is incremented.
3. An immutable corrupt-FSM marker is written to Etcd (`dlq:corrupt:<worker_id>:<error_type>`).
4. The event is routed immediately to the dead-letter queue topic `aegis.cp.corrupt-fsm.dlq` for SRE inspection and alerting.
5. The Kafka event is then committed, not retried. The marker already freezes the FSM, so a retry can't succeed and would only hold up every event behind it on the partition.

> [!IMPORTANT]
> **FSM Integrity Rule**
> The presence of a DLQ marker strictly blocks *any* subsequent FSM transitions—even technically valid ones. This enforces strict idempotency and freezes the timeline of a compromised state machine until it is manually repaired by an SRE using `--fix-corrupt-fsm`.

### 3. Out-of-Order Kafka Event Deferral (FSM Integrity)
In a highly distributed, asynchronous environment like Aegis, Kafka events can arrive out of order. A classic race condition exists between the `Composer` (which generates postmortems) and the `Sink` (which delivers them):
If the Composer successfully publishes `aegis.postmortem.generated`, the Sink instantly triggers and may publish `aegis.postmortem.delivery.status` (DELIVERED) back to the Control Plane *before* the Control Plane has actually consumed the `POSTMORTEM_GENERATED` event.

To prevent the FSM from throwing an illegal transition error (`POSTMORTEM_REQUESTED` -> `DELIVERED`), the Control Plane intercepts premature `DELIVERED` events. Instead of flagging the FSM as corrupt, it **defers** the event by temporarily buffering the raw Kafka payload into a Etcd key (`aegis:defer:<worker_id>:<error_type>:<event_type>`).

Once the delayed `POSTMORTEM_GENERATED` event finally arrives, the Control Plane fast-forwards the FSM to `POSTMORTEM_GENERATED`, dynamically pulls the deferred `DELIVERED` event from Etcd, and recursively applies it—cleanly completing the incident lifecycle without losing data or stalling the partition.

If the prerequisite event never arrives, the background Watchdog automatically scans expiring deferral keys and will force a DLQ corruption marker to highlight the missing upstream dependency.

## Cloud Deployment Notes

Built for K8s. We use Helm and Kustomize to spin up the standalone Aegis services alongside Kafka, Etcd, PostgreSQL, MinIO, a mock Slack webhook, and an OpenAI-compatible LLM endpoint (like vLLM). We lean on Kubernetes for the boring stuff (DNS, scheduling, secrets, autoscaling) so Aegis code can focus entirely on shard routing, failure detection, state transitions, and correlation propagation.

## Local Validation

> [!CAUTION]
> **Not for Production**
> The `Makefile` and scripts provided in this repository are strictly designed for local development, testing, and CI environments. Because they export hardcoded flags (like `AEGIS_DEBUG=1` on verbose runs), execute dynamic sysctl hacks, and perform highly destructive infrastructure wipes, you MUST NOT use the Makefile targets to manage or deploy production environments.

How to run this beast locally:

1. Your developer filesystem stores the repository.
2. We rely heavily on [mise](https://mise.jdx.dev/) to pin our toolchains and CLIs so nobody has "works on my machine" issues.
3. Kind, Minikube, or k3d handles the actual Kubernetes workloads.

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
make dev-up-0-lite     # Fast clean slate: forcefully wipes K8s namespaces without destroying the underlying cluster
make scenario          # Provisions a custom topology and runs chaos injection testing 
```

*See [Troubleshooting & Common Issues](#troubleshooting--teardown) below if things crash or run incredibly slow.*

> [!NOTE]
> **Hack / Gotcha: Fast Teardowns without Finalizer Deadlocks**
> If you've ever had a cluster hang during teardown, you know the pain of Kubernetes finalizers deadlocking when a Kubelet refuses to release a volume mount. The `dev-up-0-lite` command intentionally wipes active workloads (Pods/StatefulSets) *before* touching persistent volumes (PVCs) and ConfigMaps to bypass this nightmare entirely.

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
If the graceful teardowns freeze due to Kubernetes deadlocks, API starvation, or lost state, use these commands to instantly murder the underlying Docker containers and wipe the local state cache. They are 100% safe and isolated to their specific workspace:
```sh
make tf-kill             # Forcefully kills the default dev cluster
make test-tf-kill        # Forcefully kills the integration test cluster
make scenario-tf-kill    # Forcefully kills the scenario runner cluster

# --- OR ---

make tf-kill-all         # Forcefully kills ALL clusters
```

> [!WARNING]
> **Gotcha: The "More is Better" Trap (Resource Contention)**
> It's super tempting to bump the replica counts in your `values-local.yaml` to watch Aegis scale, but remember you're running all of this on a local Docker VM or Colima. If you aggressively crank up the replicas for Kafka, Control Planes, or the LLM endpoint, your host machine will choke hard. Services will mysteriously crash-loop, Kafka connections will drop, and pods will hang forever—all due to pure compute/memory starvation, not code bugs. If things start acting weird, dial back your replicas or bump your Docker VM's RAM allocation!
>
> **Gotcha: Kubernetes OOMKills vs CPU Starvation (JVM Heap Limits)**
> Kafka runs on the JVM. In our `values-local.yaml` and `values-intg.yaml`, we explicitly set Kubernetes container memory limits (e.g. `768Mi`) to prevent your host machine from choking. However, the Bitnami Kafka chart defaults `controller.heapOpts` to `-Xmx1024m -Xms1024m`. You might think this mismatch would cause instant OOMKills from Kubernetes—but surprisingly, depending on your container runtime and host OS memory usage, Kubernetes might be "generous" and NOT instantly OOMKill the container. 
> 
> *Do NOT* attempt to "fix" this by lowering the Kafka heap limit (e.g. to `512m`). If you restrict Kafka's heap too aggressively, the JVM will churn CPU running Garbage Collection (GC). This CPU spike will cause the Kubernetes `pgrep -f kafka` liveness probes to time out, resulting in Kafka pods continuously crash-looping with `Exit Code 1` (Graceful Shutdown Timeout) due to CPU starvation, drastically slowing down integration tests. Leave the default `1024m` heap alone unless you are explicitly scaling up the container limits!

Tilt applies the Helm/Kustomize artifacts. We use live update rules so your Python (Composer) tweaks sync instantly without full image rebuilds, Go changes only recompile the affected binary, the C++ agent is a normal image rebuild (its gRPC layer stays cached), and stateful infra doesn't constantly reboot on app edits. `Tiltfile.infra` handles the heavy backing services (Kafka, Etcd) and can be spun up independently for integration testing.

> [!NOTE]
> **Tiltfile Context Overrides & Port Collision Avoidance**
> Running multiple Kind clusters simultaneously (e.g. leaving a `dev` cluster running while executing `make test-intg` or `make scenario`) easily leads to localhost port collisions. To prevent this, the `AEGIS_ENV` variable actively switches internal port-forwarding maps between `local`, `intg-test`, and `scenario` modes. The specific port sets mapped to your host are:
> - **local** (`make dev-up`): Kafka (30090-30092), Etcd (36379), LLM (31434), Mailpit (30250)
> - **intg-test** (`make test-intg`): Kafka (30094-30096), Etcd (36380), LLM (31435), Mailpit (30251)
> - **scenario** (`make scenario`): Kafka (30098-30100), Etcd (36381), LLM (31436), Mailpit (30252)
> 
> The `AEGIS_KUSTOMIZE_OVERLAY` env variable pairs with this to ensure the correct overlay is rendered (defaulting to `infra/kustomize/overlays/local`).

> [!TIP]
> **Configuring the Local LLM Model (Ollama)**
> By default the LLM pod pulls `qwen2.5:0.5b` on its first start into `~/.aegis-ollama-cache` (mounted into the kind nodes), so later clusters reuse it. It's a compact (~400 MB) sub-1B model that reliably generates structured Markdown postmortems without failing formatting validation. You can customize the model to any Ollama or Qwen model between 0.5B and 2B parameters (e.g., `qwen2.5:1.5b`, `llama3.2:1b`, `gemma2:2b`). While you can override the model at runtime using the `OLLAMA_MODEL` environment variable (e.g., `OLLAMA_MODEL=llama3.2:1b make dev-up`), manually updating the `OLLAMA_MODEL` default in `Tiltfile.infra` is recommended if you work with a different model regularly. The pod stays unready until the model is pulled.
>
> [!IMPORTANT]
> **Shared Infrastructure Impact**
> Because `Tiltfile` includes `Tiltfile.infra`, manually changing the default `OLLAMA_MODEL` parameter in `Tiltfile.infra` will affect both direct Aegis development runs (`make dev-up`) and full integration test suites (`make test-intg`). Ensure any selected model consistently passes both postmortem Markdown validation and integration tests.

## Services

- `aegis-control-plane`: The Go brains. Handles ownership, ingestion, failure detection, incident locks, diagnostics, and Kafka publication. Configured via `AEGIS_CP_ADDRESS`, `AEGIS_GRPC_ADDRESS`, `AEGIS_REDIS_ADDR`, `AEGIS_KAFKA_BROKERS`, `AEGIS_MEMBERSHIP_INTERVAL`, `AEGIS_FSM_GROUP_ID`, and `AEGIS_GRPC_MAX_MSG_SIZE` (in bytes, for accepting large diagnostic payloads). It fully supports multicore telemetry consumption.
- `aegis-agent`: The C++ GPU worker agent (one per GPU node). Real GPUs via NVML, simulated ones via NVIDIA's nvml-mock, idle-time silent-data-corruption tests via DCGM, sanitized GPU state dumps and stack traces. See [GPU Agent (C++)](#gpu-agent-c) below.
- `aegis-composer`: The Postmortem Composer (Python, FastAPI, Kafka). It grabs diagnostics, formats them via an OpenAI-compatible endpoint, validates the Markdown, appends the exact sanitized GPU artifacts as an appendix, and throws the generated postmortem back into Kafka. Also exposes a synchronous API endpoint for quick testing.

#### Composer Configuration
- `AEGIS_COMPOSER_GROUP_ID`: Kafka consumer group for Composer.
- `AEGIS_COMPOSER_INPUT_TOPIC`: Kafka topic Composer consumes diagnostics from.
- `AEGIS_COMPOSER_OUTPUT_TOPIC`: Kafka topic Composer publishes postmortems to.
- `AEGIS_COMPOSER_INFERENCE_MODE`: `live` (default, the OpenAI-compatible endpoint) or `simulated` (a deterministic stand-in, no model needed). `AEGIS_COMPOSER_SIM_LATENCY_MS` and `AEGIS_COMPOSER_SIM_FAILURE=none|error|invalid_markdown|echo_artifacts` exercise the slow and unhappy paths. `make test-composer-intg` runs the Kafka round trip both ways: against the in-cluster model, and simulated with `echo_artifacts` (no model needed) to check the appendix, the echo stripping and the redaction guard.
- `AEGIS_COMPOSER_ARTIFACT_INLINE_LIMIT`: artifacts up to this many bytes (default `4096`) go into the prompt whole; bigger ones go in as their summary.
- `AEGIS_REDACTION_PATTERNS`: path to the redaction rules (default `contracts/redaction/patterns.json`, the same file the agent compiles in).

> [!NOTE]
> **GPU artifacts: in the prompt for reasoning, in the postmortem for evidence**
> The prompt gets a "GPU STATE CONTEXT (reference only)" block (affected GPU, artifact summaries, small artifacts inline) and is told not to reproduce any of it. After generation the Composer strips any copy the model wrote anyway (an appendix-like section, a fenced block mostly made of artifact lines, a run of verbatim lines), validates the body, and only then appends `## Appendix: Diagnostic Artifacts` with the exact content. The prompt and the appendix both go through a last redaction pass first: the LLM endpoint is where data actually leaves the cluster, so the Composer doesn't trust that every producer scrubbed correctly.

> [!TIP]
> **Composer Resiliency (No-Crash Guarantees)**
> The Composer elegantly traps runtime exceptions during LLM generation. If the model endpoint is overloaded, it logs the failure and gracefully skips the Kafka commit. This allows the unacknowledged message to safely retry without tearing down the consumer loop.

#### Prompt Injection Overrides
Composer embeds its default system architecture and formatting prompts from the internal `/workspace/services/composer/prompts/` directory. You can override these by passing raw markdown strings into these env vars:
- `AEGIS_COMPOSER_SYS_ARCH_PROMPT`: Overrides the system architecture context.
- `AEGIS_COMPOSER_FORMAT_PROMPT`: Overrides the LLM formatting guidelines.

Alternatively, you can volume mount your custom markdown files directly into the `/workspace/services/composer/prompts/` directory (e.g., overriding `postmortem-format.md` or `system-architecture.md`) to replace the default prompts without using environment variables.

- `aegis-sink`: The Go Kafka consumer that handles the final delivery of postmortems to File systems and Email.
  - **Email Sink Config**: `AEGIS_EMAIL_SINK_ENABLED`, `AEGIS_SMTP_HOST`, `AEGIS_SMTP_PORT`, `AEGIS_SMTP_USER`, `AEGIS_SMTP_PASS`, `AEGIS_SMTP_TO`, `AEGIS_SMTP_FROM`.
- `mock-slack`: A dummy webhook receiver we use for local testing (not for production).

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
- `AEGIS_GPU_VENDOR`, `AEGIS_GPU_MODEL`, `AEGIS_GPU_DRIVER_VERSION` (optional): pick the provider and are checked against what the driver reports (model is a case-insensitive substring, driver an exact or prefix match). Unset means autodetect. A mismatch, an unsupported vendor (`amd` for now) or no detectable GPU exits with `78` (EX_CONFIG) and a log line saying why.

Every sample carries all GPUs: index, `GPU-` UUID, PCI bus ID, MIG instances (`MIG-` UUID, GI/CI, profile), vGPU instances, health (`LOST` when it falls off the bus), utilization, memory, temperature, power, throttle reasons, volatile ECC counters, row-remap state and the XIDs seen since the last sample. Board serials and process names are HMAC-pseudonymized with `AEGIS_REDACTION_KEY`.

### Silent data corruption

- **Agent:** runs DCGM's `diagnostic` test (sustained GEMM, every result checked) through `AEGIS_DCGM_HOSTENGINE_ADDR`, and reports the verdict, the `DCGM_FR_*` codes and how many runs in a row each code has failed.
- **Agent scheduling:** a GPU is only tested when it's idle (no compute processes, under 5% utilization for 5 minutes), every 24h ±10% so a DaemonSet doesn't test every GPU at once, for 60s. Tunable with `AEGIS_SDC_ENABLED`, `AEGIS_SDC_INTERVAL_SECONDS`, `AEGIS_SDC_JITTER`, `AEGIS_SDC_TEST_DURATION_SECONDS`, `AEGIS_SDC_IDLE_UTILIZATION`, `AEGIS_SDC_IDLE_WINDOW_SECONDS`.
- **Control Plane:** `silent_data_corruption` (critical) fires when an integrity code (`DCGM_FR_FAULTY_MEMORY`, `DCGM_FR_MEMORY_MISMATCH`, `DCGM_FR_NAN_VALUE`, `DCGM_FR_L1TAG_MISCOMPARE`) failed twice in a row, or once with uncorrected ECC growth, a row-remap failure or a memory XID (48/63/64/94/95) on the same GPU. "Reproduce before you quarantine", as Meta describes in *Detecting Silent Data Corruptions in the Wild*.
- No hostengine (or `GPU-MOCK`: DCGM diagnostics need a real CUDA device) just means no SDC tests, reported in `/ready`. The agent retries the hostengine once a minute, so starting before the GPU Operator's DCGM pod is fine. `SYNTHETIC` has an `sdc` mode for exercising the whole path.

### Artifacts and sanitization

The agent captures GPU state dumps (from NVML), XID logs, SDC reports and, in `SYNTHETIC` `model_crash`, a stack trace. Each one is UTF-8 repaired, stripped of ANSI/control characters, run through the redaction rules, capped at 512 bytes per line, summarized and hashed. It's only sent when it changes, plus once on every new stream, so a new owner CP after a redirect still gets it. The rules live in one place, [`contracts/redaction/patterns.json`](contracts/redaction/patterns.json): the agent compiles them in (RE2), the Composer loads them (Python `re`), and both run [`vectors.json`](contracts/redaction/vectors.json) in their tests.

### Health

- `GET /health` (liveness): every agent thread ticks a heartbeat; 503 if one stalls for more than 3 periods (a long DCGM test declares itself busy first).
- `GET /ready`: identity, GPU provider, a recent sample, admin API. A missing Control Plane shows as `degraded` but stays ready; gating rollouts on the CP would turn a CP outage into an agent outage.
- `POST /simulate` keeps the Python agent's contract (`GET /diagnostics/buffer` is gone until `TriggerDiagnostics` is built). `/simulate` takes GPU faults only in `SYNTHETIC`; in `GPU-MOCK` only agent-process modes (`missed_heartbeat`, `freeze`, `network_partition`, `restart`), and in `GPU` it doesn't exist.

### Building and testing

```sh
make agent-build agent-test     # debug build + unit tests (GoogleTest)
make test-agent-intg            # black-box: the binary vs a mock CP, SYNTHETIC and GPU-MOCK
make agent-asan agent-tsan      # sanitizer presets
make agent-tidy agent-fuzz      # clang-tidy, 60s libFuzzer per target (FUZZ_SECONDS)
make agent-bench agent-format agent-image agent-proto
```

All of these run in the pinned builder image (`services/agent/Dockerfile`, target `deps`) with the repo mounted, so any machine with Docker gets the same compiler and dependencies. `AGENT_NATIVE=1` uses the host toolchain instead (cmake and ninja from mise; `mise run vcpkg-bootstrap`). It also needs NVIDIA's `cuda-nvml-dev-13-4` and `datacenter-gpu-manager-4-dev` packages, with their include folders on `CPLUS_INCLUDE_PATH` (the builder image copies the headers into `/usr/local/include`).

### GPU-MOCK locally

```sh
make tilt-gpu-mock-up                                  # local stack, agents on nvml-mock GPUs
make gpu-mock-ctl ARGS="fail --gpu 0 --mode lost"      # -> gpu_lost incident
make gpu-mock-ctl ARGS="temp --gpu 3 95"               # -> gpu_overheat after 3 samples
make gpu-mock-ctl ARGS="reset --gpu all"
```

### Engineering judgements

1. **dlopen, not link.** NVML and DCGM are loaded at runtime through function tables. One binary runs on real drivers and on nvml-mock, a missing symbol means "capability absent" rather than a crash, and the tests swap in fake tables.
2. **GPU-MOCK without nvml-mock's node agent.** nvml-mock can inject its library node-wide through NRI/CDI, but that depends on containerd NRI and its device-plugin machinery, none of which a read-only monitoring pod needs. The chart instead copies `libnvidia-ml.so.1` out of the pinned `ghcr.io/nvidia/nvml-mock:0.6.0` image in an initContainer, mounts the profile from a ConfigMap (`infra/helm/aegis/files/gpu-mock`, rendered by nvml-mock's own chart), and runs `nvml-mock-ctl` in a sidecar that writes the overrides file the library re-reads every second. Every GPU value still comes from nvml-mock; the agent can't tell the difference.
3. **Builder image with prebuilt dependencies.** vcpkg (tag `2026.07.29`) builds gRPC, protobuf and friends once, into the `deps` layer, with one release-only triplet used as both host and target (`services/agent/cmake/triplets`). The first `make agent-build` is slow (tens of minutes); every preset after that reuses the layer. CMake 4.4.4 comes from Kitware's tarball because vcpkg at that tag needs CMake 4 and Debian trixie ships 3.31. apt is pinned to a `snapshot.debian.org` date.
4. **Official NVIDIA headers, not vendored.** The builder image takes `nvml.h` from `cuda-nvml-dev-13-4` (13.4.92) and the DCGM headers from `datacenter-gpu-manager-4-dev` (4.7.0), straight from NVIDIA's apt repo with sha256 checks. go-nvml's copy of `nvml.h` wasn't an option: it wraps every handle in a struct for cgo.
5. **Strictly increasing timestamps.** The CP treats the agent timestamp as a sequence number and drops anything not newer than the last sample. NTP stepping the agent clock back used to silently drop samples until the clock caught up. The agent now never emits a timestamp that isn't at least 1µs past the previous one.
6. **512-byte line cap.** It keeps hostile input in check and keeps the email sink under SMTP's 998-character line limit without touching the sink.
7. **TSan runs with ASLR off.** On 6.x kernels ThreadSanitizer dies with "unexpected memory mapping" because mmap randomization uses more bits than its shadow layout expects. The tsan preset runs the tests under `setarch -R`, and `make agent-tsan` starts its container with `--security-opt seccomp=unconfined` so `setarch` may call `personality()`. Only that target is affected. gRPC and abseil come from vcpkg uninstrumented, so TSan can't see their locking and flags races inside their frames that aren't real; the tsan preset therefore skips the stream-client and HTTP-server tests (they run under ASan/UBSan and debug) and concentrates on the agent's own synchronization.
8. **`AEGIS_REDACTION_KEY` is a Secret** (`agent.redactionKeySecret`). Without it each agent picks a random key, so pseudonyms only match within one process lifetime.
9. **clang-tidy runs two jobs by default.** Each process parses the gRPC/protobuf headers and needs 1-2 GB. Running one per core took down an 8 GB Colima VM, Docker daemon included. `make agent-tidy TIDY_JOBS=8` on a bigger machine. The generated protobuf sources aren't linted (`aegis_proto` clears `CXX_CLANG_TIDY`).

## Kafka Topics

- `aegis.incident.detected`
- `aegis.diagnostics.requested`
- `aegis.diagnostics.collected`
- `aegis.postmortem.requested`
- `aegis.postmortem.generated`
- `aegis.postmortem.delivery.requested`
- `aegis.postmortem.delivery.status`
- `aegis.postmortem.delivery.retry`
- `aegis.postmortem.delivery.dlq`
- `aegis.cp.corrupt-fsm.dlq`

## DLQ Log Compaction Semantics & Tombstone Retention

Unlike standard ephemeral message queues (`cleanup.policy: delete`), Aegis state machine, DLQ, and corruption topics (`aegis.cp.corrupt-fsm.dlq`) are configured with **Log Compaction** (`cleanup.policy: compact`).

### 1. Clean Section vs. Dirty Section
In compacted Kafka topics, log storage is logically divided across underlying closed segment files for each partition:
- **Clean Section**: Comprises the oldest closed segment files where the log cleaner has already scanned and merged records, retaining only the latest value for each distinct message key (`worker_id:error_type`).
- **Dirty Section**: Comprises newer closed segment files containing uncompacted records awaiting cleaner processing.

```text
[Oldest Segments: Clean Section (Unique Keys)] | [Newer Segments: Dirty Section (Uncompacted)] | [Active Segment]
```

#### Engineering Judgement: Compaction Tuning & Tombstone Retention
We configure custom retention and compaction thresholds on `aegis.cp.corrupt-fsm.dlq` in `infra/kafka/topics.yaml`:
- `min.cleanable.dirty.ratio: "0.01"`: Triggers the background Kafka log cleaner as soon as 1% of closed segment log data is dirty or tombstoned. This aggressive compaction ensures that operators inspecting DLQ topics see an un-bloated, authoritative snapshot of currently corrupt worker FSMs without scanning historical noise.
- `delete.retention.ms: "60000"`: Retains tombstone records (messages where `value=null` published when an SRE repairs a corrupt FSM) for exactly 60 seconds before permanent physical removal from the Clean Section. This 60-second window gives offline or restarting monitoring consumers sufficient time to observe that a corrupt FSM marker was cleared, while preventing tombstone garbage from indefinitely bloating the compacted log.

### 2. SRE Replay & Postmortem Regeneration Workflows
In operational environments, an SRE may intentionally reset a Kafka consumer group offset (e.g., using `aegis-cli` or `kafka-consumer-groups.sh`) to re-consume diagnostic payloads and regenerate a postmortem after an AI model or prompt upgrade. 
> [!IMPORTANT]
> **Operational Idempotency Guarantees**
> When an SRE intentionally resets a consumer group offset to replay and regenerate a postmortem, receiving the newly generated postmortem in their email inbox is typically desired. Downstream email and file sink workers treat replayed `POSTMORTEM_GENERATED` events as authoritative updates, executing idempotently without dropping intentional re-deliveries.

## Workflows

**Postmortem workflow:**

```text
Agent (sanitized telemetry + GPU artifacts) -> gRPC -> CP (deterministic incident, GPU context) -> Kafka -> Composer (redaction guard -> AI endpoint -> verbatim artifact appendix) -> Kafka generated postmortem
```

**Sink fanout workflow:**

```text
Kafka generated postmortem -> Go Sink Workers -> File + Email -> status/retry/DLQ topics
```

## Observability

Every service spits out standard structured logs to stdout. We pass strict trace correlation IDs across gRPC, Kafka, Composer, the Sinks, and even CP owner redirects so you never lose the thread.

Locally, everything just dumps to stdout.

## Configuration & Environment Variables

Aegis services are configured heavily via environment variables. Recently added/modified variables include:

- **`AEGIS_DEBUG`**: (Control Plane, Sink, Composer) Set to `true` or `1` to enable verbose `DEBUG` level structured logging. Default is `false`.
- **`AEGIS_INCIDENT_ID_TUMBLING_WINDOW`**: (Control Plane) Defines the size of the tumbling time window for deterministic incident deduplication (e.g. `1m`, `5s`). Default is `1m`.
- **`AEGIS_QUEUE_SIZE`**: (Control Plane) Size of the internal telemetry buffering channels. Default is `256`.
- **`AEGIS_HEARTBEAT_EXPIRY_SECONDS`**: (Control Plane) CP expiry seconds must be far greater than the agent's interval (`AEGIS_HEARTBEAT_INTERVAL_SECONDS`) to accommodate various delays (e.g., network latency, compute delays, and agent pod/container(a DaemonSet) restarts by the Kubernetes cluster manager) in order to avoid a `missed_heartbeat` incident storm.
- **`AEGIS_FSM_WATCHDOG_STUCK_THRESHOLD_SECONDS`**: (Control Plane) Time in seconds before an incident state is considered stuck by the watchdog. Default is `900` (15m) in local runs, or `20` in helm deployments.
- **`AEGIS_FSM_DEFERRAL_TTL_SECONDS`**: (Control Plane) Time to live in seconds for an incident state deferral. Default is `1020` (15m + 120s tolerance).
- **`AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS`**: (Control Plane) Grace period in seconds added to deferrals to accommodate slight processing delays before marking as stuck. Default is `120`.

## Disaster Simulation (Scenario Runner)

End-to-End tests are great for binary CI/CD pipelines, but they absolutely suck for demonstrating system resilience at massive async scale. 
To actually prove Aegis's fault tolerance, we built a **Scenario Runner**.

Instead of a rigid test, the Scenario Runner is a chaos script that injects staggered faults into a heavily scaled cluster (e.g., 10 CPs, 30 Agents) on a delay timer. You literally get to sit back and watch the system dynamically rebalance and recover in real-time.

### Example: Successful FSM Validation
1. **Trigger the scenario:**
   ```bash
   make scenario FILE=scripts/scenario-runner/examples/incident-handling.yaml
   ```
2. **Observe the system react:**
   👉 [Click here to view the live filtered logs for this incident in Tilt](http://localhost:10354/r/(all)/overview?q=scenario-latency)

> [!TIP]
> **Engineering Decision: Unified Observability UX**
> Pre-linking Tilt URLs with regex queries (like the link above) completely eliminates cognitive load. It instantly cuts through the noise of 50 background pods so you can perfectly track a single `correlation_id` hopping from Agent -> CP -> Kafka -> Composer -> Sink.

### Advanced Scenario Primitives
The Scenario Runner dynamically manipulates the cluster in real-time. It supports injecting deterministic faults like `latency_spike` directly into agent processes (via `POST /simulate` on agents running the `SYNTHETIC` data source), as well as native Kubernetes primitives to simulate catastrophic infrastructure failure:
- **`suspend_workload` & `resume_workload`**: Cleanly simulate node deaths or process lockups generically across both `Deployments` (via scale-to-zero) and `DaemonSets` (via impossible nodeSelector eviction patches).
- **`env_overrides` (Dynamic Kustomize Injection)**: To force edge cases (like heartbeat timeouts), the runner seamlessly injects scenario-specific configuration variables into the active cluster natively via Kustomize JSON patching, completely isolating the test state without hardcoded side effects.

## Testing

```sh
make test-unit             # Go, Python (composer) and C++ (agent) unit tests
make test-agent-intg       # agent black-box tests, no cluster needed
tilt up -f Tiltfile.infra  # backing services for the CP/composer/sink integration tests
make test-intg
```

Root-level test layout:

- `tests/unit/`: fast, isolated unit tests.
- `tests/integration/`: component-boundary tests. These write artifacts straight to `/reports/integration/`.
- `tests/e2e/`: a handful of full-system scenarios.
- `tests/chaos/`: resilience and performance stress tests, dumping artifacts to `/reports/chaos/`.

> **Note on Integration Testing State:** Our integration tests need the infra cluster running (`make dev-up-0-lite` or `tilt up -f Tiltfile.infra`). The tests handle their own state cleanup before executing. To keep things blazing fast, Kafka state wiping is surgically scoped *only* to the topics touched by the specific test (e.g., `kafka:aegis.incident.detected,aegis.diagnostics.requested`).

### Engineering Decisions & Test Infrastructure

1. **Worker ID = pod instance, plus a node ID**: `AEGIS_WORKER_ID` is `$(POD_NAMESPACE)--$(POD_NAME)` and `AEGIS_NODE_ID` is `$(NODE_NAME)`, both from the Downward API. An incident then names the exact agent instance and the node it ran on, which is what you need once pods get rescheduled. The catch is that every rollout retires worker IDs for good. So an agent says goodbye on SIGTERM (a last sample with `lifecycle=SHUTTING_DOWN`), and the CP stops tracking it instead of raising a `missed_heartbeat` for every replaced pod. A late sample from before the goodbye can't bring it back. A crashed or killed pod still produces a `missed_heartbeat`, as it should.
2. **Heartbeat Tolerance & Network Jitter**: The Agent ping interval (`AEGIS_HEARTBEAT_INTERVAL_SECONDS`) and the Control Plane expiry window (`heartbeatExpiry`) are strictly separated to guarantee temporal fairness.

   > [!WARNING]
   > The Control Plane's `heartbeatExpiry` must **ALWAYS** be configured significantly higher (e.g. 3x) than the Agent's ping interval!
   > If the Agent pings every 5s, the CP expiry should be 15s. This 10s buffer absorbs network jitter, queuing delays, and "Stop-The-World" (STW) Garbage Collection pauses in Go, preventing healthy GPUs from being falsely flagged as dead.

To keep testing consistent, output clean, and performance highly optimized across local/CI, we enforce a few strict conventions:

1. **Go Test Runner (`gotestsum`)**: We don't natively run `go test` because it can be messy. The `Makefile` runs `gotest.tools/gotestsum` at `GOTESTSUM_VERSION` (v1.13.0) for all Go tests. You get beautifully formatted, colorized output and clean summaries, and we pass `--format standard-verbose` to make sure logs still stream in real-time.
2. **Python Test Runner (`pytest`)**: Our Python `Makefile` targets enforce `--color=yes` and `--log-cli-level=INFO` because nobody likes reading raw monochrome logs.
3. **Optimized Kafka State Wiping**: Wiping state between tests by deleting and recreating Kafka topics is agonizingly slow. Instead, we use a custom Python script (`scripts/wipe_infra_state.py`) that queries `infra/kafka/topics.yaml` for partition limits and securely deletes records for *exactly* the scoped topics via `kafka-delete-records.sh` (e.g. `"kafka:aegis.postmortem.generated"`). It's easily 100x faster than tearing down topics or bouncing JVM containers.
4. **Uniform Log Highlighting**: All internal test-progress prints (in both Python and Go) are normalized to use a bold `\033[36m[TEST: ...]\033[0m` Cyan prefix via unified helpers (`tests/integration/testutils/infra.go:LogInfo` and `scripts/wipe_infra_state.py:log_info`). This makes it trivially easy to spot your test boundaries inside the noisy async app logs.
5. **Isolated Integration Test Cluster**: To stop state corruption and port collisions from ruining your local development, all integration tests target a dedicated Kind cluster (`aegis-intg-test`) with host ports dynamically bound via `AEGIS_ENV=intg-test`. You don't manage this: invoking `make test-intg` fires up our DRY `tests/integration/testutils/ensure_test_infra.py` wrapper. It auto-provisions the cluster, murders any zombie processes hogging test ports, spins up `tilt` in the background, waits for services (including the heavy LLM) to get healthy, and initializes Kafka topics before the test runner ever executes.

   > [!WARNING]
   > When `make test-intg` natively invokes `kind create cluster` behind the scenes, Kind's hardcoded default behavior is to automatically switch your active `kubectl` context to the newly created cluster. If you run tests in a background tab, be aware that your active terminal context might unexpectedly switch on you!
   
   > **Hack / Gotcha (inotify limits):** We run ~15 microservices concurrently during testing, so Tilt tries to stream logs for all of them at once. This instantly blows past the default Linux `fs.inotify.max_user_instances` limit (128) on the Kind node, throwing annoying `failed to create fsnotify watcher: too many open files` errors. Instead of forcing everyone to manually bump sysctl limits on their Mac or Docker VM, the Terraform cluster boot process uses a `null_resource` to sneak in a dynamic sysctl hack (`fs.inotify.max_user_instances=512`) directly inside the Kind node container before handing off to Tilt. It works flawlessly.

### How-to: Running Specific Tests

To run tests individually while leveraging all our custom formatting and state clearing wrappers:

- **Run all tests**: `make test` (or `make test-unit` for the fast half)
- **Run all integration tests**: `make test-intg`
- **Start test infrastructure with HUD**: `make tilt-test-infra-up` (can be run manually before `make test-intg` to view the infrastructure spin-up via Tilt's interactive UI on port 10352)
- **View integration test infra logs**: `make test-tilt-logs`
- **Clear test ports manually**: `AEGIS_KUBE_CONTEXT="<context>" make clear-tilt-ports` (terminates any zombie processes occupying Tilt or test infra ports for the specified context)
- **Run specific Go integration test**: `go run gotest.tools/gotestsum@v1.13.0 --format standard-verbose -- -count=1 -tags=integration -run TestIntegration_SinkService_FileSink ./services/sink`
- **Run a specific agent black-box test**: `make test-agent-intg PYTEST_FLAGS="-s -k test_gpu_mock_faults_come_from_nvml_mock_ctl"`
- **Run specific Python integration test**: `PYTHONPATH=. python3 -m pytest -s --color=yes --log-cli-level=INFO tests/integration/composer/test_composer_integration.py`
  > **Note for Composer Tests:** The Composer integration test (`test_composer_integration.py`) generates a real postmortem using the local LLM and writes the resulting markdown file to `docs/services/composer/local/artifacts/` for manual inspection.
- **Restart Tilt**: If an anomaly persists (e.g. out of memory because you reduced limits), you can always restart tilt with `make tilt-infra-up`.
- **Pre-provision Kafka Topics**: You MUST run `scripts/ensure_test_infra.py` (which internally runs `make init-kafka`) before directly running any integration tests locally via your IDE or raw Go/Python commands. Running the tests via the Makefile (e.g., `make test-intg`) already covers this automatically. Tests assume standard topics already exist; they only dynamically provision randomized/namespaced test topics.

## Wiping State

- **Wipe all test state**: Run `make wipe-infra-state AEGIS_KUBE_CONTEXT="kind-aegis-intg-test"`
- **Wipe infra state manually**: `AEGIS_KUBE_CONTEXT="kind-aegis" make wipe-infra-state TARGETS="etcd,kafka:aegis.telemetry,aegis.events"` (You can specify exact Kafka topics as subtargets. The `AEGIS_KUBE_CONTEXT` environment variable governs which cluster is targeted; you MUST provide it explicitly. If wiping your dev cluster, pass `AEGIS_KUBE_CONTEXT="kind-aegis"`. If wiping tests, pass `AEGIS_KUBE_CONTEXT="kind-aegis-intg-test"`).

**Useful Flags:**
- `VERBOSE=1` (e.g., `make test-intg VERBOSE=1`): Instructs the underlying test runners (`pytest`, `gotestsum`) to stream all debug output and inner service logs dynamically as they run, and also pipes the background Control Plane subprocess logs to your terminal for Go integration tests. By default (`VERBOSE=0`), integration tests run in a quiet mode and only print the results of the tests themselves to keep your terminal clean.
- `AEGIS_KUBE_CONTEXT` (No default): Used universally by commands like `make init-kafka` and `make wipe-infra-state` to determine the active cluster target. This must be provided explicitly because these commands can be highly destructive to state.
## KEDA Scaling

KEDA ScaledObjects look at CP queue depth and active agents for the Control Plane, Kafka lag for Composer and Sink Workers, and latency/concurrency signals for the optional local AI server. CPU and memory HPAs are kept around as fallback scalers.

## Helm, Kustomize, and Deployment Environments

## Watchdog Sharding
Rather than introducing a distributed locking mechanism (like a Etcd lock per FSM or a leader-election algorithm) for Watchdog duties, we reused the exact same Consistent Hash Ring used by the data plane routing. This ensures:
1. **Symmetry:** The same node that handles a worker's telemetry also handles its FSM cleanup.
2. **Simplicity:** No new infrastructure, dependencies, or complex race-condition mitigation are required.
3. **Resilience:** The Watchdog naturally self-heals and rebalances workloads alongside normal control-plane scaling and failover.

Helm owns the reusable cloud chart under `infra/helm/aegis`. We employ a hybrid architecture where Kustomize orchestrates the rendering of the Helm chart for specific environments, located under `infra/kustomize/overlays/`.

### Engineering Judgment on Production Defaults
We maintain explicit Kustomize overlays and `values-<env>.yaml` files for `local`, `dev`, `intg-test`, and `staging` environments. However, **we intentionally omit a default `values-prod.yaml` for production**.  
This is a conscious security and engineering decision to ensure that default configurations (such as weak passwords, open NodePorts, or debug modes) are never accidentally pushed to production. An engineer or an automated CI/CD pipeline must explicitly provide a hardened production values file to successfully deploy to production.

> [!WARNING]
> **SECURITY WARNING: DRY Kustomize & LoadRestrictionsNone**
> To keep our Helm configuration DRY across local environments, `intg-test` and `scenario` Kustomize overlays do not duplicate the massive `values-local.yaml` file. Instead, their `HelmChartInflationGenerator`s natively point to `valuesFile: ../local/values-local.yaml` and surgically override specific fields (like `nodePorts`) using `valuesInline`. 
> Because they read a file outside their direct folder hierarchy, you MUST pass the `--load-restrictor LoadRestrictionsNone` flag to Kustomize to bypass the default security sandbox. 
> 
> **Yes, our `Tiltfile.infra` intentionally uses this flag.** However, this is perfectly safe because Aegis is a trusted, internal monorepo. **Do NOT add untrusted GitHub repository URLs or remote resources to any `kustomization.yaml` file in the `/infra` directory.** A malicious remote resource could exploit `LoadRestrictionsNone` to read arbitrary files (like SSH keys or AWS credentials) from your developer machine during a local `tilt up`.

### Usage Guides

The infrastructure deployment instructions are split into two categories:

#### 1. Development Use Case

For active development, contributing, and testing natively against the source repository, we use a combination of Terraform, Tilt, and Kustomize to orchestrate the Helm chart across environments.

**Local Development (with Live Updates)**:
We use a wrapper command that first provisions the local Kind cluster via Terraform and then attaches Tilt for live updates.
```sh
make dev-up
```

*Note: If you wish to manage the cluster without Terraform, you can use the manual fallbacks `make kind-up-manual` and `make tilt-up-manual`.*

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

If you are a consumer deploying Aegis via the hosted Helm package store (e.g., assuming it is hosted at `https://charts.aegis.io`), use standard Helm commands:

1. Add the Helm repository:
```sh
helm repo add aegis https://charts.aegis.io
helm repo update
```

2. Create your hardened `values-prod.yaml` securely.

3. Deploy the chart to your cluster:
```sh
helm install aegis-production aegis/aegis --namespace aegis-system --create-namespace -f values-prod.yaml
```


Helm owns the reusable cloud chart under `infra/helm/aegis`. Kustomize overlays under `infra/kustomize/overlays/local` and `infra/kustomize/overlays/cloud` inject small environmental differences. Terraform under `infra/terraform/local` is strictly optional and just provisions the foundation; Aegis expects to deploy into an existing cluster without relying on Terraform.

## SRE Operations & Incident Management (How-To & Engineering Judgement)

### How-To: Resolving Incidents & Repairing Corrupt FSMs (`aegis-cli`)

> [!IMPORTANT]
> **Fully Qualified Worker IDs**
> The Control Plane tracks workers using their fully qualified Kubernetes identifiers (e.g., `namespace--podname`). You must use this fully qualified format (e.g., `aegis-system--aegis-agent-pxl65`) when providing the `<worker_id>` argument to the CLI.

To make operations foolproof, the Makefile handles both building the SRE CLI and passing arguments dynamically. 

By default, the CLI dynamically discovers and loads connection ports from `scripts/ports.json` by matching the provided `--usecase` flag (`local`, `intg-test`, or `scenario`). If you need to point the CLI to an external environment or bypass the JSON configuration, you can explicitly override them by setting the `AEGIS_REDIS_ADDR` and `AEGIS_KAFKA_BROKERS` environment variables.

**1. Production / SRE Operations (`make cli`)**
This compiles the binary into `bin/aegis` (if it doesn't already exist) and runs it instantly:

> [!WARNING]
> **FSM CORRUPTION WARNING**: Running any `resolve` command manually before an FSM terminates natively can cause FSM corruption. 
> 
> *Anecdote 1*: If a worker is at `DELIVERY_FAILED` due to a flaky SMTP server, you might use the default `resolve` command to manually close the incident. However, if a background Sink Worker eventually succeeds on its final backoff retry and publishes a `DELIVERED` event to Kafka, the Control Plane will attempt an illegal transition from `RESOLVED` -> `DELIVERED`. 
>
> *Anecdote 2*: If a worker is stuck at `POSTMORTEM_REQUESTED` and you forcefully override it to `RESOLVED` using `--force`, the Etcd state becomes `RESOLVED`. However, if the delayed AI Composer eventually finishes generating the postmortem and publishes it to Kafka, the Control Plane will attempt an illegal transition from `RESOLVED` -> `POSTMORTEM_GENERATED`.
>
> In both cases, the valid (but now stale) Kafka event is rejected, freezing the FSM and flagging it as corrupt in the DLQ.

```sh
# Default resolve: transitions state to RESOLVED, and clears DLQ markers
make cli ARGS="resolve <worker_id> <error_type>"

# Fix corrupt FSM: clears DLQ markers, resets FSM state to HEALTHY, and publishes a DLQ tombstone.
make cli ARGS="resolve <worker_id> <error_type> --fix-corrupt-fsm"

# Force override: ignores FSM transition validation errors and forcefully overwrites state to RESOLVED
make cli ARGS="resolve <worker_id> <error_type> --force"

# Run against a specific cluster (local, intg-test, or scenario) without manual port-forwarding:
make cli ARGS="resolve <worker_id> <error_type> --usecase scenario"

# Enable verbose/debug structured logging for the CLI (can also use AEGIS_DEBUG=1):
make cli ARGS="resolve <worker_id> <error_type> --verbose"
```

*(You can also explicitly compile it once via `make cli-build` and run `./bin/aegis ...` manually if you prefer the raw binary UX).*

**2. Development (`make cli-dev`)**
During development, if you are actively editing the CLI source code in `services/control-plane/cmd/aegis-cli/main.go`, use the `cli-dev` target. It uses `go run` under the hood to ensure your changes are reflected immediately without compiling to `bin/aegis`:
```sh
make cli-dev ARGS="resolve <worker_id> <error_type> --force"
```

#### Engineering Judgement: Why Publish Repair Audit Events?
When `aegis-cli resolve` clears an FSM state or corrupt marker in Etcd, it simultaneously publishes an audit event to `aegis.cp.corrupt-fsm.dlq` (`event_type: "aegis.cp.corrupt-fsm.repair"`). This ensures that automated SRE alerting dashboards and downstream audit consumers receive an immediate, verifiable record of operator intervention without polling Etcd.

### How-To: Configuring & Monitoring the Indefinite State Watchdog
Aegis Control Plane runs an autonomous background Watchdog that continuously scans active FSM states in Etcd for stuck incidents and corrupt DLQ markers.

```sh
# Configure watchdog scan interval (default: 300 seconds)
export AEGIS_FSM_WATCHDOG_INTERVAL_SECONDS=60
export AEGIS_FSM_WATCHDOG_STUCK_THRESHOLD_SECONDS=900

# Configure deferral window and scanning tolerance (optional)
# AEGIS_FSM_DEFERRAL_TTL_SECONDS defaults to 1020s (15m + 120s tolerance fallback)
export AEGIS_FSM_DEFERRAL_TTL_SECONDS=1020
export AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS=120
```

- **Stuck Incident Detection**: If an active worker state remains in an intermediate stage (e.g., `DIAGNOSTICS_TRIGGERED`, `POSTMORTEM_REQUESTED`, `DELIVERY_IN_PROGRESS`) for over 15 minutes (configurable via `AEGIS_FSM_WATCHDOG_STUCK_THRESHOLD_SECONDS`), the Watchdog emits a structured warning log (`metric: "aegis_fsm_stuck_incident"`) and publishes an alert to `aegis.cp.corrupt-fsm.dlq`.

#### Engineering Judgement: Purpose of "aegis_fsm_stuck_incident"
The primary purpose of the `aegis_fsm_stuck_incident` metric is to proactively surface hidden pipeline failures and split-brain scenarios. A stuck incident usually indicates that a downstream asynchronous dependency (like the AI Composer, SMTP Sink, or a Kafka broker) silently dropped an event or timed out, or that a network partition caused the control-plane to lose track of the incident. Alerting on this metric gives SREs the exact `worker_id` and `error_type` needed to manually investigate the downstream systems or use `aegis-cli resolve` to unblock the state.

Crucially, **the Watchdog publishes this metric continuously to the Kafka DLQ topic** (`aegis.cp.corrupt-fsm.dlq`) on every scan interval as long as the incident remains stuck. This ensures constant visibility. SREs can inspect these continuous alerts using Kafka UI tools (like `topicctl`, Redpanda Console, or AKHQ) to filter and trace exactly which state transitions are failing.
- **Corrupt Marker Alerting**: If any DLQ markers exist in Etcd, the Watchdog emits `metric: "aegis_fsm_corrupt_marker_detected"`.
- **No-Auto-Resolve Policy**: To prevent silent state suppression and ensure root-cause accountability, the Watchdog **emits warnings and alerts without auto-resolving or deleting** stuck or corrupt states in Etcd.

## Disaster Simulation & Scenario Runner

To safely verify Aegis behavior in a controlled environment, SREs can execute deterministic disaster scenarios using the `scenario_runner.py` script. 

The runner orchestrates multiple control planes and agent daemonsets on a realistic `kind` cluster, executing a sequence of time-delayed faults directly against the agent instances.

### How-To: Writing and Executing Scenarios

Scenarios are defined in YAML. A sample configuration with all available opcodes is available at `scripts/scenario-runner/scenario.sample.yaml`.

```sh
# Execute a scenario (append ARGS="--verbose" or ARGS="-v" to show all debug/subprocess logs in the console)
make scenario FILE=<path-to-scenario.yaml> [ARGS="--verbose"]
```

**Scenario Syntax (from `scenario.sample.yaml`):**
```yaml
name: "Sample Scenario Configuration"
cluster:
  config:
    env_overrides:
      - target: "StatefulSet/aegis-control-plane"
        envs:
          AEGIS_HEARTBEAT_EXPIRY_SECONDS: "5"
  resources:
    node:
      count: <int>
    cp:
      count: <int>
    sink:
      count: <int>
    composer:
      count: <int>

chain:
  # Universal Stage Options (applicable to any action):
  # continue_on_err: <boolean> # Optional, defaults to false.
  # always_run: <boolean>      # Optional, executes even during abort.
  # always_run_depends_on: "<string>" # Optional, if always_run is true, this stage only executes if the specified stage_id was reached.

  - action: print
    message: "<string>" # e.g. "Starting the scenario..."

  - action: wait
    delay_seconds: <int>

  - action: pause
    message: "<string>" # e.g. "Scenario paused. Press Enter to continue..."

  - action: inject_fault
    mode: "<string>" # e.g. "latency_spike", "missed_heartbeat", "vram_pressure", "normal"
    target_count: <int>
    stage_id: "<string>" # Optional, allows tracking which pods were targeted so later stages can target them again
    target_ref_id: "<string>" # Optional, uses the exact pods from a previous stage_id instead of random selection
    correlation_id_prefix: "<string>" # Optional
    wait_for_fsm_creation_timeout_ms: <int> # Optional, wait for the CP to natively detect and create the FSM state

  - action: kafka_produce_message
    topic: "<string>" # e.g. "aegis.postmortem.delivery.status"
    target_ref_id: "<string>" # Required. Targets from a previous stage_id where correlation_id was saved
    inject_incident_id: <boolean> # Optional, dynamically fetches the incident_id from Etcd and injects it into the payload
    wait_for_fsm_creation_timeout_ms: <int> # Optional, wait for the incident to be created when inject_incident_id is true
    error_type: "<string>" # Optional, required if inject_incident_id is true
    payload: # Optional, arbitrary JSON payload
      <key>: "<value>"

  - action: wait_for_fsm_state
    target_ref_id: "<string>" # Required. Targets from a previous stage_id
    state: "<string>"
    timeout_ms: <int>

  - action: aegis-cli
    error_type: "<string>" # e.g. "latency_spike"
    target_ref_id: "<string>" # Targets from a previous stage_id
    args: ["<string>"] # e.g. ["--force", "--fix-corrupt-fsm", "--state", "HEALTHY"]
```

> [!WARNING]
> **FSM CORRUPTION WARNING IN SCENARIOS**
> If your `runner.yaml` uses the `aegis-cli` action to forcefully resolve an incident while background background processes (like the AI Composer or Sink Worker retries) are still executing, you will trigger the exact FSM corruption race condition described in the CLI section above. Always use `pause` or `wait` actions to let FSM states cleanly settle before issuing an automated repair.

### Local & Integration Test Logging
Because integration tests (`make test-control-plane-intg`) and scenario runner executions run background processes or spawn local Go processes (`cp-a`, `cp-b`), their logs are not centrally aggregated and can clutter test output. To ensure an unbroken debug trail during complex FSM testing without polluting production configurations, Aegis employs a robust file-logging mechanism natively supported by the test frameworks:
- **Scenario Runner:** Core orchestrator logs are exported to `/tmp/aegis_scenario_runner_<timestamp>.log`.
- **Control Plane Local Subprocesses:** The integration test harness automatically streams complete `DEBUG` level control-plane logs to `/tmp/aegis-integration-tests-cp-<id>-<timestamp>.log` regardless of whether the `AEGIS_TEST_VERBOSE` flag is enabled.

When diagnosing tricky split-brain, sharding, or watchdog race conditions locally, check these `/tmp` files to trace exact FSM state transitions across nodes.

> [!WARNING]
> **Performance Warning on Large Clusters:** 
> Running `kind` locally means all Kubernetes nodes are massive Docker containers sharing your host's CPU pool. Anecdotally, attempting to scale to `node.count: 7` on an 11-core M3 Pro choked the Kubernetes API server due to CPU starvation, causing `TLS handshake timeout` errors during `kubectl apply`. A `node.count` of 3 to 5 is the sweet spot for robust local simulations without starving your host machine!
>
> The scenario runner uses **Smart Node Caching**: If you repeatedly run scenarios with the exact same total node count, the script will declaratively apply infra updates instantly and skip cluster recreation. However, if you change `node.count` between runs, the runner *must* completely destroy and rebuild the cluster to provision the new worker nodes, which takes several minutes.

## Technologies Used

**Languages and protocols:** Go, C++20 (agent: CMake, vcpkg, GoogleTest, libFuzzer), Python 3.13, protobuf, gRPC, JSON event envelopes, Markdown.
**GPU tooling:** NVML, DCGM (diagnostics for SDC), nvml-mock / nvml-mock-ctl for simulated GPUs.
**Distributed systems:** consistent hashing with virtual nodes, Etcd TTL membership leases, Etcd incident locks, bounded queues, min-heap heartbeat expiry, deterministic incident IDs, idempotent Kafka consumers, retry and DLQ topics.
**Infrastructure:** Kubernetes, Helm, Kustomize, Kind, Minikube/k3d-compatible overlays, Tilt, KEDA, Terraform, mise.
**Data and messaging:** Kafka, Etcd, MinIO for local validation.
**Observability:** trace correlation IDs.
**AI integration:** OpenAI-compatible inference endpoint (vLLM or KServe).
**Security and hardening:** Kubernetes Secrets, optional gRPC mTLS wiring, Kafka authentication and ACL notes, Etcd authentication, NetworkPolicy, least-privilege ServiceAccounts, rate limiting, secret rotation notes, and Pod-level Security Contexts (`podSecurityContext`) globally enforced across all Helm workloads.

*(Version pins are tightly tracked in `VERSION_LEDGER.md`)*

## API Reference

- [`docs/api/grpc.md`](docs/api/grpc.md) — gRPC services, messages, and connection notes
- [`docs/api/kafka.md`](docs/api/kafka.md) — Kafka topics, envelope schema, and payload shapes
