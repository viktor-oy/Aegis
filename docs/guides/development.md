# Local development

> [!CAUTION]
> **Not for Production**
> The `Makefile` and scripts provided in this repository are strictly designed for local development, testing, and CI environments. Because they export hardcoded flags (like `AEGIS_DEBUG=1` on verbose runs), execute dynamic sysctl hacks, and perform highly destructive infrastructure wipes, you MUST NOT use the Makefile targets to manage or deploy production environments.

## Setup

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

## Running the stack

Then, here are your lifesavers:

```sh
make dev-up            # Starts infra (Terraform) and aegis apps (Tilt)
make dev-up-0          # Full nuclear teardown (destroys Kind cluster) and recreates everything
make dev-up-0-lite     # Fast clean slate: force-deletes everything in the aegis-system namespace, keeps the cluster
make scenario          # Provisions a custom topology and runs chaos injection testing 
```

*See [Troubleshooting & Teardown](#troubleshooting--teardown) below if things crash or run incredibly slow.*

> [!NOTE]
> **Hack / Gotcha: Fast Teardowns without Finalizer Deadlocks**
> If you've ever had a cluster hang during teardown, you know the pain of Kubernetes finalizers deadlocking when a Kubelet refuses to release a volume mount. The `dev-up-0-lite` command intentionally wipes active workloads (Pods/StatefulSets) *before* touching persistent volumes (PVCs) and ConfigMaps to dodge that one.

Tilt applies the Helm/Kustomize artifacts. The Composer has a live update rule, so Python tweaks sync into the running pod without an image rebuild. A Go change rebuilds that service's image, the C++ agent is a normal image rebuild too (its gRPC layer stays cached), and stateful infra doesn't reboot on app edits. `Tiltfile.infra` handles the heavy backing services (Kafka, Etcd, the LLM, Mailpit) and can be spun up on its own, which is what the integration tests do.

Local Kind validates the same cloud-style manifests we'd ship. Don't add Docker Compose as the primary runtime.

> [!NOTE]
> **Tiltfile Context Overrides & Port Collision Avoidance**
> Running multiple Kind clusters simultaneously (e.g. leaving a `dev` cluster running while executing `make test-intg` or `make scenario`) easily leads to localhost port collisions. To prevent this, the `AEGIS_ENV` variable switches internal port-forwarding maps between `local`, `intg-test`, and `scenario` modes. The specific port sets mapped to your host are:
> - **local** (`make dev-up`): Tilt (10350), Kafka (bootstrap 39092, brokers 30090-30092), Etcd (36379), LLM (31434), Mailpit (SMTP 30250, web 38025)
> - **intg-test** (`make test-intg`): Tilt (10352), Kafka (bootstrap 39093, brokers 30094-30096), Etcd (36380), LLM (31435), Mailpit (SMTP 30251, web 38026)
> - **scenario** (`make scenario`): Tilt (10354), Kafka (bootstrap 39094, brokers 30098-30100), Etcd (36381), LLM (31436), Mailpit (SMTP 30252, web 38027)
>
> They're all in `scripts/ports.json`, which `aegis-cli` reads too.
> 
> The `AEGIS_KUSTOMIZE_OVERLAY` env variable pairs with this to ensure the correct overlay is rendered (by default `infra/kustomize/overlays/intg-test` when `AEGIS_ENV=intg-test`, `infra/kustomize/overlays/local` otherwise).

> [!TIP]
> **Configuring the Local LLM Model (Ollama)**
> By default the LLM pod pulls `qwen2.5:0.5b` on its first start into `~/.aegis-ollama-cache` (mounted into the kind nodes), so later clusters reuse it. It's a compact (~400 MB) sub-1B model that reliably generates structured Markdown incident reports without failing formatting validation. You can swap in any Ollama or Qwen model between 0.5B and 2B parameters (e.g., `qwen2.5:1.5b`, `llama3.2:1b`, `gemma2:2b`). The model comes from the Helm values, in two places: `llm.model` is what the pod pulls and `composer.llmModel` is what the Composer asks for, so change both (in `values-local.yaml` for local runs). `OLLAMA_MODEL` in `Tiltfile.infra` is only a build arg for the image; the pod's own `OLLAMA_MODEL` comes from `llm.model`. The pod stays unready until the model is pulled.
>
> [!IMPORTANT]
> **Shared Infrastructure Impact**
> `values-local.yaml` is shared by `make dev-up`, `make test-intg` and the scenario runner, so a model change there hits all three. Ensure any selected model consistently passes both incident report Markdown validation and integration tests.

## Triggering a failure

With the stack up, watch the pods (`kubectl -n aegis-system get pods`) and the CP logs, then break something:

- Default stack (`SYNTHETIC` agents): set the agent simulation mode to `overheat`, `vram_pressure`, `ecc_burst`, `latency_spike`, `model_crash` or `sdc` (`POST /simulate` on the agent's admin port, or `agent.simulationMode` in the values).
- Simulated GPUs: bring Tilt up with `make tilt-gpu-mock-up` instead (it needs the cluster, so `make tf-up` first, or stop the Tilt from `make dev-up`), then inject faults with nvml-mock's own CLI, e.g. `make gpu-mock-ctl ARGS="fail --gpu 0 --mode lost"` or `make gpu-mock-ctl ARGS="temp --gpu 3 95"`.

The incident report lands in Mailpit (web UI on `localhost:38025` for the local stack). For bigger, scripted failures use the [scenario runner](../../README.md#scenario-runner).

## Troubleshooting & Teardown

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

## Diagrams

The three README diagrams are hand-written D2 in `docs/diagrams/` (`_style.d2` holds the shared colours). Edit the `.d2`, then run the command on its first line to re-render the SVG next to it, e.g.

```sh
mise exec -- d2 docs/diagrams/incident-fsm.d2 docs/diagrams/incident-fsm.svg
```

Commit both files. Nothing checks they're in sync, so re-render whenever you touch the source. The layout is TALA with a fixed seed (`tala-seeds`), so the same source gives the same picture; if a change makes a mess of it, try a few other seeds before restructuring.
