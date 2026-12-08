# aegis-agent

The GPU node agent: C++20, one pod per GPU node (DaemonSet). It reads the GPUs, runs idle-time SDC
tests, scrubs anything it ships, and streams it all to the control plane. It decides nothing; the
CP's rules do, for SDC included.

## Data sources (`AEGIS_TELEMETRY_DATA_SOURCE`)

| Value | GPUs come from | Use it for |
|---|---|---|
| `GPU` | the real driver (`libnvidia-ml.so`, optionally a DCGM nv-hostengine) | GPU nodes |
| `GPU-MOCK` | NVIDIA's [nvml-mock](https://github.com/NVIDIA/k8s-test-infra) `libnvidia-ml.so` and a profile (8x H100, MIG 2x 1g.10gb). Same agent code path as `GPU`; faults come from `nvml-mock-ctl` | kind, black-box tests |
| `SYNTHETIC` (default; `MOCK` still accepted) | a small port of the old Python synthetic collector | fast tests, the scenario runner, machines without GPU tooling |

`GPU` refuses to start if `MOCK_NVML_CONFIG` is set (that's nvml-mock), and `GPU-MOCK` refuses to start without it, so simulated data can't pass for real data. Neither ever falls back to `SYNTHETIC`.

## Identity and GPU type

- `AEGIS_WORKER_ID` (required): Helm sets it to `$(POD_NAMESPACE)--$(POD_NAME)`. Lowercase DNS characters only: a `:` would split the CP's etcd keys.
- `AEGIS_NODE_ID` (required): `$(NODE_NAME)`.
- `AEGIS_GPU_VENDOR`, `AEGIS_GPU_MODEL`, `AEGIS_GPU_DRIVER_VERSION` (optional): pick the provider and are checked against what the driver reports (model is a case-insensitive substring, driver an exact or prefix match). Unset means autodetect. A mismatch, an unsupported vendor (`amd` and `intel` for now, or a name we don't know) or no detectable GPU exits with `78` (EX_CONFIG) and a log line saying why.

Every sample carries all GPUs: index, `GPU-` UUID, PCI bus ID, MIG instances (`MIG-` UUID, GI/CI, profile), vGPU instances, health (`LOST` when it falls off the bus), utilization, memory, temperature, power, throttle reasons, volatile ECC counters, row-remap state and the XIDs seen since the last sample. Board serials and process names are HMAC-pseudonymized with `AEGIS_REDACTION_KEY`.

## Silent data corruption

- **Agent:** runs DCGM's `diagnostic` test (sustained GEMM, every result checked) through `AEGIS_DCGM_HOSTENGINE_ADDR`, and reports the verdict, the `DCGM_FR_*` codes and how many runs in a row each code has failed.
- **Agent scheduling:** a GPU is only tested when it's idle (no compute processes, under 5% utilization for 5 minutes) and not lost. Its first test lands at a random point in the first 24h after the agent sees it, then every 24h ±10%, so a DaemonSet doesn't test every GPU at once; each run takes 60s. Tunable with `AEGIS_SDC_ENABLED`, `AEGIS_SDC_INTERVAL_SECONDS`, `AEGIS_SDC_JITTER`, `AEGIS_SDC_TEST_DURATION_SECONDS`, `AEGIS_SDC_IDLE_UTILIZATION`, `AEGIS_SDC_IDLE_WINDOW_SECONDS`.
- **Control Plane:** `silent_data_corruption` (critical) fires when an integrity code (`DCGM_FR_FAULTY_MEMORY`, `DCGM_FR_MEMORY_MISMATCH`, `DCGM_FR_NAN_VALUE`, `DCGM_FR_L1TAG_MISCOMPARE`) failed twice in a row, or once with uncorrected ECC growth, a row-remap failure or a memory XID (48/63/64/94/95) on the same GPU. "Reproduce before you quarantine", as Meta describes in *Detecting Silent Data Corruptions in the Wild*.
- No hostengine just means no SDC tests, reported in `/ready`. The agent retries the hostengine once a minute, so starting before the GPU Operator's DCGM pod is fine. `GPU-MOCK` runs without one: DCGM diagnostics need a real CUDA device, and the chart sets no hostengine for it. `SYNTHETIC` has an `sdc` mode for exercising the whole path.

## Artifacts and sanitization

The agent captures GPU state dumps (from NVML), XID logs, SDC reports and, in `SYNTHETIC` `model_crash`, a stack trace. Each one is UTF-8 repaired, stripped of ANSI/control characters, run through the redaction rules, capped at 512 bytes per line, summarized and hashed. It's only sent when it changes, plus once on every new stream, so a new owner CP after a redirect still gets it. The rules live in one place, [`contracts/redaction/patterns.json`](../../contracts/redaction/patterns.json): the agent compiles them in (RE2), the Composer loads them (Python `re`), and both run [`vectors.json`](../../contracts/redaction/vectors.json) in their tests.

## Health

- `GET /health` (liveness): the collector, the CP stream and the SDC scheduler each tick a heartbeat; 503 if one stalls for more than 3 periods (a long DCGM test declares itself busy first).
- `GET /ready`: GPU provider, collector (a recent sample), CP stream, telemetry queue (`degraded` when full), SDC and admin API. A missing Control Plane shows as `degraded` but stays ready; gating rollouts on the CP would turn a CP outage into an agent outage.
- `POST /simulate` keeps the Python agent's contract (`GET /diagnostics/buffer` is gone until `TriggerDiagnostics` is built). `/simulate` takes GPU faults only in `SYNTHETIC`; in `GPU-MOCK` only agent-process modes (`normal`, `missed_heartbeat`, `freeze`, `network_partition`, `restart`), and in `GPU` it doesn't exist.

## Layout

```
src/
  main.cc                 signals, exit codes (78 = config), --healthcheck
  app/                    Agent (owns every thread) and Collector (the sampling loop)
  gpu/provider.h          GpuProvider / SdcProbe interfaces
  gpu/registry.cc         GPU | GPU-MOCK | SYNTHETIC selection, vendor autodetect, type-hint check
  gpu/nvidia/             the NVIDIA package; nvidia_provider.h is its only public header
    internal/             NVML + DCGM function tables (dlopen), device reader, XID watcher,
                          state dump, DCGM SDC probe
  gpu/synthetic/          port of the old Python synthetic collector
  sdc/                    scheduler (idle gate, jittered interval, per-code failure streaks)
  sanitize/               RE2 redaction from contracts/redaction, UTF-8 repair, HMAC pseudonyms
  artifacts/              artifact store (sanitize, summarize, cap, hash), send tracker, XIDs
  transport/              bidi stream client, discovery, full-jitter backoff, proto mapping
  admin/                  /health /ready /simulate (cpp-httplib)
  health/ config/ identity/ log/ common/ (nlohmann/json) concurrency/ sim/
tests/unit/               GoogleTest; fake NVML/DCGM tables, in-process fake CP
tests/fuzz/               libFuzzer (sanitizer, summarizer)
bench/                    Google Benchmark (queue, sanitizer throughput)
```

Black-box tests live with the other integration tests in `tests/integration/agent`.

## Threads

| Thread | Does | Liveness |
|---|---|---|
| collector | samples every `AEGIS_HEARTBEAT_INTERVAL_SECONDS` on steady-clock deadlines, refreshes artifacts, queues telemetry | `collector` beat |
| stream (+ reader) | owns the gRPC stream; writer drains the queue, reader handles `accepted`/`redirect` | `control_plane_stream` beat |
| sdc | picks an idle GPU, runs the DCGM diagnostic, records the verdict; while nv-hostengine is unreachable, retries the connection once a minute | `sdc_scheduler` beat (busy budget while a test or a connect runs) |
| xid | blocks in `nvmlEventSetWait` for XID critical errors; once a GPU in the set is lost every wait fails, so it retries every 200 ms rather than backing off, and the collector gives a newly lost GPU up to 1 s for its XID so it rides on the sample the CP raises `gpu_lost` from | inside the NVIDIA provider |
| admin | cpp-httplib's pool | `/ready` → `admin_api` |
| main | `sigwait` for SIGTERM/SIGINT, ordered shutdown | |

The queue between collector and stream is bounded (16) and drops the oldest sample when full:
a fresh sample is worth more than an old one. Shutdown runs in reverse data-flow order: stop
sampling, send `SHUTTING_DOWN` and wait up to 2 s for the ack, abort any DCGM test, close the
admin API.

## Environment

| Variable | Default | |
|---|---|---|
| `AEGIS_WORKER_ID` | required | `<ns>--<pod>` |
| `AEGIS_NODE_ID` | required | node name |
| `AEGIS_CP_BOOTSTRAP_URLS` | `aegis-control-plane:50051` | comma separated |
| `AEGIS_TELEMETRY_DATA_SOURCE` | `SYNTHETIC` | `GPU`, `GPU-MOCK`, `SYNTHETIC` (`MOCK` accepted) |
| `AEGIS_SIMULATION_MODE` | `normal` | SYNTHETIC: all modes; others: `normal`, `missed_heartbeat`, `freeze`, `network_partition`, `restart` |
| `AEGIS_HEARTBEAT_INTERVAL_SECONDS` | `5` | |
| `AEGIS_AGENT_API_BIND` / `AEGIS_AGENT_API_PORT` | `0.0.0.0` / `8080` | |
| `AEGIS_GPU_VENDOR` / `AEGIS_GPU_MODEL` / `AEGIS_GPU_DRIVER_VERSION` | unset | declared GPU type, verified against the driver |
| `AEGIS_NVML_LIBRARY_PATH` / `AEGIS_DCGM_LIBRARY_PATH` | `libnvidia-ml.so.1` / `libdcgm.so.4` | |
| `AEGIS_DCGM_HOSTENGINE_ADDR` | unset (no SDC tests) | `host:port` or a unix socket path |
| `AEGIS_SDC_ENABLED`, `AEGIS_SDC_TEST`, `AEGIS_SDC_INTERVAL_SECONDS`, `AEGIS_SDC_JITTER`, `AEGIS_SDC_TEST_DURATION_SECONDS`, `AEGIS_SDC_IDLE_UTILIZATION`, `AEGIS_SDC_IDLE_WINDOW_SECONDS` | `true`, `diagnostic`, `86400`, `0.1`, `60`, `0.05`, `300` | |
| `AEGIS_REDACTION_KEY` | random per process | HMAC key for pseudonyms; mount from a Secret |
| `LOG_FORMAT`, `AEGIS_DEBUG` | `text`, `false` | same as pylogger |

## Building and testing

```sh
make agent-build agent-test     # debug build + unit tests (GoogleTest)
make test-agent-intg            # black-box: the binary vs a mock CP, SYNTHETIC and GPU-MOCK
make agent-asan agent-tsan      # sanitizer presets
make agent-tidy agent-fuzz      # clang-tidy, 60s libFuzzer per target (FUZZ_SECONDS)
make agent-bench agent-format agent-image agent-proto
```

All of these except `agent-image` (a plain `docker build` of the whole Dockerfile) run in the pinned builder image (`services/agent/Dockerfile`, target `deps`) with the repo mounted, so any machine with Docker gets the same compiler and dependencies. `AGENT_NATIVE=1` uses the host toolchain instead (cmake and ninja from mise; `mise run vcpkg-bootstrap`). It also needs NVIDIA's `cuda-nvml-dev-13-4` and `datacenter-gpu-manager-4-dev` packages, with their include folders on `CPLUS_INCLUDE_PATH` (the builder image copies the headers into `/usr/local/include`).

The first run builds the builder image, which compiles gRPC through vcpkg; expect tens of minutes once.
Presets: `debug`, `release`, `bench`, `asan-ubsan`, `tsan`, `tidy`, `fuzz`. The rest of the test
suites are in [docs/guides/testing.md](../../docs/guides/testing.md).

## GPU-MOCK locally

```sh
make tilt-gpu-mock-up                                  # local stack, agents on nvml-mock GPUs
make gpu-mock-ctl ARGS="fail --gpu 0 --mode lost"      # -> gpu_lost incident
make gpu-mock-ctl ARGS="temp --gpu 3 95"               # -> gpu_overheat after 3 samples
make gpu-mock-ctl ARGS="reset --gpu all"
```

## Engineering judgements

1. **dlopen, not link.** NVML and DCGM are loaded at runtime through function tables. One binary runs on real drivers and on nvml-mock, a missing symbol means "capability absent" rather than a crash, and the tests swap in fake tables.
2. **GPU-MOCK without nvml-mock's node agent.** nvml-mock can inject its library node-wide through NRI/CDI, but that depends on containerd NRI and its device-plugin machinery, none of which a read-only monitoring pod needs. The chart instead copies `libnvidia-ml.so.1` out of the pinned `ghcr.io/nvidia/nvml-mock:0.6.0` image in an initContainer, mounts the profile from a ConfigMap (`infra/helm/aegis/files/gpu-mock`, rendered by nvml-mock's own chart), and keeps a sidecar with `nvml-mock-ctl` in it. `make gpu-mock-ctl` execs into that sidecar to write the overrides file, which the library re-reads every second. Every GPU value still comes from nvml-mock; the agent can't tell the difference.
3. **Builder image with prebuilt dependencies.** vcpkg (tag `2026.07.29`) builds gRPC, protobuf and friends once, into the `deps` layer, with one release-only triplet used as both host and target (`services/agent/cmake/triplets`). The first `make agent-build` is slow (tens of minutes); every preset after that reuses the layer. CMake 4.4.4 comes from Kitware's tarball because vcpkg at that tag needs CMake 4 and Debian trixie ships 3.31. apt is pinned to a `snapshot.debian.org` date.
4. **Official NVIDIA headers, not vendored.** The builder image takes `nvml.h` from `cuda-nvml-dev-13-4` (13.4.92) and the DCGM headers from `datacenter-gpu-manager-4-dev` (4.7.0), straight from NVIDIA's apt repo with sha256 checks. go-nvml's copy of `nvml.h` wasn't an option: it wraps every handle in a struct for cgo.
5. **Strictly increasing timestamps.** The CP treats the agent timestamp as a sequence number and drops anything not newer than the last sample. NTP stepping the agent clock back used to silently drop samples until the clock caught up. The agent now never emits a timestamp that isn't at least 1µs past the previous one.
6. **512-byte line cap.** It keeps hostile input in check, and keeps the artifact lines in an email well under SMTP's 998-character limit.
7. **TSan runs with ASLR off.** On 6.x kernels ThreadSanitizer dies with "unexpected memory mapping" because mmap randomization uses more bits than its shadow layout expects. The tsan preset runs the tests under `setarch -R`, and `make agent-tsan` starts its container with `--security-opt seccomp=unconfined` so `setarch` may call `personality()`. Only that target is affected. gRPC and abseil come from vcpkg uninstrumented, so TSan can't see their locking and flags races inside their frames that aren't real; the tsan preset therefore skips the stream-client and HTTP-server tests (they run under ASan/UBSan and debug) and concentrates on the agent's own synchronization.
8. **`AEGIS_REDACTION_KEY` comes from a Secret** you name in `agent.redactionKeySecret.name`. It's empty by default, and then each agent picks a random key, so pseudonyms only match within one process lifetime.
9. **clang-tidy runs two jobs by default.** Each process parses the gRPC/protobuf headers and needs 1-2 GB. Running one per core took down an 8 GB Colima VM, Docker daemon included. `make agent-tidy TIDY_JOBS=8` on a bigger machine. The generated protobuf sources aren't linted (`aegis_proto` clears `CXX_CLANG_TIDY`).
