# aegis-agent

The GPU node agent: C++20, one pod per GPU node. It reads the GPUs, runs idle-time SDC tests,
scrubs anything it ships, and streams it all to the control plane. It decides nothing; the CP's
rules do.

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
  sdc/                    scheduler (idle gate, jittered interval) and per-code streak tracker
  sanitize/               RE2 redaction from contracts/redaction, UTF-8 repair, HMAC pseudonyms
  artifacts/              artifact store (sanitize, summarize, cap, hash), send tracker, XIDs
  transport/              bidi stream client, discovery, full-jitter backoff, proto mapping
  admin/                  /health /ready /diagnostics/buffer /simulate (cpp-httplib)
  health/ diag/ config/ identity/ log/ common/ concurrency/ sim/
tests/unit/               GoogleTest; fake NVML/DCGM tables, in-process fake CP
tests/fuzz/               libFuzzer (sanitizer, summarizer)
bench/                    Google Benchmark (queue, sanitizer throughput)
third_party/              nvml.h, DCGM headers (headers only, see third_party/README.md)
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
| `AEGIS_SIMULATION_MODE` | `normal` | SYNTHETIC: all modes; others: `missed_heartbeat`, `freeze`, `network_partition`, `restart` |
| `AEGIS_HEARTBEAT_INTERVAL_SECONDS` | `5` | |
| `AEGIS_AGENT_API_BIND` / `AEGIS_AGENT_API_PORT` | `0.0.0.0` / `8080` | |
| `AEGIS_GPU_VENDOR` / `AEGIS_GPU_MODEL` / `AEGIS_GPU_DRIVER_VERSION` | unset | declared GPU type, verified against the driver |
| `AEGIS_NVML_LIBRARY_PATH` / `AEGIS_DCGM_LIBRARY_PATH` | `libnvidia-ml.so.1` / `libdcgm.so.4` | |
| `AEGIS_DCGM_HOSTENGINE_ADDR` | unset (no SDC tests) | `host:port` or a unix socket path |
| `AEGIS_SDC_ENABLED`, `AEGIS_SDC_TEST`, `AEGIS_SDC_INTERVAL_SECONDS`, `AEGIS_SDC_JITTER`, `AEGIS_SDC_TEST_DURATION_SECONDS`, `AEGIS_SDC_IDLE_UTILIZATION`, `AEGIS_SDC_IDLE_WINDOW_SECONDS` | `true`, `diagnostic`, `86400`, `0.1`, `60`, `0.05`, `300` | |
| `AEGIS_REDACTION_KEY` | random per process | HMAC key for pseudonyms; mount from a Secret |
| `LOG_FORMAT`, `AEGIS_DEBUG` | `text`, `false` | same as pylogger |

## Building

From the repo root, `make agent-build agent-test` (see the main README for the rest). The first
run builds the builder image, which compiles gRPC through vcpkg; expect tens of minutes once.
Presets: `debug`, `release`, `bench`, `asan-ubsan`, `tsan`, `tidy`, `fuzz`.
