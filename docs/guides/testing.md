# Testing

```sh
make test-unit             # Go, Python (composer) and C++ (agent) unit tests
make test-agent-intg       # agent black-box tests, no cluster needed
make test-intg             # brings up its own kind-aegis-intg-test cluster and infra first
```

Test layout:

- `tests/unit/`: fast, isolated Python unit tests (the composer). Go unit tests sit next to their packages, and the agent's in `services/agent/tests`.
- `tests/integration/`: component-boundary tests for the agent and the composer, plus the shared `testutils`. The Go integration tests live next to their code (`services/**/*_integration_test.go`).

> **Note on Integration Testing State:** The `test-*-intg` targets provision their own cluster and infra, so nothing has to be running first. The tests handle their own state cleanup before executing. To keep things fast, Kafka state wiping is scoped *only* to the topics touched by the specific test (e.g., `kafka:aegis.incident.detected,aegis.diagnostics.requested`).

## Engineering Decisions & Test Infrastructure

To keep testing consistent and the output clean, we stick to a few conventions:

1. **Go Test Runner (`gotestsum`)**: We don't run `go test` directly because it can be messy. The `Makefile` runs `gotest.tools/gotestsum` at `GOTESTSUM_VERSION` (v1.13.0) for all Go tests. You get colorized output and clean summaries: `--format testname` by default, and `--format standard-verbose` with `VERBOSE=1` so logs stream as they happen.
2. **Python Test Runner (`pytest`)**: Our Python `Makefile` targets always pass `--color=yes` because nobody likes reading raw monochrome logs, plus `--log-cli-level=WARNING` (`INFO` and `-s` with `VERBOSE=1`).
3. **Optimized Kafka State Wiping**: Wiping state between tests by deleting and recreating Kafka topics is agonizingly slow. Instead, we use a custom Python script (`scripts/wipe_infra_state.py`) that queries `infra/kafka/topics.yaml` for partition limits and deletes records in *exactly* the scoped topics via `kafka-delete-records.sh` (e.g. `"kafka:aegis.report.generated"`). It's a lot faster than tearing down topics or bouncing JVM containers.
4. **Cyan Test Logs**: Test-progress prints are cyan so you can spot your test boundaries inside the noisy async app logs: Go's `LogInfo` (`tests/integration/testutils/infra.go`) prints a `[TEST: <name>]` prefix, and Python's `log_info` (`scripts/wipe_infra_state.py`) prints the message on its own.
5. **Isolated Integration Test Cluster**: All integration tests target a dedicated Kind cluster (`aegis-intg-test`) with its own host ports (`AEGIS_ENV=intg-test`), so they don't share state or ports with your dev cluster. You don't manage this: invoking `make test-intg` fires up `tests/integration/testutils/ensure_test_infra.py`. It provisions the cluster (`make test-tf-up`), kills any process hogging the test ports, spins up `tilt` in the background, and waits for the services (including the heavy LLM) and the `init-kafka` Tilt resource that creates the topics. If the infra is already up, it returns straight away. Heads up: creating the cluster runs `pkill tilt`, and clearing the ports kills every `resilient-port-forward.sh`, so a running `make dev-up` session loses its Tilt and port-forwards too.

   > [!WARNING]
   > `make test-intg` creates the cluster through Terraform's kind provider, and kind switches your active `kubectl` context to the newly created cluster. If you run tests in a background tab, be aware that your active terminal context might unexpectedly switch on you!
   
   > **Hack / Gotcha (inotify limits):** We run ~15 microservices concurrently during testing, so Tilt tries to stream logs for all of them at once. This blows past the default Linux `fs.inotify.max_user_instances` limit (128) on the Kind node, throwing annoying `failed to create fsnotify watcher: too many open files` errors. Instead of forcing everyone to manually bump sysctl limits on their Mac or Docker VM, the Terraform cluster boot process uses a `null_resource` to sneak in a dynamic sysctl hack (`fs.inotify.max_user_instances=512`) directly inside the Kind node container before handing off to Tilt. It's held up fine so far.

## How-to: Running Specific Tests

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

The agent's own build, sanitizer and fuzz targets are in [services/agent/README.md](../../services/agent/README.md#building-and-testing).

## Wiping State

- **Wipe all test state**: Run `make wipe-infra-state AEGIS_KUBE_CONTEXT="kind-aegis-intg-test"`
- **Wipe infra state manually**: `AEGIS_KUBE_CONTEXT="kind-aegis" make wipe-infra-state TARGETS="etcd kafka:aegis.incident.detected,aegis.diagnostics.requested"` (Targets are space separated, and a `kafka:` target takes a comma-separated topic list. The `AEGIS_KUBE_CONTEXT` environment variable governs which cluster is targeted; you MUST provide it explicitly. If wiping your dev cluster, pass `AEGIS_KUBE_CONTEXT="kind-aegis"`. If wiping tests, pass `AEGIS_KUBE_CONTEXT="kind-aegis-intg-test"`).

**Useful Flags:**
- `VERBOSE=1` (e.g., `make test-intg VERBOSE=1`): Instructs the underlying test runners (`pytest`, `gotestsum`) to stream all debug output and inner service logs as they run, and also pipes the background Control Plane subprocess logs to your terminal for Go integration tests. By default (`VERBOSE=0`), integration tests run in a quiet mode and only print the results of the tests themselves to keep your terminal clean.
- `AEGIS_KUBE_CONTEXT` (No default): `make wipe-infra-state` and `make clear-tilt-ports` refuse to run without it, because they can be highly destructive to state. `make init-kafka` takes it too, but falls back to your current context.

## Local & Integration Test Logging
The Control Plane integration tests (`make test-control-plane-intg`) spawn local CP processes (`cp-a`, `cp-b`), and the scenario runner drives Tilt in the background, so their logs aren't in one place and would clutter the test output. So both write to files:
- **Scenario Runner:** Core orchestrator logs are exported to `/tmp/aegis_scenario_runner_<timestamp>.log`, and Tilt's output to `/tmp/aegis_scenario_tilt.log`.
- **Control Plane Local Subprocesses:** The integration test harness streams complete `DEBUG` level control-plane logs to `/tmp/aegis-integration-tests-cp--<id>--<YYYYMMDD_HHMMSS>.log` regardless of whether the `AEGIS_TEST_VERBOSE` flag is enabled.

When diagnosing tricky split-brain, sharding, or watchdog race conditions locally, check these `/tmp` files to trace exact FSM state transitions across nodes.
