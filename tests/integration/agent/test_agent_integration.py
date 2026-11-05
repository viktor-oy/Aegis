"""Black-box tests for the C++ agent.

The real binary (AEGIS_AGENT_BIN) runs as a subprocess against an in-process mock control plane.
Two data sources are covered:
  - SYNTHETIC: no GPU tooling at all;
  - GPU-MOCK: NVIDIA's nvml-mock libnvidia-ml.so, so the agent runs its real NVML code path on
    simulated GPUs, and faults are injected with nvml-mock-ctl, never with agent code.
`make test-agent-intg` runs these inside the agent builder image, which ships both.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import socket
import subprocess
from collections import deque
from pathlib import Path

import grpc
import httpx
import pytest
import pytest_asyncio
from aegis.v1 import aegis_pb2, aegis_pb2_grpc

AGENT_BIN = os.environ.get("AEGIS_AGENT_BIN", "")
MOCK_LIB = os.environ.get("AEGIS_TEST_NVML_MOCK_LIB", "")
MOCK_CTL = os.environ.get("AEGIS_TEST_NVML_MOCK_CTL", "")
REPO = Path(__file__).resolve().parents[3]
MOCK_PROFILE = REPO / "infra" / "helm" / "aegis" / "files" / "gpu-mock"
WORKER_ID = "aegis-system--test-worker"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not AGENT_BIN or not Path(AGENT_BIN).exists(), reason="AEGIS_AGENT_BIN not built"),
]
needs_nvml_mock = pytest.mark.skipif(
    not MOCK_LIB or not Path(MOCK_LIB).exists(), reason="nvml-mock not available (run in the builder image)"
)


class MockControlPlane(aegis_pb2_grpc.ControlPlaneTelemetryServicer):
    def __init__(self) -> None:
        self.received_samples: list[aegis_pb2.AgentTelemetry] = []
        self.responses: deque[object] = deque()
        self.connection_count = 0

    async def StreamTelemetry(self, request_iterator, context):  # noqa: N802
        self.connection_count += 1
        try:
            async for request in request_iterator:
                self.received_samples.append(request)
                if self.responses:
                    resp = self.responses.popleft()
                    if isinstance(resp, Exception):
                        await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "exhausted")
                    else:
                        yield resp
                else:
                    yield aegis_pb2.ControlPlaneDirective(
                        directive_type="accepted", correlation_id=request.correlation_id
                    )
        except asyncio.CancelledError:
            pass

    def artifacts(self, kind: int) -> list[aegis_pb2.DiagnosticArtifact]:
        return [a for s in self.received_samples for a in s.artifacts if a.kind == kind]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def eventually(predicate, timeout: float = 5.0) -> bool:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.05)
    return bool(predicate())


def base_env(target: str, port: int) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AEGIS_", "MOCK_NVML"))}
    env.update(
        {
            "AEGIS_WORKER_ID": WORKER_ID,
            "AEGIS_NODE_ID": "test-node-1",
            "AEGIS_CP_BOOTSTRAP_URLS": target,
            "AEGIS_HEARTBEAT_INTERVAL_SECONDS": "0.1",
            "AEGIS_SIMULATION_MODE": "normal",
            "AEGIS_TELEMETRY_DATA_SOURCE": "SYNTHETIC",
            "AEGIS_AGENT_API_BIND": "127.0.0.1",
            "AEGIS_AGENT_API_PORT": str(port),
            "AEGIS_REDACTION_KEY": "integration-test-key",
        }
    )
    return env


def mock_gpu_env(tmp_path: Path) -> dict[str, str]:
    return {
        "AEGIS_TELEMETRY_DATA_SOURCE": "GPU-MOCK",
        "AEGIS_NVML_LIBRARY_PATH": MOCK_LIB,
        "AEGIS_GPU_VENDOR": "nvidia",
        "AEGIS_GPU_MODEL": "H100",
        "MOCK_NVML_CONFIG": str(MOCK_PROFILE / "config.yaml"),
        "MOCK_MIG_PROFILES_CONFIG": str(MOCK_PROFILE / "mig-profiles.yaml"),
        "MOCK_NVML_OVERRIDES": str(tmp_path / "overrides.yaml"),
    }


def mock_ctl(env: dict[str, str], *args: str) -> None:
    subprocess.run(
        [MOCK_CTL, "--file", env["MOCK_NVML_OVERRIDES"], "--config", env["MOCK_NVML_CONFIG"], *args],
        check=True,
        capture_output=True,
        env={**os.environ, "MOCK_MIG_PROFILES_CONFIG": env["MOCK_MIG_PROFILES_CONFIG"]},
    )


@pytest_asyncio.fixture
async def cp_server_factory():
    servers = []

    async def _create():
        server = grpc.aio.server()
        servicer = MockControlPlane()
        aegis_pb2_grpc.add_ControlPlaneTelemetryServicer_to_server(servicer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        servers.append(server)
        return servicer, f"127.0.0.1:{port}"

    yield _create
    for s in servers:
        await s.stop(grace=0.1)


@pytest_asyncio.fixture
async def agent_setup():
    processes: list[asyncio.subprocess.Process] = []

    async def _create(target: str, extra_env: dict[str, str] | None = None, wait_ready: bool = True):
        port = free_port()
        env = base_env(target, port)
        env.update(extra_env or {})
        proc = await asyncio.create_subprocess_exec(
            AGENT_BIN, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
        )
        processes.append(proc)
        proc.api = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
        if not wait_ready:
            return proc
        async with httpx.AsyncClient() as client:
            for _ in range(100):
                with contextlib.suppress(httpx.HTTPError):
                    if (await client.get(f"{proc.api}/health")).status_code == 200:  # type: ignore[attr-defined]
                        return proc
                if proc.returncode is not None:
                    break
                await asyncio.sleep(0.1)
        out, _ = await proc.communicate()
        raise RuntimeError(f"agent did not come up:\n{out.decode(errors='replace')}")

    yield _create
    for p in processes:
        if p.returncode is None:
            p.terminate()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(p.wait(), timeout=5.0)
            if p.returncode is None:
                p.kill()


# ---------------------------------------------------------------------------------------------
# Streaming and control-plane interaction (ported from the Python agent's tests)
# ---------------------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_grpc_stream_accepted_with_identity(cp_server_factory, agent_setup):
    cp, target = await cp_server_factory()
    await agent_setup(target)
    assert await eventually(lambda: len(cp.received_samples) >= 3)
    s = cp.received_samples[0]
    assert s.worker_id == WORKER_ID
    assert s.node_id == "test-node-1"
    assert s.system.data_source == "SYNTHETIC"
    assert len(s.gpus) == 1 and s.gpus[0].uuid.startswith("GPU-")
    assert s.gpus[0].serial_pseudonym.startswith("ps_")
    assert s.HasField("model_server_healthy") and s.model_server_healthy
    stamps = [x.timestamp for x in cp.received_samples]
    assert stamps == sorted(stamps) and len(set(stamps)) == len(stamps)
    assert s.correlation_id == f"{WORKER_ID}-1"


@pytest.mark.asyncio
async def test_grpc_stream_redirect(cp_server_factory, agent_setup):
    cp1, target1 = await cp_server_factory()
    cp2, target2 = await cp_server_factory()
    cp1.responses.append(aegis_pb2.ControlPlaneDirective(directive_type="redirect", owner_hint=target2))
    await agent_setup(target1)
    assert await eventually(lambda: len(cp2.received_samples) >= 1)
    assert cp1.connection_count >= 1
    # The new owner gets the artifacts too: it has never seen them.
    assert cp2.artifacts(aegis_pb2.ARTIFACT_KIND_GPU_STATE_DUMP)


@pytest.mark.asyncio
async def test_resource_exhausted_backs_off_and_reconnects(cp_server_factory, agent_setup):
    cp, target = await cp_server_factory()
    cp.responses.append(Exception("resource exhausted"))
    await agent_setup(target)
    assert await eventually(lambda: cp.connection_count >= 2, timeout=8)


# ---------------------------------------------------------------------------------------------
# Admin API
# ---------------------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_health_and_ready(cp_server_factory, agent_setup):
    _, target = await cp_server_factory()
    agent = await agent_setup(target)
    async with httpx.AsyncClient() as client:
        health = await client.get(f"{agent.api}/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"
        assert {"collector", "control_plane_stream", "sdc_scheduler"} <= set(health.json()["checks"])
        ready = await client.get(f"{agent.api}/ready")
        assert ready.status_code == 200
        assert ready.json()["checks"]["gpu_provider"]["status"] == "ok"


@pytest.mark.asyncio
async def test_ready_reports_missing_control_plane_as_degraded(agent_setup):
    agent = await agent_setup(f"127.0.0.1:{free_port()}")  # nobody listening
    async with httpx.AsyncClient() as client:
        ready = await client.get(f"{agent.api}/ready")
    assert ready.status_code == 200  # a CP outage must not fail readiness
    assert ready.json()["checks"]["control_plane_stream"]["status"] == "degraded"


@pytest.mark.asyncio
async def test_diagnostics_buffer(cp_server_factory, agent_setup):
    _, target = await cp_server_factory()
    agent = await agent_setup(target)
    await asyncio.sleep(0.5)
    async with httpx.AsyncClient() as client:
        data = (await client.get(f"{agent.api}/diagnostics/buffer")).json()
    assert data["worker_id"] == WORKER_ID
    assert data["node_id"] == "test-node-1"
    assert data["telemetry_window"]
    assert "failure_indicators" in data


@pytest.mark.asyncio
async def test_simulate_model_crash_sends_scrubbed_stacktrace_once(cp_server_factory, agent_setup):
    cp, target = await cp_server_factory()
    agent = await agent_setup(target)
    async with httpx.AsyncClient() as client:
        resp = await client.post(f"{agent.api}/simulate", json={"mode": "model_crash", "correlation_id": "c-42"})
        assert resp.status_code == 200 and resp.json()["mode"] == "model_crash"
        assert (await client.post(f"{agent.api}/simulate", json={"mode": "meltdown"})).status_code == 400

    def crashed():
        return [s for s in cp.received_samples if s.synthetic_failure == "model_crash"]

    assert await eventually(lambda: len(crashed()) >= 3)
    assert crashed()[0].correlation_id == "c-42"
    assert not crashed()[0].model_server_healthy
    traces = cp.artifacts(aegis_pb2.ARTIFACT_KIND_STACKTRACE)
    assert len(traces) == 1, "unchanged artifacts must not be resent on the same stream"
    trace = traces[0]
    assert "alice@example.com" not in trace.content and "hf_abcdef" not in trace.content
    assert "[REDACTED:email]" in trace.content
    assert trace.redaction_counts["email"] == 1
    assert "RuntimeError: CUDA error" in trace.summary


@pytest.mark.asyncio
async def test_missed_heartbeat_mode_stops_samples(cp_server_factory, agent_setup):
    cp, target = await cp_server_factory()
    agent = await agent_setup(target)
    assert await eventually(lambda: len(cp.received_samples) >= 2)
    async with httpx.AsyncClient() as client:
        await client.post(f"{agent.api}/simulate", json={"mode": "missed_heartbeat"})
    await asyncio.sleep(0.4)
    count = len(cp.received_samples)
    await asyncio.sleep(0.6)
    assert len(cp.received_samples) <= count + 1


@pytest.mark.asyncio
async def test_sdc_mode_reports_reproduced_failures(cp_server_factory, agent_setup):
    cp, target = await cp_server_factory()
    agent = await agent_setup(
        target,
        {"AEGIS_SDC_INTERVAL_SECONDS": "1", "AEGIS_SDC_JITTER": "0", "AEGIS_SDC_IDLE_WINDOW_SECONDS": "0"},
    )
    async with httpx.AsyncClient() as client:
        await client.post(f"{agent.api}/simulate", json={"mode": "sdc"})

    def streak() -> int:
        for s in reversed(cp.received_samples):
            for r in s.sdc_results:
                if r.verdict == aegis_pb2.SDC_VERDICT_FAIL:
                    return r.consecutive_failures_by_code["DCGM_FR_FAULTY_MEMORY"]
        return 0

    assert await eventually(lambda: streak() >= 2, timeout=10)
    assert cp.artifacts(aegis_pb2.ARTIFACT_KIND_SDC_REPORT)


@pytest.mark.asyncio
async def test_sigterm_sends_shutting_down_and_exits_cleanly(cp_server_factory, agent_setup):
    cp, target = await cp_server_factory()
    agent = await agent_setup(target)
    assert await eventually(lambda: len(cp.received_samples) >= 2)
    agent.send_signal(signal.SIGTERM)
    assert await asyncio.wait_for(agent.wait(), timeout=5) == 0
    assert cp.received_samples[-1].lifecycle == aegis_pb2.LIFECYCLE_SHUTTING_DOWN


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "env",
    [
        {"AEGIS_WORKER_ID": "aegis-system:test-worker"},
        {"AEGIS_TELEMETRY_DATA_SOURCE": "GPU", "AEGIS_NVML_LIBRARY_PATH": "/nonexistent/libnvidia-ml.so.1"},
        {"AEGIS_TELEMETRY_DATA_SOURCE": "GPU", "MOCK_NVML_CONFIG": "/etc/nvml-mock/config.yaml"},
        {"AEGIS_TELEMETRY_DATA_SOURCE": "GPU", "AEGIS_GPU_VENDOR": "amd"},
    ],
    ids=["colon-in-worker-id", "no-gpu-driver", "mock-library-as-real-gpu", "unsupported-vendor"],
)
async def test_misconfiguration_exits_ex_config(agent_setup, env):
    agent = await agent_setup(f"127.0.0.1:{free_port()}", env, wait_ready=False)
    assert await asyncio.wait_for(agent.wait(), timeout=10) == 78


# ---------------------------------------------------------------------------------------------
# GPU-MOCK: the real NVML path on nvml-mock GPUs
# ---------------------------------------------------------------------------------------------


@needs_nvml_mock
@pytest.mark.asyncio
async def test_gpu_mock_reports_physical_and_mig_identity(cp_server_factory, agent_setup, tmp_path):
    cp, target = await cp_server_factory()
    agent = await agent_setup(target, mock_gpu_env(tmp_path))
    assert await eventually(lambda: len(cp.received_samples) >= 2)
    s = cp.received_samples[-1]
    assert s.system.vendor == "nvidia"
    assert s.system.data_source == "GPU-MOCK"
    assert s.system.type_source == "env"
    assert "H100" in s.system.model
    assert len(s.gpus) == 8
    gpu = s.gpus[0]
    assert gpu.uuid.startswith("GPU-") and gpu.pci_bus_id
    assert gpu.mig_enabled and len(gpu.mig_devices) == 2
    assert all(m.uuid.startswith("MIG-") and m.profile == "1g.10gb" for m in gpu.mig_devices)
    dumps = cp.artifacts(aegis_pb2.ARTIFACT_KIND_GPU_STATE_DUMP)
    assert len({d.gpu_uuid for d in dumps}) == 8
    async with httpx.AsyncClient() as client:
        assert (await client.post(f"{agent.api}/simulate", json={"mode": "overheat"})).status_code == 400


@needs_nvml_mock
@pytest.mark.asyncio
async def test_gpu_mock_faults_come_from_nvml_mock_ctl(cp_server_factory, agent_setup, tmp_path):
    cp, target = await cp_server_factory()
    env = mock_gpu_env(tmp_path)
    await agent_setup(target, env)
    assert await eventually(lambda: len(cp.received_samples) >= 1)

    mock_ctl(env, "temp", "--gpu", "0", "95")
    mock_ctl(env, "fail", "--gpu", "1", "--mode", "lost")

    def latest():
        return cp.received_samples[-1].gpus

    # nvml-mock clamps the pin to the board's limit (92C on this H100 profile); what matters is that
    # the agent reports the heat the tool injected, above the CP's 85C overheat threshold.
    assert await eventually(lambda: latest()[0].temperature_celsius >= 85, timeout=8)
    assert await eventually(lambda: latest()[1].health == aegis_pb2.GPU_HEALTH_LOST, timeout=8)
    assert latest()[1].uuid.startswith("GPU-")  # a lost GPU keeps its identity
    assert latest()[2].health == aegis_pb2.GPU_HEALTH_OK


@needs_nvml_mock
@pytest.mark.asyncio
async def test_gpu_mock_declared_model_must_match(agent_setup, tmp_path):
    env = {**mock_gpu_env(tmp_path), "AEGIS_GPU_MODEL": "A100"}
    agent = await agent_setup(f"127.0.0.1:{free_port()}", env, wait_ready=False)
    assert await asyncio.wait_for(agent.wait(), timeout=10) == 78
