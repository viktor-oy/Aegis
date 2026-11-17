from __future__ import annotations

import asyncio
import contextlib
import json
import os
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from services.composer.kafka_app import KafkaComposerApp, KafkaComposerConfig
from services.composer.llm_client import (
    InferenceConfig,
    OpenAICompatibleInferenceClient,
    build_inference_client,
)
from services.composer.service import ComposerService
from tests.integration.testutils import wipe_infra_state


async def compose_via_kafka(
    service: ComposerService, event: dict[str, object], timeout: float
) -> dict[str, object]:
    """Runs the composer's Kafka app, publishes `event` to postmortem.requested and returns the
    postmortem.generated event that answers it."""
    config = KafkaComposerConfig(
        bootstrap_servers="localhost:39093",
        group_id=f"test-group-{uuid4()}",
        input_topic="aegis.postmortem.requested",
        output_topic="aegis.postmortem.generated",
        auto_offset_reset="latest",
    )
    app = KafkaComposerApp(config, service)

    task = asyncio.create_task(app.run())
    # Sleep hack: give the Composer's Kafka consumer group time to negotiate and assign
    # partitions. If we don't sleep, we might publish the event before it's fully listening.
    await asyncio.sleep(4)

    try:
        producer = AIOKafkaProducer(bootstrap_servers=config.bootstrap_servers)
        await producer.start()
        print(f"Sending mock diagnostic event {config.input_topic} via kafka: ", event)
        await producer.send_and_wait(config.input_topic, json.dumps(event).encode("utf-8"))
        await producer.stop()

        consumer = AIOKafkaConsumer(
            config.output_topic,
            bootstrap_servers=config.bootstrap_servers,
            group_id=f"test-verify-{uuid4()}",
            auto_offset_reset="earliest",
        )
        await consumer.start()
        try:

            async def wait_for_message() -> dict[str, object]:
                async for msg in consumer:
                    output_event = json.loads(msg.value.decode("utf-8"))
                    if output_event.get("incident_id") == event["incident_id"]:
                        return output_event
                raise AssertionError("consumer stopped before the postmortem arrived")

            return await asyncio.wait_for(wait_for_message(), timeout=timeout)
        finally:
            await consumer.stop()
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def run_test() -> None:
    llm_client = OpenAICompatibleInferenceClient(
        InferenceConfig(
            base_url="http://localhost:31435/v1",
            model=os.environ.get("OLLAMA_MODEL", "qwen2.5:0.5b"),
            timeout_seconds=240.0,
        )
    )
    service = ComposerService(llm_client)

    incident_id = f"test-inc-{uuid4()}"
    diagnostic_event = {
        "event_id": str(uuid4()),
        "incident_id": incident_id,
        "worker_id": "aegis-system--test-worker",
        "payload": {
            "severity": "critical",
            "failure_type": "gpu_overheat",
            "reason": (
                "Temperature reached 90C which exceeds the 85C threshold "
                "for 3 consecutive readings."
            ),
        },
    }

    output_event = await compose_via_kafka(service, diagnostic_event, timeout=180.0)
    assert output_event["event_type"] == "aegis.postmortem.generated"
    markdown_content = output_event["payload"]["markdown"]
    # Use lower case aegis-system--test-worker since LLMs might lowercase it
    assert "aegis-system--test-worker" in markdown_content.lower()
    assert len(markdown_content) > 0

    # Assert that the AI successfully integrated critical context from the prompt
    assert "critical" in markdown_content.lower()
    assert "temperature" in markdown_content.lower()

    # Write markdown artifact to disk
    from pathlib import Path

    artifact_dir = Path("docs/services/composer/local/artifacts")
    artifact_dir.mkdir(parents=True, exist_ok=True)
    artifact_path = artifact_dir / f"{incident_id}.md"
    artifact_path.write_text(markdown_content, encoding="utf-8")
    print(f"\nWritten generated postmortem to: {artifact_path}\n")

    assert diagnostic_event["event_id"] in markdown_content, "Model dropped event_id"
    assert diagnostic_event["incident_id"] in markdown_content, "Model dropped incident_id"
    assert diagnostic_event["worker_id"] in markdown_content, "Model dropped worker_id"


@pytest.mark.integration
def test_composer_kafka_workflow() -> None:
    wipe_infra_state("kafka:aegis.postmortem.requested,aegis.postmortem.generated")
    asyncio.run(run_test())


# A state dump the way the agent ships it, except for the email: the agent would have scrubbed it,
# and the composer's guard has to catch it anyway.
STATE_DUMP = "\n".join(
    [
        '{"gpu": {"uuid": "GPU-5f3c9a1e", "name": "NVIDIA H100 80GB HBM3"},',
        ' "ecc": {"volatile": {"uncorrected": 12, "corrected": 40}},',
        ' "remapped_rows": {"pending": true, "failure": false},',
        ' "throttle_reasons": ["HW_THERMAL_SLOWDOWN"],',
        ' "owner": "ops-oncall@example.org"}',
    ]
)


async def run_simulated_test() -> None:
    service = ComposerService(build_inference_client())
    assert service.inference_client.model == "aegis-simulated"

    incident_id = f"test-inc-sim-{uuid4()}"
    correlation_id = f"default--agent-x-{uuid4().hex[:8]}"
    event = {
        "event_id": str(uuid4()),
        "incident_id": incident_id,
        "worker_id": "default--agent-x",
        "correlation_id": correlation_id,
        "payload": {
            "severity": "critical",
            "failure_type": "ecc_burst",
            "reason": (
                "uncorrected ECC on GPU-5f3c9a1e rose by 12 in 8 samples "
                "(paged oncall@example.com)"
            ),
            "node_id": "gpu-node-7",
            "gpu": {
                "index": 0,
                "uuid": "GPU-5f3c9a1e",
                "pci_bus_id": "00000000:1B:00.0",
                "mig_uuids": [],
            },
            "artifacts": [
                {
                    "kind": "GPU_STATE_DUMP",
                    "gpu_uuid": "GPU-5f3c9a1e",
                    "source": "nvml",
                    "summary": "12 uncorrected volatile ECC errors; a row remap is pending",
                    "content": STATE_DUMP,
                    "content_sha256": "0" * 64,
                    "original_size_bytes": len(STATE_DUMP),
                    "truncated": False,
                }
            ],
        },
    }

    out = await compose_via_kafka(service, event, timeout=30.0)
    assert out["event_type"] == "aegis.postmortem.generated"
    assert out["correlation_id"] == correlation_id
    markdown = out["payload"]["markdown"]
    metadata = out["payload"]["metadata"]

    # The model's own "## Appendix" copy is gone; the verbatim appendix is the only one.
    assert markdown.count("## Appendix") == 1
    assert markdown.count("## Appendix: Diagnostic Artifacts") == 1
    assert metadata["artifact_echo_removed"] >= 1
    assert metadata["artifacts_appended"] == 1
    for line in STATE_DUMP.splitlines()[:4]:
        assert markdown.count(line) == 1, f"artifact line not reproduced exactly once: {line!r}"

    # Suspected Cause came from the artifact summary in the prompt's GPU context block.
    assert "12 uncorrected volatile ECC errors" in markdown

    # Redaction guard: neither the prompt nor the appendix let the addresses through.
    assert "example.com" not in markdown and "example.org" not in markdown
    assert "[REDACTED:email]" in markdown
    assert metadata["redactions"]["prompt"] >= 1
    assert metadata["redactions"]["appendix"] >= 1
    assert metadata["validation_status"] == "valid"


@pytest.mark.integration
def test_composer_kafka_workflow_simulated_inference(monkeypatch: pytest.MonkeyPatch) -> None:
    # No model server: the simulated client also plays a model that ignores "don't reproduce
    # the artifacts", which is the case the echo stripping exists for.
    monkeypatch.setenv("AEGIS_COMPOSER_INFERENCE_MODE", "simulated")
    monkeypatch.setenv("AEGIS_COMPOSER_SIM_FAILURE", "echo_artifacts")
    wipe_infra_state("kafka:aegis.postmortem.requested,aegis.postmortem.generated")
    asyncio.run(run_simulated_test())
