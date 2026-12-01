from __future__ import annotations

import asyncio

from services.composer.prompt import build_prompt
from services.composer.service import ComposerService
from services.composer.validator import validate_report


class StubInferenceClient:
    model = "vllm-test-model"

    async def complete(self, prompt: str, incident_id: str, worker_id: str) -> str:
        return "\n".join(
            [
                f"# GPU Worker Incident {incident_id}",
                "",
                "## Title",
                f"GPU worker incident {incident_id}",
                "## Summary",
                f"Summary for {worker_id}",
                "## Severity",
                "critical",
                "## Affected Worker",
                worker_id,
                "## Timeline",
                "Telemetry arrived and diagnostics were collected.",
                "## Detection",
                "Detected by deterministic control-plane rules.",
                "## Impact",
                "Inference worker capacity was reduced.",
                "## Suspected Cause",
                "GPU failure signal crossed threshold.",
                "## Contributing Factors",
                "Sustained pressure on the worker.",
                "## Recovery Steps",
                "Worker was isolated for remediation.",
                "## Remediation",
                "Tune alerting and drain affected node.",
                "## Follow-ups",
                "Review thermal and model health alerts.",
                "## Trace Links",
                "correlation id retained in event metadata.",
                "## Raw Appendix",
                prompt,
            ]
        )


def test_prompt_includes_guidance_and_ids() -> None:
    event = {
        "incident_id": "inc-1",
        "worker_id": "worker-a",
        "payload": {"severity": "critical", "failure_type": "gpu_overheat"},
    }
    guidance = {"audience": "SRE", "extra_prompt": "focus on remediation"}
    prompt = build_prompt(event, guidance=guidance)
    assert "inc-1" in prompt
    assert "worker-a" in prompt
    assert "focus on remediation" in prompt


def test_composer_generates_valid_report() -> None:
    event = {
        "incident_id": "inc-1",
        "worker_id": "worker-a",
        "correlation_id": "corr-1",
        "payload": {"severity": "critical", "failure_type": "gpu_overheat"},
    }
    generated = asyncio.run(ComposerService(StubInferenceClient()).compose(event))
    assert generated.event_type == "aegis.report.generated"
    assert generated.metadata["validation_status"] == "valid"
    assert generated.metadata["model"] == "vllm-test-model"
    assert "inc-1" in generated.markdown


def test_generated_report_event_targets_kafka_payload() -> None:
    event = {
        "event_id": "diag-event-1",
        "incident_id": "inc-1",
        "worker_id": "worker-a",
        "correlation_id": "corr-1",
        "payload": {"severity": "critical"},
    }
    generated = asyncio.run(ComposerService(StubInferenceClient()).compose(event))
    output = generated.to_event(event, event_id="generated-event-1")
    assert output["event_type"] == "aegis.report.generated"
    assert output["causation_id"] == "diag-event-1"
    assert "markdown" in output["payload"]
    assert output["payload"]["severity"] == "critical"


def test_validator_rejects_missing_sections() -> None:
    result = validate_report("# nope\nshort", "inc-1", "worker-a")
    assert result.ok is False
    assert len(result.errors) > 0


ARTIFACT = {
    "kind": "XID_LOG",
    "gpu_uuid": "GPU-bbbb",
    "source": "nvml-events",
    "summary": "XID 79 x1 on GPU 1 (GPU has fallen off the bus)",
    "content": "2026-10-28T10:00:00.000000Z GPU 1 GPU-bbbb XID 79: GPU has fallen off the bus\n"
    "2026-10-28T10:00:05.000000Z GPU 1 GPU-bbbb XID 45: Preemptive cleanup after a previous error\n"
    "2026-10-28T10:00:09.000000Z GPU 1 GPU-bbbb XID 79: GPU has fallen off the bus\n",
    "content_sha256": "abc123",
    "original_size_bytes": 240,
}


def gpu_event() -> dict[str, object]:
    return {
        "event_id": "evt-1",
        "incident_id": "inc-gpu",
        "worker_id": "aegis-system--aegis-agent-x7k2p",
        "correlation_id": "corr-gpu",
        "payload": {
            "failure_type": "gpu_lost",
            "reason": "GPU 1 (GPU-bbbb) is lost",
            "severity": "critical",
            "node_id": "gpu-node-7",
            "gpu": {"index": 1, "uuid": "GPU-bbbb", "pci_bus_id": "00000000:5E:00.0"},
            "artifacts": [ARTIFACT],
        },
    }


def test_prompt_carries_gpu_context_but_not_the_raw_artifact_json() -> None:
    prompt = build_prompt(gpu_event())
    assert "GPU STATE CONTEXT (reference only" in prompt
    assert "Affected GPU: index 1 uuid GPU-bbbb" in prompt
    assert "XID 79 x1 on GPU 1" in prompt  # summary always present
    assert "do NOT copy, quote or reproduce" in prompt
    json_part = prompt.split("### Diagnostic JSON:")[1]
    assert '"artifacts"' not in json_part


def test_large_artifacts_go_in_as_summary_only() -> None:
    event = gpu_event()
    big = dict(ARTIFACT, content="x" * 10_000)
    event["payload"]["artifacts"] = [big]  # type: ignore[index]
    prompt = build_prompt(event, artifact_inline_limit=4096)
    assert "x" * 200 not in prompt
    assert "too long to inline; use the summary" in prompt


def test_artifacts_are_appended_verbatim_once() -> None:
    from services.composer.llm_client import SimulatedInferenceClient

    generated = asyncio.run(ComposerService(SimulatedInferenceClient()).compose(gpu_event()))
    md = generated.markdown
    assert md.count("## Appendix: Diagnostic Artifacts") == 1
    assert md.count("XID 45: Preemptive cleanup") == 1
    assert generated.metadata["validation_status"] == "valid"
    assert generated.metadata["artifacts_appended"] == 1
    # the body comes first, the evidence last
    assert md.index("## Recovery Steps") < md.index("## Appendix: Diagnostic Artifacts")


def test_model_echo_is_removed_before_the_appendix() -> None:
    from services.composer.llm_client import SimulatedInferenceClient

    service = ComposerService(SimulatedInferenceClient(failure="echo_artifacts"))
    generated = asyncio.run(service.compose(gpu_event()))
    assert generated.metadata["artifact_echo_removed"] >= 1
    assert generated.markdown.count("XID 45: Preemptive cleanup") == 1
    assert generated.markdown.count("## Appendix") == 1


def test_redaction_guard_scrubs_prompt_and_appendix() -> None:
    seen: list[str] = []

    class Capture(StubInferenceClient):
        async def complete(self, prompt: str, incident_id: str, worker_id: str) -> str:
            seen.append(prompt)
            return await super().complete("", incident_id, worker_id)

    event = gpu_event()
    leaky = dict(
        ARTIFACT, content="request from alice@example.com via 10.0.3.7\n", summary="peer 10.0.3.7"
    )
    event["payload"]["artifacts"] = [leaky]  # type: ignore[index]
    generated = asyncio.run(ComposerService(Capture()).compose(event))
    assert "alice@example.com" not in seen[0]
    assert "10.0.3.7" not in seen[0]
    assert "alice@example.com" not in generated.markdown
    assert generated.metadata["redactions"]["prompt"] >= 2
    assert generated.metadata["redactions"]["appendix"] >= 2


def test_invalid_model_output_still_gets_metadata_and_appendix() -> None:
    from services.composer.llm_client import SimulatedInferenceClient

    service = ComposerService(SimulatedInferenceClient(failure="invalid_markdown"))
    generated = asyncio.run(service.compose(gpu_event()))
    assert generated.metadata["validation_status"] == "invalid"
    assert "### Auto-Recovered Metadata" in generated.markdown
    assert generated.markdown.rstrip().endswith("```")
