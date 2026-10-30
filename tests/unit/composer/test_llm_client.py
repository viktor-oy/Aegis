from __future__ import annotations

import asyncio

import pytest
from services.composer.llm_client import (
    OpenAICompatibleInferenceClient,
    SimulatedInferenceClient,
    build_inference_client,
)
from services.composer.prompt import build_prompt
from services.composer.validator import validate_postmortem


def test_factory_defaults_to_live(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AEGIS_COMPOSER_INFERENCE_MODE", raising=False)
    assert isinstance(build_inference_client(), OpenAICompatibleInferenceClient)


def test_factory_simulated_and_bad_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AEGIS_COMPOSER_INFERENCE_MODE", "simulated")
    monkeypatch.setenv("AEGIS_COMPOSER_SIM_LATENCY_MS", "5")
    client = build_inference_client()
    assert isinstance(client, SimulatedInferenceClient)
    assert client.latency_ms == 5
    monkeypatch.setenv("AEGIS_COMPOSER_INFERENCE_MODE", "psychic")
    with pytest.raises(ValueError):
        build_inference_client()


def test_simulated_output_passes_validation_and_reads_the_prompt() -> None:
    event = {
        "incident_id": "inc-9",
        "worker_id": "ns--pod",
        "payload": {"failure_type": "silent_data_corruption", "reason": "diagnostic failed twice"},
    }
    md = asyncio.run(SimulatedInferenceClient().complete(build_prompt(event), "inc-9", "ns--pod"))
    assert validate_postmortem(md, "inc-9", "ns--pod").ok
    assert "silent_data_corruption" in md
    assert "diagnostic failed twice" in md


def test_simulated_failures() -> None:
    with pytest.raises(RuntimeError):
        asyncio.run(SimulatedInferenceClient(failure="error").complete("p", "i", "w"))
    with pytest.raises(ValueError):
        SimulatedInferenceClient(failure="sometimes")
