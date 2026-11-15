from __future__ import annotations

import asyncio
import os
import re
from dataclasses import dataclass
from typing import Protocol

from services.pkg.pylogger.logger import logger


class InferenceClient(Protocol):
    model: str

    async def complete(self, prompt: str, incident_id: str, worker_id: str) -> str:
        raise NotImplementedError


@dataclass(frozen=True)
class InferenceConfig:
    base_url: str
    model: str
    api_key: str | None = None
    timeout_seconds: float = 120.0
    temperature: float = 0.2
    # short body, the evidence goes in the appendix
    max_tokens: int = 700

    @classmethod
    def from_env(cls) -> InferenceConfig:
        return cls(
            base_url=os.getenv("AEGIS_LLM_BASE_URL")
            or "http://vllm.aegis-system.svc.cluster.local:8000",
            model=os.getenv("AEGIS_LLM_MODEL") or "meta-llama/Llama-3.1-8B-Instruct",
            api_key=os.getenv("AEGIS_LLM_API_KEY") or None,
            timeout_seconds=float(os.getenv("AEGIS_LLM_TIMEOUT_SECONDS") or "120"),
            temperature=float(os.getenv("AEGIS_LLM_TEMPERATURE") or "0.2"),
            max_tokens=int(os.getenv("AEGIS_LLM_MAX_TOKENS") or "700"),
        )


class OpenAICompatibleInferenceClient:
    def __init__(self, config: InferenceConfig) -> None:
        self.config = config
        self.model = config.model

    async def complete(self, prompt: str, incident_id: str, worker_id: str) -> str:
        headers = {"Content-Type": "application/json"}
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        payload = {
            "model": self.config.model,
            "temperature": self.config.temperature,
            "max_tokens": self.config.max_tokens,
            "frequency_penalty": 0.3,
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "You write factual infrastructure incident postmortems from diagnostics. "
                        "Preserve event, incident, and worker IDs exactly in the final markdown."
                    ),
                },
                {"role": "user", "content": prompt},
            ],
            "metadata": {"incident_id": incident_id, "worker_id": worker_id},
        }
        import httpx

        url = f"{self.config.base_url.rstrip('/')}/chat/completions"
        logger.info(
            f"Making LLM request to {url} for incident {incident_id}",
            extra={
                "component": "LLM_CLIENT",
                "event": "LLM_REQUEST",
                "incident_id": incident_id,
                "url": url,
            },
        )

        async with httpx.AsyncClient(timeout=self.config.timeout_seconds) as client:
            response = await client.post(
                url,
                headers=headers,
                json=payload,
            )
            response.raise_for_status()
        body = response.json()
        choices = body.get("choices", [])
        if not choices:
            raise ValueError("inference response did not include choices")
        message = choices[0].get("message", {})
        content = message.get("content") or choices[0].get("text")
        if not isinstance(content, str) or not content.strip():
            raise ValueError("inference response did not include non-empty content")
        return content


class SimulatedInferenceClient:
    """Stands in for the LLM so the whole pipeline runs without a model server.

    Deterministic, passes the validator, and reads what it needs from the prompt itself, so it
    exercises the same prompt the real model would get. AEGIS_COMPOSER_SIM_FAILURE injects the
    unhappy paths: `error` (inference raises), `invalid_markdown` (validator fails, metadata gets
    auto-recovered) and `echo_artifacts` (model ignores the "don't reproduce" instruction).
    """

    model = "aegis-simulated"

    def __init__(self, latency_ms: int = 0, failure: str = "none") -> None:
        if failure not in {"none", "error", "invalid_markdown", "echo_artifacts"}:
            raise ValueError(f"unknown AEGIS_COMPOSER_SIM_FAILURE={failure!r}")
        self.latency_ms = latency_ms
        self.failure = failure

    @staticmethod
    def _field(prompt: str, label: str) -> str:
        match = re.search(rf"^{re.escape(label)}: (.*)$", prompt, re.M)
        return match.group(1).strip() if match else "unknown"

    async def complete(self, prompt: str, incident_id: str, worker_id: str) -> str:
        if self.latency_ms:
            await asyncio.sleep(self.latency_ms / 1000)
        if self.failure == "error":
            raise RuntimeError("simulated inference failure")
        if self.failure == "invalid_markdown":
            return "the model rambled and forgot the format"

        failure_type = self._field(prompt, "Failure type")
        reason = self._field(prompt, "Trigger reason")
        summaries = re.findall(r"^  summary: (.*)$", prompt, re.M)
        cause = (
            summaries[0]
            if summaries
            else "No GPU artifacts were attached; the trigger reason is all we have."
        )
        body = [
            f"# Incident Postmortem: {failure_type} on {worker_id}",
            "",
            "## Key Details",
            f"- Incident ID: {incident_id}",
            f"- Worker ID: {worker_id}",
            f"- Failure type: {failure_type}",
            f"- Trigger reason: {reason}",
            "",
            "## Summary",
            f"- Simulated postmortem (no model was called) for **{failure_type}**.",
            "",
            "## Detection",
            f"- The control plane rule `{failure_type}` fired: {reason}.",
            "",
            "## Impact",
            "- Workloads on the affected GPU may have failed or produced unreliable results.",
            "",
            "## Suspected Cause",
            f"- {cause}",
            "",
            "## Recovery Steps",
            "- Drain the node, check the artifacts below, then reset or replace the GPU.",
        ]
        if self.failure == "echo_artifacts":
            # What a disobedient model does: paste the evidence into its own "appendix".
            content = re.findall(r"^    (.*)$", prompt, re.M)
            body += ["", "## Appendix", "```", *content, "```"]
        return "\n".join(body) + "\n"


def build_inference_client(config: InferenceConfig | None = None) -> InferenceClient:
    """AEGIS_COMPOSER_INFERENCE_MODE=live (default) talks to the OpenAI-compatible endpoint;
    simulated needs no model at all, which keeps local runs and integration tests fast."""
    mode = (os.getenv("AEGIS_COMPOSER_INFERENCE_MODE") or "live").strip().lower()
    if mode == "simulated":
        return SimulatedInferenceClient(
            latency_ms=int(os.getenv("AEGIS_COMPOSER_SIM_LATENCY_MS") or "0"),
            failure=(os.getenv("AEGIS_COMPOSER_SIM_FAILURE") or "none").strip().lower(),
        )
    if mode != "live":
        raise ValueError(
            f"AEGIS_COMPOSER_INFERENCE_MODE must be live or simulated, got {mode!r}"
        )
    return OpenAICompatibleInferenceClient(config or InferenceConfig.from_env())
