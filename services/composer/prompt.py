from __future__ import annotations

import json
from typing import Any

from .artifacts import gpu_context_block, prompt_payload

REQUIRED_SECTIONS = [
    "Title",
    "Key Details",
    "Summary",
    "Detection",
    "Impact",
    "Suspected Cause",
    "Recovery Steps",
]


def build_prompt(
    diagnostic_event: dict[str, object], 
    sys_arch: str = "",
    format_prompt: str = "",
    guidance: dict[str, object] | None = None,
    label_worker_id: str = "Worker ID",
    label_incident_id: str = "Incident ID",
    label_event_id: str = "Event ID",
    artifact_inline_limit: int = 4096,
) -> str:
    raw_payload = diagnostic_event.get("payload", {})
    payload: dict[str, Any] = raw_payload if isinstance(raw_payload, dict) else {}
    incident_id = str(diagnostic_event.get("incident_id", "unknown"))
    worker_id = str(diagnostic_event.get("worker_id", "unknown"))
    event_id = str(diagnostic_event.get("event_id", "unknown"))
    guidance = guidance or {}
    sections = "\n".join(f"- {section}" for section in REQUIRED_SECTIONS)
    return (
        "Write an incident postmortem for Aegis.\n"
        "This is an initial, pre-fix postmortem. The issue has just emerged and is NOT yet "
        "resolved. Focus on immediate diagnosis.\n\n"
        "### Context Data\n"
        f"{label_event_id}: {event_id}\n"
        f"{label_incident_id}: {incident_id}\n"
        f"{label_worker_id}: {worker_id}\n"
        f"Audience: {guidance.get('audience', 'infrastructure engineers')}\n"
        f"Severity context: {guidance.get('severity', payload.get('severity', 'unknown'))}\n"
        f"Failure type: {payload.get('failure_type', 'unknown')}\n"
        f"Trigger reason: {payload.get('reason', 'unknown')}\n"
        f"Extra guidance: {guidance.get('extra_prompt', 'none')}\n\n"
        "### STRICT GUIDANCE\n"
        "If the diagnostic data does not explicitly state the cause of the failure, "
        "DO NOT hallucinate one. Specifically, do NOT assume or invent 'temperature issues' or "
        "'overheating' unless temperature spikes are explicitly present in the data.\n"
        "Use the GPU STATE CONTEXT below to reason about the cause, but do NOT copy, quote or "
        "reproduce any artifact content (dumps, XID logs, SDC reports, stack traces) and do NOT "
        "write an appendix: the system appends the exact artifacts after your text.\n"
        "Be concise: at most 250 words in total and at most 3 bullets per section. "
        "Do not restate raw metrics.\n\n"
        "### Required Markdown Sections (in order):\n"
        f"{sections}\n\n"
        "### System Architecture Context:\n"
        f"{sys_arch}\n\n"
        "### Formatting Guidelines:\n"
        f"{format_prompt}\n\n"
        f"{gpu_context_block(payload, artifact_inline_limit)}\n\n"
        "### Diagnostic JSON:\n"
        f"{json.dumps(prompt_payload(payload), sort_keys=True, indent=2)}\n\n"
        "Do not invent cloud providers, clusters, or teams that are not present in the "
        "diagnostics. Stop generating once the last section is completed.\n"
    )

