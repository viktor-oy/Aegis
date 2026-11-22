"""Sanitized GPU artifacts (dumps, XID logs, SDC reports, stack traces) in the incident report.

They are used twice: summarized/inlined in the prompt so the model can reason about them, and
appended verbatim after generation so the human reading the incident report has the exact evidence.
The model is told not to reproduce them; if it does anyway, strip_echoed_artifacts removes the
copy so the appendix is the only one.
"""

from __future__ import annotations

import re
from typing import Any

_ECHO_HEADINGS = re.compile(
    r"^#{1,6}\s+.*\b(appendix|artifacts?|stack ?traces?|state dumps?|gpu state)\b", re.I
)
_FENCE = re.compile(r"^(`{3,}|~{3,})")
_MIN_ECHO_LINE = 12  # ignore short lines like "}" or "GPU 0"


def artifacts_of(payload: dict[str, Any]) -> list[dict[str, Any]]:
    raw = payload.get("artifacts") or []
    return [a for a in raw if isinstance(a, dict)]


def gpu_context_block(payload: dict[str, Any], inline_limit: int) -> str:
    """Reference-only block for the prompt. Small artifacts go in whole, big ones as summaries."""
    lines = ["### GPU STATE CONTEXT (reference only - do not reproduce)"]
    node, gpu = payload.get("node_id"), payload.get("gpu")
    if node:
        lines.append(f"Node: {node}")
    if isinstance(gpu, dict) and gpu.get("uuid"):
        mig = ", ".join(gpu.get("mig_uuids") or []) or "none"
        pci = gpu.get("pci_bus_id", "?")
        lines.append(
            f"Affected GPU: index {gpu.get('index')} uuid {gpu.get('uuid')} pci {pci} MIG: {mig}"
        )
    for a in artifacts_of(payload):
        content = str(a.get("content") or "")
        gpu_uuid, source = a.get("gpu_uuid") or "n/a", a.get("source") or "n/a"
        lines.append(f"- artifact {a.get('kind')} gpu={gpu_uuid} source={source}")
        lines.append(f"  summary: {a.get('summary') or 'n/a'}")
        if content and len(content.encode("utf-8")) <= inline_limit:
            lines.append("  content:")
            lines.extend(f"    {line}" for line in content.splitlines())
        elif content:
            lines.append(f"  content: {len(content)} chars, too long to inline; use the summary")
    if len(lines) == 1:
        lines.append("No GPU artifacts were attached to this incident.")
    return "\n".join(lines)


def prompt_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """The payload as dumped into the prompt's JSON section: artifacts live in the context block."""
    return {k: v for k, v in payload.items() if k != "artifacts"}


def _normalized_lines(text: str) -> set[str]:
    return {ln.strip() for ln in text.splitlines() if len(ln.strip()) >= _MIN_ECHO_LINE}


def strip_echoed_artifacts(markdown: str, artifacts: list[dict[str, Any]]) -> tuple[str, int]:
    """Removes model-written copies of artifact content. Returns (markdown, removed_blocks).

    Three shapes of disobedience are handled: an appendix-like section the model wrote itself,
    a fenced block mostly made of artifact lines, and a run of 3+ verbatim artifact lines.
    """
    artifact_lines: set[str] = set()
    for a in artifacts:
        artifact_lines |= _normalized_lines(str(a.get("content") or ""))

    out: list[str] = []
    removed = 0
    lines = markdown.splitlines()
    i = 0
    skipping_section_level: int | None = None
    while i < len(lines):
        line = lines[i]
        heading = re.match(r"^(#{1,6})\s", line)
        if heading:
            level = len(heading.group(1))
            if skipping_section_level is not None and level <= skipping_section_level:
                skipping_section_level = None
            if skipping_section_level is None and level >= 2 and _ECHO_HEADINGS.match(line):
                skipping_section_level = level
                removed += 1
                i += 1
                continue
        if skipping_section_level is not None:
            i += 1
            continue

        fence = _FENCE.match(line.strip())
        if fence and artifact_lines:
            j = i + 1
            while j < len(lines) and not lines[j].strip().startswith(fence.group(1)):
                j += 1
            body = _normalized_lines("\n".join(lines[i + 1 : j]))
            if body and len(body & artifact_lines) / len(body) >= 0.5:
                removed += 1
                i = j + 1
                continue

        if artifact_lines and line.strip() in artifact_lines:
            j = i
            while j < len(lines) and lines[j].strip() in artifact_lines:
                j += 1
            if j - i >= 3:
                removed += 1
                i = j
                continue
        out.append(line)
        i += 1
    return "\n".join(out).rstrip() + "\n", removed


def _fence_for(content: str) -> str:
    longest = max((len(m.group(0)) for m in re.finditer(r"`+", content)), default=0)
    return "`" * max(3, longest + 1)


def render_appendix(artifacts: list[dict[str, Any]]) -> str:
    if not artifacts:
        return ""
    parts = [
        "",
        "## Appendix: Diagnostic Artifacts",
        "",
        "_Sanitized on the node and again by the composer. Reproduced exactly as received._",
        "",
    ]
    for a in artifacts:
        kind = a.get("kind", "ARTIFACT")
        gpu = a.get("gpu_uuid") or "worker"
        parts.append(f"### {kind} - {gpu}")
        meta = [
            f"source: {a.get('source') or 'n/a'}",
            f"sha256: {a.get('content_sha256') or 'n/a'}",
            f"original size: {a.get('original_size_bytes', 'n/a')} bytes",
        ]
        if a.get("truncated"):
            meta.append("truncated by the agent")
        redactions = a.get("redaction_counts") or {}
        if redactions:
            meta.append(
                "redactions: " + ", ".join(f"{k}={v}" for k, v in sorted(redactions.items()))
            )
        parts.append("_" + " | ".join(meta) + "_")
        content = str(a.get("content") or "")
        fence = _fence_for(content)
        parts.extend([fence, content.rstrip("\n"), fence, ""])
    return "\n".join(parts)
