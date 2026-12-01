from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from services.pkg.pylogger.logger import logger

from .artifacts import artifacts_of, render_appendix, strip_echoed_artifacts
from .llm_client import InferenceClient
from .prompt import build_prompt
from .redaction import Redactor, default_redactor
from .validator import validate_report


def load_prompt_string(env_var: str, default_file_path: str, name: str) -> str:
    env_val = os.getenv(env_var, "").strip()
    if env_val:
        logger.info(
            f"Skipping default file [{default_file_path}], using ENV for {name}",
            extra={"component": "PROMPT_LOADER", "event": "USE_ENV_VAR", "prompt_name": name},
        )
        return env_val
    else:
        logger.info(
            f"Using default prompt file from [{default_file_path}] for {name}",
            extra={
                "component": "PROMPT_LOADER",
                "event": "USE_DEFAULT_FILE",
                "prompt_name": name,
                "file_path": default_file_path,
            },
        )
        try:
            return Path(default_file_path).read_text(encoding="utf-8")
        except FileNotFoundError:
            logger.warning(
                f"Default prompt file [{default_file_path}] not found for {name}",
                extra={
                    "component": "PROMPT_LOADER",
                    "event": "DEFAULT_FILE_MISSING",
                    "prompt_name": name,
                },
            )
            return ""


@dataclass(frozen=True)
class GeneratedReport:
    event_type: str
    incident_id: str
    worker_id: str
    markdown: str
    metadata: dict[str, object]
    correlation_id: str
    # the CP's detection severity, passed through for the sinks (email subject)
    severity: str = ""

    def to_event(self, source_event: dict[str, object], event_id: str) -> dict[str, object]:
        return {
            "event_id": event_id,
            "event_type": self.event_type,
            "incident_id": self.incident_id,
            "worker_id": self.worker_id,
            "producer": "aegis-composer",
            "timestamp": self.metadata["generated_at"],
            "schema_version": "aegis.events.v1",
            "correlation_id": self.correlation_id,
            "causation_id": source_event.get("event_id", ""),
            "payload": {
                "markdown": self.markdown,
                "severity": self.severity,
                "metadata": self.metadata,
            },
        }


class ComposerService:
    def __init__(
        self,
        inference_client: InferenceClient,
        prompt_version: str = "aegis-report-v3",
        redactor: Redactor | None = None,
    ) -> None:
        self.inference_client = inference_client
        self.prompt_version = prompt_version
        self.redactor = redactor or default_redactor()
        self.artifact_inline_limit = int(
            os.getenv("AEGIS_COMPOSER_ARTIFACT_INLINE_LIMIT") or "4096"
        )

        self.label_worker_id = os.getenv("REPORT_LABEL_WORKER_ID", "Worker ID")
        self.label_incident_id = os.getenv("REPORT_LABEL_INCIDENT_ID", "Incident ID")
        self.label_event_id = os.getenv("REPORT_LABEL_EVENT_ID", "Event ID")

        prompts_dir = Path(__file__).parent / "prompts"
        self.sys_arch = load_prompt_string(
            "AEGIS_COMPOSER_SYS_ARCH_PROMPT",
            str(prompts_dir / "sys-arch.md"),
            "System Architecture",
        )
        self.format_prompt = load_prompt_string(
            "AEGIS_COMPOSER_FORMAT_PROMPT",
            str(prompts_dir / "report-format.md"),
            "Report Format",
        )

    async def compose(
        self,
        diagnostic_event: dict[str, object],
        guidance: dict[str, object] | None = None,
    ) -> GeneratedReport:
        incident_id = str(diagnostic_event["incident_id"])
        worker_id = str(diagnostic_event["worker_id"])
        correlation_id = str(diagnostic_event.get("correlation_id", ""))

        raw_payload = diagnostic_event.get("payload", {})
        payload = raw_payload if isinstance(raw_payload, dict) else {}
        artifacts = artifacts_of(payload)

        logger.info(
            f"Building prompt for incident {incident_id}",
            extra={
                "component": "COMPOSER_SERVICE",
                "event": "BUILD_PROMPT",
                "incident_id": incident_id,
            },
        )
        prompt = build_prompt(
            diagnostic_event=diagnostic_event,
            sys_arch=self.sys_arch,
            format_prompt=self.format_prompt,
            guidance=guidance,
            label_worker_id=self.label_worker_id,
            label_incident_id=self.label_incident_id,
            label_event_id=self.label_event_id,
            artifact_inline_limit=self.artifact_inline_limit,
        )
        # Last scrub before anything leaves the cluster. A hit here means something upstream
        # didn't sanitize; log the counts, never the values.
        guarded = self.redactor.redact(prompt)
        if guarded.hits:
            logger.warning(
                f"Redaction guard scrubbed {guarded.hits} values from the prompt",
                extra={
                    "component": "COMPOSER_SERVICE",
                    "event": "PROMPT_REDACTED",
                    "incident_id": incident_id,
                    "counts": guarded.counts,
                },
            )

        logger.info(
            f"Sending prompt to LLM for incident {incident_id}",
            extra={
                "component": "COMPOSER_SERVICE",
                "event": "SEND_TO_LLM",
                "incident_id": incident_id,
            },
        )
        markdown = await self.inference_client.complete(
            guarded.text,
            incident_id=incident_id,
            worker_id=worker_id,
        )

        # The model was told not to reproduce the artifacts; if it did, drop its copy so the
        # verbatim appendix below is the only one.
        markdown, echoed = strip_echoed_artifacts(markdown, artifacts)
        if echoed:
            logger.warning(
                f"Removed {echoed} artifact echo(es) the model wrote",
                extra={
                    "component": "COMPOSER_SERVICE",
                    "event": "ARTIFACT_ECHO_REMOVED",
                    "incident_id": incident_id,
                },
            )

        logger.info(
            f"Validating generated report for incident {incident_id}",
            extra={
                "component": "COMPOSER_SERVICE",
                "event": "VALIDATE_REPORT",
                "incident_id": incident_id,
            },
        )
        validation = validate_report(markdown, incident_id=incident_id, worker_id=worker_id)
        if not validation.ok:
            logger.warning(
                f"Report validation failed for incident {incident_id}: {validation.errors}",
                extra={
                    "component": "COMPOSER_SERVICE",
                    "event": "VALIDATION_FAILED",
                    "incident_id": incident_id,
                    "errors": validation.errors,
                },
            )
            logger.info(
                f"Auto-recovering metadata for incident {incident_id} into generated markdown",
                extra={
                    "component": "COMPOSER_SERVICE",
                    "event": "AUTO_RECOVER_METADATA",
                    "incident_id": incident_id,
                },
            )
            markdown += (
                "\n\n### Auto-Recovered Metadata\n"
                f"- Event ID: {diagnostic_event.get('event_id', 'unknown')}\n"
                f"- Incident ID: {incident_id}\n"
                f"- Worker ID: {worker_id}\n"
            )
        else:
            logger.info(
                f"Report validation successful for incident {incident_id}",
                extra={
                    "component": "COMPOSER_SERVICE",
                    "event": "VALIDATION_SUCCESS",
                    "incident_id": incident_id,
                },
            )

        # Appended after validation on purpose: the artifacts may well contain the IDs and
        # headings the validator looks for, and must not be what makes a broken body pass.
        appendix_redactions = 0
        guarded_artifacts = []
        for a in artifacts:
            content = self.redactor.redact(str(a.get("content") or ""))
            appendix_redactions += content.hits
            guarded_artifacts.append({**a, "content": content.text})
        markdown = markdown.rstrip("\n") + "\n" + render_appendix(guarded_artifacts)

        return GeneratedReport(
            event_type="aegis.report.generated",
            incident_id=incident_id,
            worker_id=worker_id,
            markdown=markdown,
            correlation_id=correlation_id,
            severity=str(payload.get("severity") or ""),
            metadata={
                "model": self.inference_client.model,
                "prompt_version": self.prompt_version,
                "generated_at": datetime.now(UTC).isoformat(),
                "validation_status": "valid" if validation.ok else "invalid",
                "validation_errors": validation.errors,
                "artifacts_appended": len(artifacts),
                "artifact_echo_removed": echoed,
                "redactions": {"prompt": guarded.hits, "appendix": appendix_redactions},
            },
        )
