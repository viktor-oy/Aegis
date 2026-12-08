# aegis-composer

The Incident Report Composer (Python, FastAPI, Kafka). It grabs diagnostics, formats them via an OpenAI-compatible endpoint, validates the Markdown, appends the exact sanitized GPU artifacts as an appendix, and throws the generated incident report back into Kafka. Also exposes a synchronous API endpoint for quick testing.

It's the only Aegis service that talks to a model, and only after the Control Plane has already
decided there's an incident. What a finished report looks like:
[docs/sample-incident-ai-gen-report.md](../../docs/sample-incident-ai-gen-report.md).

## Composer Configuration
- `AEGIS_KAFKA_BOOTSTRAP_SERVERS`: Kafka brokers (default `kafka:9092`).
- `AEGIS_COMPOSER_GROUP_ID`: Kafka consumer group for Composer.
- `AEGIS_COMPOSER_INPUT_TOPIC`: Kafka topic Composer consumes from (code default `aegis.diagnostics.collected`; the Helm chart sets `aegis.report.requested`).
- `AEGIS_COMPOSER_OUTPUT_TOPIC`: Kafka topic Composer publishes incident reports to.
- `AEGIS_COMPOSER_OFFSET_RESET`: where a new consumer group starts (default `earliest`).
- `AEGIS_LLM_BASE_URL`, `AEGIS_LLM_MODEL`, `AEGIS_LLM_API_KEY`: the endpoint. The Helm chart points them at the in-cluster Ollama (`composer.llmBaseUrl`, `composer.llmModel`); the code's fallbacks are a vLLM service URL and `meta-llama/Llama-3.1-8B-Instruct`.
- `AEGIS_LLM_TIMEOUT_SECONDS` (`120`), `AEGIS_LLM_TEMPERATURE` (`0.2`), `AEGIS_LLM_MAX_TOKENS` (`700`).
- `AEGIS_COMPOSER_INFERENCE_MODE`: `live` (default, the OpenAI-compatible endpoint) or `simulated` (a deterministic stand-in, no model needed). `AEGIS_COMPOSER_SIM_LATENCY_MS` and `AEGIS_COMPOSER_SIM_FAILURE=none|error|invalid_markdown|echo_artifacts` exercise the slow and unhappy paths. `make test-composer-intg` runs the Kafka round trip both ways: against the in-cluster model, and simulated with `echo_artifacts` (no model needed) to check the appendix, the echo stripping and the redaction guard.
- `AEGIS_COMPOSER_ARTIFACT_INLINE_LIMIT`: artifacts up to this many bytes (default `4096`) go into the prompt whole; bigger ones go in as their summary.
- `AEGIS_REDACTION_PATTERNS`: path to the redaction rules (default `contracts/redaction/patterns.json`, the same file the agent compiles in).

> [!NOTE]
> **GPU artifacts: in the prompt for reasoning, in the incident report for evidence**
> The prompt gets a "GPU STATE CONTEXT (reference only)" block (affected GPU, artifact summaries, small artifacts inline) and is told not to reproduce any of it. After generation the Composer strips any copy the model wrote anyway (an appendix-like section, a fenced block mostly made of artifact lines, a run of verbatim lines), validates the body, and only then appends `## Appendix: Diagnostic Artifacts` with the exact content. The prompt and the appendix both go through a last redaction pass first: the LLM endpoint is where data actually leaves the cluster, so the Composer doesn't trust that every producer scrubbed correctly.

> [!TIP]
> **Composer retries**
> If generating or publishing a report fails (say the model endpoint is overloaded), the Composer logs it and retries the same message in-process every 5s, without committing, until it goes through. A message that isn't valid JSON stops the consumer: `/health` then fails, Kubernetes restarts the pod and it reads the same message again.

## Prompt Injection Overrides
Composer reads its default system architecture and formatting prompts at startup from `/workspace/services/composer/prompts/` (`sys-arch.md`, `report-format.md`). Outside the Helm chart you can override them by passing raw markdown strings into these env vars:
- `AEGIS_COMPOSER_SYS_ARCH_PROMPT`: Overrides the system architecture context.
- `AEGIS_COMPOSER_FORMAT_PROMPT`: Overrides the LLM formatting guidelines.

Alternatively, you can volume mount your custom markdown files over that directory. The chart sets both env vars to empty strings and mounts nothing there, so a Helm install uses the defaults.

## Testing

`make test-composer` (unit tests in `tests/unit/composer`, then the Kafka round trip above).
Which model to run locally, and how to change it: [docs/guides/development.md](../../docs/guides/development.md#running-the-stack).
