from __future__ import annotations

import pytest
from services.composer.kafka_app import KafkaComposerConfig

ENV_KEYS = (
    "AEGIS_KAFKA_BOOTSTRAP_SERVERS",
    "AEGIS_COMPOSER_GROUP_ID",
    "AEGIS_COMPOSER_INPUT_TOPIC",
    "AEGIS_COMPOSER_OUTPUT_TOPIC",
    "AEGIS_COMPOSER_OFFSET_RESET",
)


@pytest.mark.parametrize("value", [None, ""])
def test_from_env_defaults(monkeypatch: pytest.MonkeyPatch, value: str | None) -> None:
    # unset, or "" as the Dockerfile declares them
    for key in ENV_KEYS:
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)

    cfg = KafkaComposerConfig.from_env()

    assert cfg.input_topic == "aegis.report.requested"
    assert cfg.output_topic == "aegis.report.generated"
    assert cfg.bootstrap_servers == "kafka:9092"
    assert cfg.group_id == "aegis-report-composer"
    assert cfg.auto_offset_reset == "earliest"


def test_from_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AEGIS_COMPOSER_INPUT_TOPIC", "test-run-1-report.requested")

    assert KafkaComposerConfig.from_env().input_topic == "test-run-1-report.requested"
