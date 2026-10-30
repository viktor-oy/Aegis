from __future__ import annotations

import json
from pathlib import Path

from services.composer.redaction import Redactor

VECTORS = Path(__file__).resolve().parents[3] / "contracts" / "redaction" / "vectors.json"


def test_shared_golden_vectors() -> None:
    """Same vectors as the C++ agent's sanitizer_test: RE2 and Python re must agree."""
    redactor = Redactor()
    vectors = json.loads(VECTORS.read_text(encoding="utf-8"))["vectors"]
    assert len(vectors) > 10
    for v in vectors:
        result = redactor.redact(v["input"])
        assert result.text == v["expected"], v["name"]
        assert result.counts == v["counts"], v["name"]


def test_redaction_is_idempotent_on_clean_text() -> None:
    redactor = Redactor()
    once = redactor.redact("token=abc123 for bob@example.com at 10.1.2.3").text
    twice = redactor.redact(once)
    assert twice.text == once
    assert twice.hits == 0
