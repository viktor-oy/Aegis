"""Pre-LLM redaction guard.

The agent already scrubs everything it sends. This is the second layer, run right before the
prompt leaves the cluster for the LLM endpoint (and on the appendix before it goes to the sinks):
zero trust means the composer doesn't assume every producer got it right - older agents, bugs,
CP-added fields and the /compose API all feed in here. Same rules as the agent: they come from
contracts/redaction/patterns.json and are checked against the same golden vectors.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

_DEFAULT_SPEC = Path(__file__).resolve().parents[2] / "contracts" / "redaction" / "patterns.json"
_MAX_REPEAT_PASSES = 4


@dataclass(frozen=True)
class _Rule:
    name: str
    pattern: re.Pattern[str]
    replacement: str
    repeat_until_stable: bool


@dataclass
class RedactionResult:
    text: str
    counts: dict[str, int] = field(default_factory=dict)

    @property
    def hits(self) -> int:
        return sum(self.counts.values())


class Redactor:
    def __init__(self, spec_path: Path | str | None = None) -> None:
        path = Path(spec_path or os.getenv("AEGIS_REDACTION_PATTERNS") or _DEFAULT_SPEC)
        spec = json.loads(path.read_text(encoding="utf-8"))
        self.version = int(spec["version"])
        self._rules = [
            _Rule(
                r["name"],
                re.compile(r["pattern"]),
                r["replacement"],
                bool(r.get("repeat_until_stable", False)),
            )
            for r in spec["rules"]
        ]

    def redact(self, text: str) -> RedactionResult:
        result = RedactionResult(text=text)
        for rule in self._rules:
            for _ in range(_MAX_REPEAT_PASSES):
                result.text, n = rule.pattern.subn(rule.replacement, result.text)
                if n:
                    result.counts[rule.name] = result.counts.get(rule.name, 0) + n
                if not n or not rule.repeat_until_stable:
                    break
        return result


@lru_cache(maxsize=1)
def default_redactor() -> Redactor:
    return Redactor()
